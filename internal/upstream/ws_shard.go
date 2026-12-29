package upstream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/oklog/ulid/v2"
)

const (
	defaultWSSubscribeTimeout = 30 * time.Second
	defaultWSCommandTimeout   = 10 * time.Second
	defaultWSIdleStaleAfter   = 25 * time.Second
	defaultWSWatchdogInterval = time.Second
	defaultWSReconnectBase    = 500 * time.Millisecond
	defaultWSReconnectCap     = 10 * time.Second
	defaultWSReadLimit        = 8 << 20 // 8 MiB; upstream turns pages can reach 1 MiB
	defaultWSDialTimeout      = 10 * time.Second
	defaultWSWriteTimeout     = 5 * time.Second
)

// ResponseFrame is a parsed upstream WS response frame:
// {"type":"response","request_id":"...","code":0,"msg":"...","task":{...}}.
type ResponseFrame struct {
	RequestID string          `json:"request_id"`
	Code      int             `json:"code"`
	Msg       string          `json:"msg,omitempty"`
	Data      json.RawMessage `json:"data,omitempty"`
	Task      json.RawMessage `json:"task,omitempty"`
	Raw       json.RawMessage `json:"-"`
}

// ShardConfig configures one upstream WebSocket shard connection.
type ShardConfig struct {
	Index            int
	WSURL            string
	TokenProvider    TokenProvider
	Logger           *slog.Logger
	SubscribeTimeout time.Duration
	CommandTimeout   time.Duration
	IdleStaleAfter   time.Duration
	WatchdogInterval time.Duration
	ReconnectBase    time.Duration
	ReconnectCap     time.Duration
	ReadLimit        int64

	// OnFrame receives every business frame (anything that is not ping/pong/response).
	// The byte slice is owned by the shard read loop and must be treated as read-only.
	OnFrame func(shardIndex int, frame []byte)
	// OnConnected is invoked after a successful dial and before the shard waits
	// for the connection to drop. ctx is canceled when this connection dies.
	OnConnected func(ctx context.Context, shardIndex int)
}

type reqResult struct {
	resp ResponseFrame
	err  error
}

// Shard is a single upstream WebSocket connection with auto-reconnect.
type Shard struct {
	index     int
	wsURL     string
	tokens    TokenProvider
	logger    *slog.Logger
	onFrame   func(int, []byte)
	onConn    func(context.Context, int)
	readLimit int64

	subscribeTimeout time.Duration
	commandTimeout   time.Duration
	idleStaleAfter   time.Duration
	watchdogInterval time.Duration
	reconnectBase    time.Duration
	reconnectCap     time.Duration

	httpClient *http.Client
	transport  *http.Transport

	mu        sync.Mutex
	conn      *websocket.Conn
	connected bool
	pending   map[string]chan reqResult
	stateCh   chan struct{}
	ctx       context.Context
	cancel    context.CancelFunc

	writeMu sync.Mutex

	lastInbound atomic.Int64
	connGen     atomic.Uint64
	started     atomic.Bool
	closed      atomic.Bool
	closeOnce   sync.Once
	startMu     sync.Mutex
	done        chan struct{}
	closedCh    chan struct{}
}

// NewShard creates a shard (not yet connected; call Start).
func NewShard(cfg ShardConfig) (*Shard, error) {
	if strings.TrimSpace(cfg.WSURL) == "" {
		return nil, errors.New("upstream: shard WSURL is required")
	}
	if cfg.TokenProvider == nil {
		return nil, errors.New("upstream: shard TokenProvider is required")
	}
	s := &Shard{
		index:            cfg.Index,
		wsURL:            cfg.WSURL,
		tokens:           cfg.TokenProvider,
		logger:           cfg.Logger,
		onFrame:          cfg.OnFrame,
		onConn:           cfg.OnConnected,
		readLimit:        cfg.ReadLimit,
		subscribeTimeout: cfg.SubscribeTimeout,
		commandTimeout:   cfg.CommandTimeout,
		idleStaleAfter:   cfg.IdleStaleAfter,
		watchdogInterval: cfg.WatchdogInterval,
		reconnectBase:    cfg.ReconnectBase,
		reconnectCap:     cfg.ReconnectCap,
		pending:          make(map[string]chan reqResult),
		stateCh:          make(chan struct{}),
		done:             make(chan struct{}),
		closedCh:         make(chan struct{}),
	}
	if s.logger == nil {
		s.logger = slog.Default()
	}
	if s.subscribeTimeout <= 0 {
		s.subscribeTimeout = defaultWSSubscribeTimeout
	}
	if s.commandTimeout <= 0 {
		s.commandTimeout = defaultWSCommandTimeout
	}
	if s.idleStaleAfter <= 0 {
		s.idleStaleAfter = defaultWSIdleStaleAfter
	}
	if s.watchdogInterval <= 0 {
		s.watchdogInterval = defaultWSWatchdogInterval
	}
	if s.reconnectBase <= 0 {
		s.reconnectBase = defaultWSReconnectBase
	}
	if s.reconnectCap <= 0 {
		s.reconnectCap = defaultWSReconnectCap
	}
	if s.reconnectCap < s.reconnectBase {
		s.reconnectCap = s.reconnectBase
	}
	if s.readLimit <= 0 {
		s.readLimit = defaultWSReadLimit
	}
	// Proxy: nil prevents local loopback traffic from being hijacked by a
	// system-wide proxy (e.g. nuto-tun fake-ip) during the WS handshake.
	s.transport = &http.Transport{
		Proxy:                 nil,
		MaxIdleConnsPerHost:   8,
		IdleConnTimeout:       30 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
	s.httpClient = &http.Client{Transport: s.transport}
	return s, nil
}

// Index returns the shard index.
func (s *Shard) Index() int { return s.index }

// WSURLFromBase converts an http(s) base URL to the upstream /api/v1/ws URL.
func wsURLFromBase(baseURL string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil {
		return "", fmt.Errorf("upstream: invalid baseURL: %w", err)
	}
	switch strings.ToLower(u.Scheme) {
	case "http":
		u.Scheme = "ws"
	case "https":
		u.Scheme = "wss"
	case "ws", "wss":
	default:
		return "", fmt.Errorf("upstream: unsupported baseURL scheme %q", u.Scheme)
	}
	if u.Host == "" {
		return "", errors.New("upstream: baseURL host is required")
	}
	p := strings.TrimRight(u.Path, "/")
	switch {
	case p == "":
		p = "/api/v1/ws"
	case strings.HasSuffix(p, "/api/v1"):
		p += "/ws"
	default:
		p += "/api/v1/ws"
	}
	u.Path = p
	u.RawQuery = ""
	u.Fragment = ""
	return u.String(), nil
}

// Start launches the dial/read/reconnect loop.
func (s *Shard) Start(ctx context.Context) error {
	s.startMu.Lock()
	defer s.startMu.Unlock()
	if s.started.Load() {
		return errors.New("upstream: shard already started")
	}
	if s.closed.Load() {
		return ErrShardClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	shardCtx, cancel := context.WithCancel(ctx)
	s.mu.Lock()
	s.ctx = shardCtx
	s.cancel = cancel
	s.mu.Unlock()
	s.started.Store(true)
	go s.run(shardCtx)
	return nil
}

// Close stops the shard, closes the active connection, fails pending requests
// and waits for the run loop to exit. It is idempotent.
func (s *Shard) Close() {
	s.closeOnce.Do(func() {
		s.closed.Store(true)
		close(s.closedCh)
		s.mu.Lock()
		cancel := s.cancel
		conn := s.conn
		s.conn = nil
		s.connected = false
		pending := s.pending
		s.pending = make(map[string]chan reqResult)
		s.signalStateLocked()
		s.mu.Unlock()
		if cancel != nil {
			cancel()
		}
		if conn != nil {
			_ = conn.CloseNow()
		}
		failPending(pending, ErrShardClosed)
		if s.started.Load() {
			<-s.done
		}
		s.transport.CloseIdleConnections()
	})
}

func (s *Shard) run(ctx context.Context) {
	defer close(s.done)
	attempt := 0
	for {
		if ctx.Err() != nil || s.closed.Load() {
			return
		}
		conn, err := s.dial(ctx)
		if err != nil {
			if ctx.Err() != nil || s.closed.Load() {
				return
			}
			s.logger.Debug("upstream shard dial failed", "shard", s.index, "error", err)
			attempt++
			if !s.waitBackoff(ctx, attempt) {
				return
			}
			continue
		}
		attempt = 0
		s.attachConn(conn)
		connCtx, connCancel := context.WithCancel(ctx)
		readDone := make(chan struct{})
		go func() {
			defer close(readDone)
			defer connCancel()
			s.readLoop(connCtx, conn)
		}()
		wdDone := make(chan struct{})
		go func() {
			defer close(wdDone)
			s.watchdog(connCtx, conn)
		}()
		if s.onConn != nil {
			s.onConn(connCtx, s.index)
		}
		<-readDone
		connCancel()
		<-wdDone
		_ = conn.CloseNow()
		s.detachConn(conn)
		if ctx.Err() != nil || s.closed.Load() {
			return
		}
		attempt++
		if !s.waitBackoff(ctx, attempt) {
			return
		}
	}
}

func (s *Shard) dial(ctx context.Context) (*websocket.Conn, error) {
	token, err := s.tokens.Token()
	if err != nil {
		return nil, err
	}
	dctx, cancel := context.WithTimeout(ctx, defaultWSDialTimeout)
	defer cancel()
	header := http.Header{}
	header.Set("Authorization", "Bearer "+token)
	// Native clients do not set Origin; coder/websocket does not add it either.
	conn, resp, err := websocket.Dial(dctx, s.wsURL, &websocket.DialOptions{
		HTTPClient: s.httpClient,
		HTTPHeader: header,
	})
	if err != nil {
		if resp != nil {
			return nil, fmt.Errorf("upstream: ws dial failed (http %d): %w", resp.StatusCode, err)
		}
		return nil, fmt.Errorf("upstream: ws dial failed: %w", err)
	}
	conn.SetReadLimit(s.readLimit)
	return conn, nil
}

func (s *Shard) waitBackoff(ctx context.Context, attempt int) bool {
	maxDelay := s.reconnectBase
	for i := 1; i < attempt; i++ {
		if maxDelay >= s.reconnectCap/2 {
			maxDelay = s.reconnectCap
			break
		}
		maxDelay *= 2
	}
	if maxDelay > s.reconnectCap {
		maxDelay = s.reconnectCap
	}
	// Full Jitter: uniform(0, min(cap, base*2^(attempt-1))).
	delay := time.Duration(rand.Int64N(int64(maxDelay) + 1))
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (s *Shard) attachConn(conn *websocket.Conn) {
	s.connGen.Add(1)
	s.mu.Lock()
	s.conn = conn
	s.connected = true
	s.lastInbound.Store(time.Now().UnixNano())
	s.signalStateLocked()
	s.mu.Unlock()
}

// CurrentGeneration returns the monotonic connection generation for this
// shard (1 for the first connection, incremented on every reconnect).
func (s *Shard) CurrentGeneration() uint64 {
	return s.connGen.Load()
}

func (s *Shard) detachConn(conn *websocket.Conn) {
	s.mu.Lock()
	if s.conn != conn {
		s.mu.Unlock()
		return
	}
	s.conn = nil
	s.connected = false
	pending := s.pending
	s.pending = make(map[string]chan reqResult)
	s.signalStateLocked()
	s.mu.Unlock()
	failPending(pending, ErrShardDisconnected)
}

func (s *Shard) markDisconnected(conn *websocket.Conn, err error) {
	s.mu.Lock()
	if s.conn != conn {
		s.mu.Unlock()
		return
	}
	s.conn = nil
	s.connected = false
	pending := s.pending
	s.pending = make(map[string]chan reqResult)
	s.signalStateLocked()
	s.mu.Unlock()
	failPending(pending, err)
}

func (s *Shard) signalStateLocked() {
	if s.stateCh != nil {
		close(s.stateCh)
	}
	s.stateCh = make(chan struct{})
}

func failPending(pending map[string]chan reqResult, err error) {
	for _, ch := range pending {
		select {
		case ch <- reqResult{err: err}:
		default:
		}
	}
}

func (s *Shard) readLoop(ctx context.Context, conn *websocket.Conn) {
	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			readErr := fmt.Errorf("%w: %v", ErrShardDisconnected, err)
			if s.closed.Load() {
				readErr = ErrShardClosed
			}
			s.markDisconnected(conn, readErr)
			return
		}
		s.lastInbound.Store(time.Now().UnixNano())
		s.handleFrame(conn, data)
	}
}

func (s *Shard) handleFrame(conn *websocket.Conn, data []byte) {
	var head struct {
		Type      string `json:"type"`
		RequestID string `json:"request_id"`
	}
	if err := json.Unmarshal(data, &head); err != nil {
		return
	}
	switch head.Type {
	case "ping":
		// The upstream sends ping every 10s. Reply pong immediately and never
		// register a response waiter: upstream never responds to pong.
		s.sendPong(conn)
	case "pong":
		// ignored
	case "response":
		if head.RequestID == "" {
			return
		}
		var rf ResponseFrame
		if err := json.Unmarshal(data, &rf); err != nil {
			s.deliverResponse(head.RequestID, ResponseFrame{}, fmt.Errorf("upstream: decode response: %w", err))
			return
		}
		rf.Raw = append(json.RawMessage(nil), data...)
		s.deliverResponse(head.RequestID, rf, nil)
	default:
		if s.onFrame != nil {
			s.onFrame(s.index, data)
		}
	}
}

func (s *Shard) deliverResponse(reqID string, rf ResponseFrame, err error) {
	s.mu.Lock()
	ch, ok := s.pending[reqID]
	if ok {
		delete(s.pending, reqID)
	}
	s.mu.Unlock()
	if !ok {
		return
	}
	select {
	case ch <- reqResult{resp: rf, err: err}:
	default:
	}
}

func (s *Shard) sendPong(conn *websocket.Conn) {
	ctx, cancel := context.WithTimeout(s.shardContext(), defaultWSWriteTimeout)
	defer cancel()
	_ = s.writeRaw(ctx, conn, []byte(`{"type":"pong"}`))
}

func (s *Shard) shardContext() context.Context {
	s.mu.Lock()
	ctx := s.ctx
	s.mu.Unlock()
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

func (s *Shard) writeRaw(ctx context.Context, conn *websocket.Conn, data []byte) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	return conn.Write(ctx, websocket.MessageText, data)
}

func (s *Shard) watchdog(ctx context.Context, conn *websocket.Conn) {
	ticker := time.NewTicker(s.watchdogInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			last := time.Unix(0, s.lastInbound.Load())
			if now.Sub(last) > s.idleStaleAfter {
				s.logger.Debug("upstream shard stale; closing connection", "shard", s.index)
				_ = conn.CloseNow()
				return
			}
		}
	}
}

// buildFrame returns a copied frame map with type, request_id, and merged fields.
func buildFrame(frameType string, fields map[string]any) (map[string]any, string, error) {
	if strings.TrimSpace(frameType) == "" {
		return nil, "", errors.New("upstream: frame type is required")
	}
	frame := make(map[string]any, len(fields)+3)
	for k, v := range fields {
		if k == "type" {
			continue
		}
		frame[k] = v
	}
	frame["type"] = frameType
	reqID := ""
	if v, ok := frame["request_id"].(string); ok && v != "" {
		reqID = v
	}
	if reqID == "" {
		reqID = ulid.Make().String()
		frame["request_id"] = reqID
	}
	return frame, reqID, nil
}

// Request sends a frame with an auto-generated (or supplied) request_id and
// waits for the matching response. If out is non-nil the response is delivered
// there before returning.
func (s *Shard) Request(ctx context.Context, frameType string, payload map[string]any, out chan<- ResponseFrame) (string, error) {
	frame, reqID, err := buildFrame(frameType, payload)
	if err != nil {
		return "", err
	}
	timeout := s.commandTimeout
	if frameType == "subscribe" || frameType == "unsubscribe" {
		timeout = s.subscribeTimeout
	}
	resp, err := s.sendFrameAndWait(ctx, frame, reqID, timeout)
	if err != nil {
		return reqID, err
	}
	if out != nil {
		if ctx == nil {
			ctx = context.Background()
		}
		select {
		case out <- resp:
			return reqID, nil
		case <-ctx.Done():
			return reqID, ctx.Err()
		case <-s.closedCh:
			return reqID, ErrShardClosed
		}
	}
	return reqID, nil
}

// SendRequest sends a frame and waits for its response.
func (s *Shard) SendRequest(ctx context.Context, frameType string, fields map[string]any, timeout time.Duration) (ResponseFrame, error) {
	frame, reqID, err := buildFrame(frameType, fields)
	if err != nil {
		return ResponseFrame{}, err
	}
	if timeout <= 0 {
		if frameType == "subscribe" || frameType == "unsubscribe" {
			timeout = s.subscribeTimeout
		} else {
			timeout = s.commandTimeout
		}
	}
	return s.sendFrameAndWait(ctx, frame, reqID, timeout)
}

// Subscribe sends the upstream subscribe frame:
// {"type":"subscribe","request_id":"...","session_id":"...","agent_ids":[...]}.
func (s *Shard) Subscribe(ctx context.Context, sessionID string, agentIDs []string, timeout time.Duration) (ResponseFrame, error) {
	if timeout <= 0 {
		timeout = s.subscribeTimeout
	}
	fields := map[string]any{"session_id": sessionID}
	if len(agentIDs) > 0 {
		fields["agent_ids"] = append([]string(nil), agentIDs...)
	}
	return s.SendRequest(ctx, "subscribe", fields, timeout)
}

// Unsubscribe sends the upstream unsubscribe frame:
// {"type":"unsubscribe","request_id":"...","session_id":"...","agent_ids":[...]}.
func (s *Shard) Unsubscribe(ctx context.Context, sessionID string, agentIDs []string, timeout time.Duration) (ResponseFrame, error) {
	if timeout <= 0 {
		timeout = s.subscribeTimeout
	}
	fields := map[string]any{"session_id": sessionID}
	if len(agentIDs) > 0 {
		fields["agent_ids"] = append([]string(nil), agentIDs...)
	}
	return s.SendRequest(ctx, "unsubscribe", fields, timeout)
}

func (s *Shard) sendFrameAndWait(ctx context.Context, frame map[string]any, reqID string, timeout time.Duration) (ResponseFrame, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	waitCtx := ctx
	var cancel context.CancelFunc
	if timeout > 0 {
		waitCtx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	data, err := json.Marshal(frame)
	if err != nil {
		return ResponseFrame{}, err
	}
	var conn *websocket.Conn
	if !s.started.Load() {
		if s.closed.Load() {
			return ResponseFrame{}, ErrShardClosed
		}
		return ResponseFrame{}, ErrShardDisconnected
	}
	for {
		if s.closed.Load() {
			return ResponseFrame{}, ErrShardClosed
		}
		s.mu.Lock()
		conn = s.conn
		stateCh := s.stateCh
		s.mu.Unlock()
		if conn != nil {
			break
		}
		select {
		case <-stateCh:
		case <-waitCtx.Done():
			return ResponseFrame{}, timeoutErr(waitCtx, ctx, timeout, "wait connection")
		case <-s.closedCh:
			return ResponseFrame{}, ErrShardClosed
		}
	}

	ch := make(chan reqResult, 1)
	s.mu.Lock()
	if s.closed.Load() || s.conn != conn || conn == nil {
		s.mu.Unlock()
		if s.closed.Load() {
			return ResponseFrame{}, ErrShardClosed
		}
		return ResponseFrame{}, ErrShardDisconnected
	}
	s.pending[reqID] = ch
	s.mu.Unlock()

	cleanup := func() {
		s.mu.Lock()
		if cur, ok := s.pending[reqID]; ok && cur == ch {
			delete(s.pending, reqID)
		}
		s.mu.Unlock()
	}

	writeCtx, cancelWrite := context.WithTimeout(waitCtx, defaultWSWriteTimeout)
	writeErr := s.writeRaw(writeCtx, conn, data)
	cancelWrite()
	if writeErr != nil {
		cleanup()
		if s.closed.Load() {
			return ResponseFrame{}, ErrShardClosed
		}
		return ResponseFrame{}, fmt.Errorf("%w: write failed: %v", ErrShardDisconnected, writeErr)
	}

	select {
	case res := <-ch:
		return res.resp, res.err
	case <-waitCtx.Done():
		cleanup()
		return ResponseFrame{}, timeoutErr(waitCtx, ctx, timeout, "wait response")
	case <-s.closedCh:
		cleanup()
		return ResponseFrame{}, ErrShardClosed
	}
}

func timeoutErr(waitCtx, parent context.Context, timeout time.Duration, stage string) error {
	if parent != nil && parent.Err() != nil {
		return parent.Err()
	}
	if errors.Is(waitCtx.Err(), context.DeadlineExceeded) {
		if timeout > 0 {
			return fmt.Errorf("%w after %s (%s)", ErrRequestTimeout, timeout, stage)
		}
		return fmt.Errorf("%w (%s)", ErrRequestTimeout, stage)
	}
	return waitCtx.Err()
}
