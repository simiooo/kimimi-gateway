package gatewayws

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/simiooo/kimimi-gateway/internal/auth"
	"github.com/simiooo/kimimi-gateway/internal/collab"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/protocol"
)

// OutFrame is a structured outbound Gateway WS frame before JSON encoding.
type OutFrame struct {
	Type      string           `json:"type"`
	Channel   protocol.Channel `json:"channel"`
	RequestID string           `json:"request_id,omitempty"`
	Payload   map[string]any   `json:"payload,omitempty"`
}

func (f OutFrame) toEnvelope() protocol.Envelope {
	var raw json.RawMessage
	if f.Payload != nil {
		raw, _ = json.Marshal(f.Payload)
	}
	return protocol.Envelope{Type: f.Type, Channel: f.Channel, RequestID: f.RequestID, Payload: raw}
}

// SyncBridge abstracts internal/sync so gatewayws compiles and tests standalone.
type SyncBridge interface {
	HandleSubSync(ctx context.Context, p tenancy.Principal, clientID string, payload map[string]any) ([]OutFrame, error)
	HandleUnsub(clientID string, payload map[string]any) error
	HandleDigest(ctx context.Context, p tenancy.Principal, clientID string, payload map[string]any) (OutFrame, error)
	RemoveClient(clientID string)
}

// UpstreamIngestor is optionally implemented by SyncBridge for upstream frame journaling.
type UpstreamIngestor interface {
	IngestUpstreamFrame(sessionID, agentID string, rawFrame []byte) error
}

type UpstreamRequester interface {
	SendRequest(ctx context.Context, sessionID string, frameType string, fields map[string]any, timeout time.Duration) (ResponseLike, error)
}

// PoolRequester adapts *upstream.Pool via its CallOnSessionShard method.
type PoolRequester struct {
	Call func(ctx context.Context, sessionID string, frame map[string]any, timeout time.Duration) (UpstreamCallResult, error)
}

type UpstreamCallResult struct {
	RequestID string
	Code      int
	Msg       string
	Data      json.RawMessage
	Task      json.RawMessage
	Raw       json.RawMessage
}

type ResponseLike = UpstreamCallResult

// TaskForwarder handles task.* WS commands on upstream.
type TaskForwarder func(ctx context.Context, sessionID string, frame map[string]any, timeout time.Duration) (UpstreamCallResult, error)

// PromptCommitter handles composer.commit_send.
type PromptCommitter func(ctx context.Context, p tenancy.Principal, sessionID string, rawBody []byte) (int, map[string]any, error)

// DeliveryCanceler handles composer.cancel_delivery.
type DeliveryCanceler func(ctx context.Context, p tenancy.Principal, sessionID, promptID string) (map[string]any, error)

type Config struct {
	// Tokens is required unless VerifyTokenFunc is provided (or AllowTestTokens for tests).
	Tokens         *auth.TokenService
	Resolver       tenancyACLResolver
	Rooms          *collab.RoomManager // optional for tests focusing on non-collab channels
	Sync           SyncBridge          // optional: sub.sync returns 50301 if unconfigured
	TaskForward    TaskForwarder       // optional upstream task command forwarder
	PromptCommit   PromptCommitter     // optional WS composer.commit_send
	CancelDelivery DeliveryCanceler    // optional WS composer.cancel_delivery

	// Hooks for upstream subscription bridging when client subscribes via gateway.
	SubscribeUpstream   func(sessionID string, agentIDs []string, clientID string) error
	UnsubscribeUpstream func(sessionID string, agentIDs []string, clientID string) error

	// Presence / user display name resolver.
	DisplayNameFor func(ctx context.Context, userID string) string

	// Admin diagnostics & events/log sources (only invoked for system admins).
	DiagMetrics  func() map[string]any
	DiagInterval time.Duration // default 2s
	EventsLister func(limit int, beforeID int64) (events []map[string]any, nextBeforeID int64)
	LogsTail     func(tail int) []map[string]any

	OutBuffer       int           // default 256 messages per connection before slow-consumer kick
	MaxReadBytes    int64         // default 4MiB
	WriteTimeout    time.Duration // default 10s
	UpstreamTimeout time.Duration // default 10s
	IngestQueueSize int           // default 4096
	Logger          *slog.Logger
}

type tenancyACLResolver interface {
	Resolve(ctx context.Context, p tenancy.Principal, ref tenancy.ResourceRef) (tenancy.Decision, error)
}

// ClientConn represents one connected mobile/tablet WebSocket client.
type ClientConn struct {
	ID            string
	Principal     tenancy.Principal
	DeviceName    string
	ClientVersion string
	RemoteAddr    string
	ConnectedAt   time.Time

	ws      *websocket.Conn
	out     chan []byte
	done    chan struct{}
	ctx     context.Context
	cancel  context.CancelFunc
	once    sync.Once
	closeCd atomic.Int64

	sendMu          sync.Mutex // outbound ordering across handshake batch and Deliver
	roomsMu         sync.Mutex
	rooms           map[string]*peerRoomSub // keyed by canonical roomKey
	adminMu         sync.Mutex
	adminDiagCancel context.CancelFunc
	adminLogs       bool
	adminEvents     bool
	closedFlag      atomic.Bool
	lastActiveMs    atomic.Int64
}

type peerRoomSub struct {
	canonicalRoomKey string
	label            string // room_key value the client used (echoed back in broadcasts)
	sessionID        string
	agentID          string
	lastAwareness    []byte
	lastEditMs       int64
}

type roomState struct {
	peers map[string]*peerRoomSub // connID -> sub
}

// Hub manages all connected downstream WS clients and channel fan-out.
type Hub struct {
	cfg    Config
	mu     sync.RWMutex
	conns  map[string]*ClientConn
	byUser map[string]map[string]bool // userID -> set of connID

	roomsMu sync.RWMutex
	sendMu  sync.Mutex // serializes handshake batches and concurrent Deliver writes into out
	rooms   map[string]*roomState

	ingestCh  chan upstreamIngest
	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	closeOnce sync.Once
	closed    atomic.Bool

	connSeq atomic.Uint64
}

type upstreamIngest struct {
	sessionID string
	agentID   string
	raw       []byte
}

func NewHub(cfg Config) *Hub {
	if cfg.OutBuffer <= 0 {
		cfg.OutBuffer = 256
	}
	if cfg.MaxReadBytes <= 0 {
		cfg.MaxReadBytes = 4 << 20
	}
	if cfg.WriteTimeout <= 0 {
		cfg.WriteTimeout = 10 * time.Second
	}
	if cfg.UpstreamTimeout <= 0 {
		cfg.UpstreamTimeout = 10 * time.Second
	}
	if cfg.DiagInterval <= 0 {
		cfg.DiagInterval = 2 * time.Second
	}
	if cfg.IngestQueueSize <= 0 {
		cfg.IngestQueueSize = 4096
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	ctx, cancel := context.WithCancel(context.Background())
	h := &Hub{
		cfg:      cfg,
		conns:    make(map[string]*ClientConn),
		byUser:   make(map[string]map[string]bool),
		rooms:    make(map[string]*roomState),
		ingestCh: make(chan upstreamIngest, cfg.IngestQueueSize),
		ctx:      ctx,
		cancel:   cancel,
	}
	h.wg.Add(1)
	go h.ingestLoop()
	return h
}

func (h *Hub) ingestLoop() {
	defer h.wg.Done()
	for {
		select {
		case <-h.ctx.Done():
			return
		case item := <-h.ingestCh:
			ing, ok := h.cfg.Sync.(UpstreamIngestor)
			if ok && ing != nil {
				_ = ing.IngestUpstreamFrame(item.sessionID, item.agentID, item.raw)
			}
		}
	}
}

// HandleUpstreamShardFrame is safe to pass to upstream.Pool.OnShardEvent — it
// enqueues non-blockingly and never does DB I/O on the Pool reader goroutine.
func (h *Hub) HandleUpstreamShardFrame(shard int, rawFrame []byte) {
	h.enqueueUpstream(rawFrame)
}

func (h *Hub) HandleUpstreamGlobalFrame(rawFrame []byte) {
	h.enqueueUpstream(rawFrame)
}

func (h *Hub) enqueueUpstream(rawFrame []byte) {
	if h.closed.Load() || len(rawFrame) == 0 {
		return
	}
	var m map[string]any
	if err := json.Unmarshal(rawFrame, &m); err != nil {
		return
	}
	sid, _ := m["session_id"].(string)
	if sid == "" {
		if sess, ok := m["session"].(map[string]any); ok {
			sid, _ = sess["id"].(string)
		}
	}
	if sid == "" {
		return // global non-session frame
	}
	aid, _ := m["agent_id"].(string)
	if aid == "" {
		aid = "main"
	}
	cp := append([]byte(nil), rawFrame...)
	select {
	case h.ingestCh <- upstreamIngest{sessionID: sid, agentID: aid, raw: cp}:
	default:
		h.cfg.Logger.Warn("gatewayws: upstream ingest queue full; dropping frame to resync later", "session_id", sid)
	}
}

func (h *Hub) newClientConn(ws *websocket.Conn, p tenancy.Principal, r *http.Request) *ClientConn {
	ctx, cancel := context.WithCancel(h.ctx)
	id := fmt.Sprintf("conn_%d_%x", h.connSeq.Add(1), time.Now().UnixNano()&0xffff)
	dev := r.Header.Get("X-Device-Name")
	if dev == "" {
		dev = r.URL.Query().Get("device_name")
	}
	ver := r.Header.Get("X-Client-Version")
	if ver == "" {
		ver = r.URL.Query().Get("client_version")
	}
	c := &ClientConn{
		ID: id, Principal: p, DeviceName: dev, ClientVersion: ver, RemoteAddr: r.RemoteAddr,
		ConnectedAt: time.Now(),
		ws:          ws,
		out:         make(chan []byte, h.cfg.OutBuffer),
		done:        make(chan struct{}),
		ctx:         ctx,
		cancel:      cancel,
		rooms:       make(map[string]*peerRoomSub),
	}
	c.lastActiveMs.Store(time.Now().UnixMilli())
	return c
}

// attach registers conn in hub and starts reader/writer pumps.
func (h *Hub) attach(c *ClientConn) {
	h.mu.Lock()
	if h.closed.Load() {
		h.mu.Unlock()
		_ = c.ws.CloseNow()
		return
	}
	h.conns[c.ID] = c
	if h.byUser[c.Principal.UserID] == nil {
		h.byUser[c.Principal.UserID] = make(map[string]bool)
	}
	h.byUser[c.Principal.UserID][c.ID] = true
	h.mu.Unlock()

	h.wg.Add(2)
	go func() { defer h.wg.Done(); h.writeLoop(c) }()
	go func() { defer h.wg.Done(); h.readLoop(c) }()
}

func (h *Hub) writeLoop(c *ClientConn) {
	for {
		select {
		case <-c.done:
			return
		default:
		}
		select {
		case <-c.done:
			return
		case b := <-c.out:
			wctx, cancel := context.WithTimeout(c.ctx, h.cfg.WriteTimeout)
			err := c.ws.Write(wctx, websocket.MessageText, b)
			cancel()
			if err != nil {
				h.disconnect(c, websocket.StatusNormalClosure, "write failed")
				return
			}
		}
	}
}

func (h *Hub) readLoop(c *ClientConn) {
	c.ws.SetReadLimit(h.cfg.MaxReadBytes)
	for {
		typ, data, err := c.ws.Read(c.ctx)
		if err != nil {
			h.disconnect(c, websocket.StatusNormalClosure, "read closed")
			return
		}
		c.lastActiveMs.Store(time.Now().UnixMilli())
		if typ != websocket.MessageText && typ != websocket.MessageBinary {
			continue
		}
		var env protocol.Envelope
		if err := json.Unmarshal(data, &env); err != nil {
			h.sendResponse(c, "", 40001, "invalid JSON envelope", nil, nil)
			continue
		}
		h.safeDispatch(c, &env)
	}
}

func (h *Hub) safeDispatch(c *ClientConn, env *protocol.Envelope) {
	defer func() {
		if r := recover(); r != nil {
			h.cfg.Logger.Error("gatewayws: panic in frame handler recovered", "type", env.Type, "panic", fmt.Sprint(r))
			if env.RequestID != "" {
				h.sendResponse(c, env.RequestID, 50001, "internal frame handler error", nil, nil)
			}
		}
	}()
	h.dispatch(c, env)
}

// disconnect is idempotent and safe to call concurrently from multiple goroutines.
func (h *Hub) disconnect(c *ClientConn, code websocket.StatusCode, reason string) {
	c.once.Do(func() {
		c.closedFlag.Store(true)
		close(c.done)
		c.cancel()
		c.closeCd.Store(int64(code))
		if c.ws != nil {
			_ = c.ws.CloseNow()
		}
		h.cleanupClientState(c)

		h.mu.Lock()
		if _, ok := h.conns[c.ID]; ok {
			delete(h.conns, c.ID)
			if m := h.byUser[c.Principal.UserID]; m != nil {
				delete(m, c.ID)
				if len(m) == 0 {
					delete(h.byUser, c.Principal.UserID)
				}
			}
		}
		h.mu.Unlock()
	})
}

func (h *Hub) cleanupClientState(c *ClientConn) {
	c.adminMu.Lock()
	if c.adminDiagCancel != nil {
		c.adminDiagCancel()
		c.adminDiagCancel = nil
	}
	c.adminLogs = false
	c.adminEvents = false
	c.adminMu.Unlock()

	// Leave all collab rooms.
	c.roomsMu.Lock()
	keys := make([]string, 0, len(c.rooms))
	for k := range c.rooms {
		keys = append(keys, k)
	}
	c.rooms = make(map[string]*peerRoomSub)
	c.roomsMu.Unlock()
	for _, rk := range keys {
		h.leaveRoom(c, rk)
	}

	if h.cfg.Sync != nil {
		h.cfg.Sync.RemoveClient(c.ID)
	}
}

// Close shuts down the hub, closes all client sockets, stops ingest loop and
// waits for all goroutines to finish. Idempotent.
func (h *Hub) Close() error {
	h.closeOnce.Do(func() {
		h.closed.Store(true)
		h.cancel()
		h.mu.RLock()
		conns := make([]*ClientConn, 0, len(h.conns))
		for _, c := range h.conns {
			conns = append(conns, c)
		}
		h.mu.RUnlock()
		for _, c := range conns {
			h.disconnect(c, websocket.StatusGoingAway, "server shutting down")
		}
		h.wg.Wait()
	})
	return nil
}

func (h *Hub) sendRaw(c *ClientConn, b []byte) bool {
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	return h.sendRawLocked(c, b)
}

// sendRawLocked enqueues without acquiring c.sendMu; caller must hold c.sendMu.
func (h *Hub) sendRawLocked(c *ClientConn, b []byte) bool {
	if c.closedFlag.Load() {
		return false
	}
	select {
	case <-c.done:
		return false
	default:
	}
	select {
	case c.out <- b:
		return true
	case <-c.done:
		return false
	default:
		// Slow consumer exceeded high-water buffer: disconnect without blocking others.
		go h.disconnect(c, 4008, "slow_consumer_high_watermark")
		return false
	}
}

func (h *Hub) sendOutFrame(c *ClientConn, f OutFrame) bool {
	return h.sendEnvelope(c, f.toEnvelope())
}

func (h *Hub) sendOutFramesBatchLocked(c *ClientConn, frames []OutFrame) {
	for _, f := range frames {
		if f.Channel == "" {
			f.Channel = protocol.ChannelSync
		}
		env := f.toEnvelope()
		b, err := json.Marshal(env)
		if err != nil {
			continue
		}
		if !h.sendRawLocked(c, b) {
			return
		}
	}
}

func (h *Hub) sendEnvelope(c *ClientConn, env protocol.Envelope) bool {
	if env.Channel == "" {
		env.Channel = protocol.ChannelSystem
	}
	b, err := json.Marshal(env)
	if err != nil {
		return false
	}
	return h.sendRaw(c, b)
}

func (h *Hub) sendResponse(c *ClientConn, reqID string, code int, msg string, data any, details map[string]any) {
	payload := map[string]any{"code": code, "msg": msg}
	if data != nil {
		if raw, err := json.Marshal(data); err == nil {
			var m map[string]any
			if json.Unmarshal(raw, &m) == nil && m != nil {
				payload["data"] = m
			} else {
				payload["data"] = data
			}
		}
	} else {
		payload["data"] = map[string]any{}
	}
	if details != nil {
		payload["details"] = details
	}
	env := protocol.Envelope{Type: string(protocol.MsgResponse), Channel: protocol.ChannelSystem, RequestID: reqID}
	raw, _ := json.Marshal(payload)
	env.Payload = raw
	h.sendEnvelope(c, env)
}

// SendToClient delivers a raw envelope to a specific clientID (used as sync Deliver callback).
func (h *Hub) SendToClient(clientID string, env protocol.Envelope) bool {
	h.mu.RLock()
	c := h.conns[clientID]
	h.mu.RUnlock()
	if c == nil {
		return false
	}
	return h.sendEnvelope(c, env)
}

// SendToClientOut delivers OutFrame to clientID.
func (h *Hub) SendToClientOut(clientID string, f OutFrame) bool {
	h.mu.RLock()
	c := h.conns[clientID]
	h.mu.RUnlock()
	if c == nil {
		return false
	}
	return h.sendOutFrame(c, f)
}

// SendToUser sends an envelope to all online connections of a user.
func (h *Hub) SendToUser(userID string, env protocol.Envelope) int {
	h.mu.RLock()
	ids := make([]string, 0, len(h.byUser[userID]))
	for id := range h.byUser[userID] {
		ids = append(ids, id)
	}
	conns := make([]*ClientConn, 0, len(ids))
	for _, id := range ids {
		if c := h.conns[id]; c != nil {
			conns = append(conns, c)
		}
	}
	h.mu.RUnlock()
	n := 0
	for _, c := range conns {
		if h.sendEnvelope(c, env) {
			n++
		}
	}
	return n
}

// BroadcastSession sends a session-scoped envelope only to connections whose
// principal currently has CanRead on sessionID (or explicit user list).
func (h *Hub) BroadcastSession(sessionID string, env protocol.Envelope) {
	if h.cfg.Resolver == nil {
		h.BroadcastAll(env)
		return
	}
	conns := h.snapshotConns()
	for _, c := range conns {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		d, err := h.cfg.Resolver.Resolve(ctx, c.Principal, tenancy.ResourceRef{SessionID: sessionID})
		cancel()
		if err == nil && d.CanRead {
			h.sendEnvelope(c, env)
		}
	}
}

// BroadcastAll sends an envelope to all connected clients (ACL-agnostic payloads only).
func (h *Hub) BroadcastAll(env protocol.Envelope) {
	for _, c := range h.snapshotConns() {
		h.sendEnvelope(c, env)
	}
}

func (h *Hub) snapshotConns() []*ClientConn {
	h.mu.RLock()
	defer h.mu.RUnlock()
	out := make([]*ClientConn, 0, len(h.conns))
	for _, c := range h.conns {
		out = append(out, c)
	}
	return out
}

// Stats for admin overview & diagnostics.
func (h *Hub) Stats() (onlineConns int, uniqueUsers int, subscriptions int) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	onlineConns = len(h.conns)
	uniqueUsers = len(h.byUser)
	return onlineConns, uniqueUsers, 0
}

// ConnectionsSnapshot implements adminapi.ConnectionsProvider-style listing.
func (h *Hub) ConnectionsSnapshot() []ConnInfoRecord {
	out := []ConnInfoRecord{}
	for _, c := range h.snapshotConns() {
		c.roomsMu.Lock()
		subs := make([]string, 0, len(c.rooms))
		for k := range c.rooms {
			subs = append(subs, k)
		}
		c.roomsMu.Unlock()
		out = append(out, ConnInfoRecord{
			ConnID: c.ID, UserID: c.Principal.UserID, DeviceName: c.DeviceName,
			RemoteAddr: c.RemoteAddr, ConnectedAtMs: c.ConnectedAt.UnixMilli(),
			Subscriptions: subs, Lag: int64(len(c.out)),
		})
	}
	return out
}

type ConnInfoRecord struct {
	ConnID        string
	UserID        string
	DeviceName    string
	RemoteAddr    string
	ConnectedAtMs int64
	Subscriptions []string
	Lag           int64
}

// KickConnection forcibly disconnects a connection by ID (admin action).
func (h *Hub) KickConnection(connID, reason string) bool {
	h.mu.RLock()
	c := h.conns[connID]
	h.mu.RUnlock()
	if c == nil {
		return false
	}
	h.disconnect(c, websocket.StatusPolicyViolation, reason)
	return true
}

// RevokeUserSessions closes all WS connections belonging to userID with code 4401.
func (h *Hub) RevokeUserSessions(userID, reason string) {
	h.mu.RLock()
	m := h.byUser[userID]
	ids := make([]string, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	conns := make([]*ClientConn, 0, len(ids))
	for _, id := range ids {
		if c := h.conns[id]; c != nil {
			conns = append(conns, c)
		}
	}
	h.mu.RUnlock()
	for _, c := range conns {
		env := protocol.Envelope{Type: string(protocol.MsgAccessRevoked), Channel: protocol.ChannelSync}
		raw, _ := json.Marshal(map[string]any{"scope": "user", "reason": reason})
		env.Payload = raw
		h.sendEnvelope(c, env)
		h.disconnect(c, 4401, reason)
	}
}

// RevokeSessionAccess notifies a specific user (or all subscribed users if userID empty)
// about access revocation on sessionID and drops their sync subscriptions so they
// must re-authenticate/re-subscribe under new ACL.
func (h *Hub) RevokeSessionAccess(sessionID, userID, reason string) {
	raw, _ := json.Marshal(map[string]any{"scope": "session", "session_id": sessionID, "reason": reason})
	env := protocol.Envelope{Type: string(protocol.MsgAccessRevoked), Channel: protocol.ChannelSync, Payload: raw}
	if userID != "" {
		h.SendToUser(userID, env)
		// Disconnect subscriptions on server side: drop sync client state so stale frames stop flowing.
		h.mu.RLock()
		var targets []*ClientConn
		for id := range h.byUser[userID] {
			if c := h.conns[id]; c != nil {
				targets = append(targets, c)
			}
		}
		h.mu.RUnlock()
		for _, c := range targets {
			if h.cfg.Sync != nil {
				h.cfg.Sync.RemoveClient(c.ID)
			}
			if h.cfg.SubscribeUpstream != nil {
				_ = h.cfg.UnsubscribeUpstream(sessionID, nil, c.ID)
			}
		}
		return
	}
	// userID empty: notify all conns with CanRead previously / subscribed; simplest send to all and clear sync subs.
	h.BroadcastAll(env)
	for _, c := range h.snapshotConns() {
		if h.cfg.Sync != nil {
			h.cfg.Sync.RemoveClient(c.ID)
		}
	}
}

func mustRaw(v any) json.RawMessage {
	b, _ := json.Marshal(v)
	return b
}
