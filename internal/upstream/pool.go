package upstream

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"
)

// Config configures the upstream WebSocket shard pool.
type Config struct {
	BaseURL       string
	TokenProvider TokenProvider
	// Shards is the number of session shard connections (default 4, valid 1..16).
	Shards int
	// ControlShard enables a dedicated global event/control connection
	// (shards+1 total). Because its zero value is false, false means "default
	// enabled"; set DisableControlShard to true to turn it off.
	ControlShard        bool
	DisableControlShard bool

	// SubscribeTimeout bounds an upstream subscribe/unsubscribe response
	// (default 30s: cold session resume inside upstream can take 10s+).
	SubscribeTimeout time.Duration
	// CommandTimeout bounds other shard request/response commands (default 10s).
	CommandTimeout time.Duration
	// IdleStaleAfter forces reconnect when no upstream frame arrives for this
	// duration (default 25s).
	IdleStaleAfter time.Duration
	// WatchdogInterval checks staleness every interval (default 1s).
	WatchdogInterval time.Duration
	// ReconnectBase / ReconnectCap configure Full Jitter exponential backoff
	// (default 500ms / 10s).
	ReconnectBase time.Duration
	ReconnectCap  time.Duration
	// UnsubGrace delays upstream unsubscribe after the last downstream client
	// leaves an agent (default 5s).
	UnsubGrace time.Duration
	Logger     *slog.Logger
	ReadLimit  int64
}

// Pool owns the upstream WebSocket shard connections plus the subscription
// registry shared by all downstream clients.
type Pool struct {
	cfg      Config
	shards   []*Shard
	control  *Shard
	registry *SubscriptionRegistry

	startMu sync.Mutex
	started bool
	closed  bool
	ctx     context.Context
	cancel  context.CancelFunc

	closeOnce sync.Once
	closedCh  chan struct{}

	callbacksMu sync.RWMutex
	onEpoch     func(sessionID string, shard int, reason string)
	onGlobal    func([]byte)
	onShard     func(shard int, frame []byte)
}

func normalizePoolConfig(cfg Config) (Config, error) {
	cfg.BaseURL = strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if cfg.BaseURL == "" {
		return cfg, errors.New("upstream: BaseURL is required")
	}
	if _, err := wsURLFromBase(cfg.BaseURL); err != nil {
		return cfg, err
	}
	if cfg.TokenProvider == nil {
		return cfg, errors.New("upstream: TokenProvider is required")
	}
	if cfg.Shards == 0 {
		cfg.Shards = 4
	}
	if cfg.Shards < 1 || cfg.Shards > 16 {
		return cfg, fmt.Errorf("upstream: Shards must be between 1 and 16, got %d", cfg.Shards)
	}
	if cfg.SubscribeTimeout <= 0 {
		cfg.SubscribeTimeout = defaultWSSubscribeTimeout
	}
	if cfg.CommandTimeout <= 0 {
		cfg.CommandTimeout = defaultWSCommandTimeout
	}
	if cfg.IdleStaleAfter <= 0 {
		cfg.IdleStaleAfter = defaultWSIdleStaleAfter
	}
	if cfg.WatchdogInterval <= 0 {
		cfg.WatchdogInterval = defaultWSWatchdogInterval
	}
	if cfg.ReconnectBase <= 0 {
		cfg.ReconnectBase = defaultWSReconnectBase
	}
	if cfg.ReconnectCap <= 0 {
		cfg.ReconnectCap = defaultWSReconnectCap
	}
	if cfg.ReconnectCap < cfg.ReconnectBase {
		cfg.ReconnectCap = cfg.ReconnectBase
	}
	if cfg.UnsubGrace <= 0 {
		cfg.UnsubGrace = 5 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return cfg, nil
}

// NewPool validates cfg and constructs the (unstarted) pool.
func NewPool(cfg Config) (*Pool, error) {
	norm, err := normalizePoolConfig(cfg)
	if err != nil {
		return nil, err
	}
	wsURL, err := wsURLFromBase(norm.BaseURL)
	if err != nil {
		return nil, err
	}
	p := &Pool{cfg: norm, closedCh: make(chan struct{})}
	p.shards = make([]*Shard, norm.Shards)
	cleanup := func() {
		for _, sh := range p.shards {
			if sh != nil {
				sh.Close()
			}
		}
		if p.control != nil {
			p.control.Close()
		}
	}
	for i := 0; i < norm.Shards; i++ {
		index := i
		sh, err := NewShard(ShardConfig{
			Index:            index,
			WSURL:            wsURL,
			TokenProvider:    norm.TokenProvider,
			Logger:           norm.Logger,
			SubscribeTimeout: norm.SubscribeTimeout,
			CommandTimeout:   norm.CommandTimeout,
			IdleStaleAfter:   norm.IdleStaleAfter,
			WatchdogInterval: norm.WatchdogInterval,
			ReconnectBase:    norm.ReconnectBase,
			ReconnectCap:     norm.ReconnectCap,
			ReadLimit:        norm.ReadLimit,
			OnFrame: func(shard int, frame []byte) {
				p.handleShardFrame(shard, frame)
			},
			OnConnected: func(ctx context.Context, shard int) {
				p.handleShardConnected(ctx, shard)
			},
		})
		if err != nil {
			cleanup()
			return nil, err
		}
		p.shards[i] = sh
	}
	if !norm.DisableControlShard {
		sh, err := NewShard(ShardConfig{
			Index:            norm.Shards,
			WSURL:            wsURL,
			TokenProvider:    norm.TokenProvider,
			Logger:           norm.Logger,
			SubscribeTimeout: norm.SubscribeTimeout,
			CommandTimeout:   norm.CommandTimeout,
			IdleStaleAfter:   norm.IdleStaleAfter,
			WatchdogInterval: norm.WatchdogInterval,
			ReconnectBase:    norm.ReconnectBase,
			ReconnectCap:     norm.ReconnectCap,
			ReadLimit:        norm.ReadLimit,
			OnFrame: func(_ int, frame []byte) {
				p.handleGlobalFrame(frame)
			},
		})
		if err != nil {
			cleanup()
			return nil, err
		}
		p.control = sh
	}
	sender := &poolSender{p: p}
	reg, err := NewSubscriptionRegistry(RegistryConfig{
		ShardForSession: p.ShardForSession,
		UnsubGrace:      norm.UnsubGrace,
		Sender:          sender,
		Logger:          norm.Logger,
	})
	if err != nil {
		cleanup()
		return nil, err
	}
	p.registry = reg
	return p, nil
}

// ShardForSession returns the fixed shard index for sessionID using FNV-1a 32.
func (p *Pool) ShardForSession(sessionID string) int {
	return int(fnv1a32(sessionID) % uint32(p.cfg.Shards))
}

// ShardCount returns the number of session shards.
func (p *Pool) ShardCount() int { return len(p.shards) }

// ControlShardEnabled reports whether a dedicated control connection exists.
func (p *Pool) ControlShardEnabled() bool { return p.control != nil }

// Start launches all shard connection loops.
func (p *Pool) Start(ctx context.Context) error {
	p.startMu.Lock()
	defer p.startMu.Unlock()
	if p.started {
		return errors.New("upstream: pool already started")
	}
	if p.closed {
		return errors.New("upstream: pool closed")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	poolCtx, cancel := context.WithCancel(ctx)
	p.ctx = poolCtx
	p.cancel = cancel
	p.started = true
	for _, sh := range p.shards {
		if err := sh.Start(poolCtx); err != nil {
			cancel()
			p.started = false
			return err
		}
	}
	if p.control != nil {
		if err := p.control.Start(poolCtx); err != nil {
			cancel()
			p.started = false
			return err
		}
	}
	return nil
}

// Close stops all timers and shard connections and waits for their loops to exit.
func (p *Pool) Close() {
	p.closeOnce.Do(func() {
		close(p.closedCh)
		p.startMu.Lock()
		p.closed = true
		cancel := p.cancel
		p.startMu.Unlock()
		if cancel != nil {
			cancel()
		}
		p.registry.Close()
		for _, sh := range p.shards {
			sh.Close()
		}
		if p.control != nil {
			p.control.Close()
		}
	})
}

// OnSessionEpoch registers the callback emitted when a shard reconnects and
// its active sessions need epoch changes. It fires only for sessions on the
// reconnected shard that had downstream clients.
func (p *Pool) OnSessionEpoch(fn func(sessionID string, shard int, reason string)) {
	p.callbacksMu.Lock()
	p.onEpoch = fn
	p.callbacksMu.Unlock()
}

// OnGlobalEvent registers the callback for business frames received on the
// dedicated control connection. The byte slice is read-only shared data.
func (p *Pool) OnGlobalEvent(fn func([]byte)) {
	p.callbacksMu.Lock()
	p.onGlobal = fn
	p.callbacksMu.Unlock()
}

// OnShardEvent registers the callback for business frames received on session
// shards. The byte slice is read-only shared data (never append/mutate in place).
func (p *Pool) OnShardEvent(fn func(shard int, frame []byte)) {
	p.callbacksMu.Lock()
	p.onShard = fn
	p.callbacksMu.Unlock()
}

func (p *Pool) handleShardFrame(shard int, frame []byte) {
	p.callbacksMu.RLock()
	fn := p.onShard
	p.callbacksMu.RUnlock()
	if fn != nil {
		fn(shard, frame)
	}
}

func (p *Pool) handleGlobalFrame(frame []byte) {
	p.callbacksMu.RLock()
	fn := p.onGlobal
	p.callbacksMu.RUnlock()
	if fn != nil {
		fn(frame)
	}
}

func (p *Pool) handleShardConnected(ctx context.Context, shard int) {
	active, err := p.registry.OnShardReconnectContext(ctx, shard)
	if err != nil && !errors.Is(err, ErrRegistryClosed) {
		p.cfg.Logger.Warn("upstream shard resubscribe failed", "shard", shard, "error", err)
	}
	if ctx.Err() != nil {
		return
	}
	// Generation 1 is the initial connection, not a reconnect: no epoch change.
	if shard >= 0 && shard < len(p.shards) && p.shards[shard].CurrentGeneration() <= 1 {
		return
	}
	p.callbacksMu.RLock()
	fn := p.onEpoch
	p.callbacksMu.RUnlock()
	if fn != nil {
		for _, sid := range active {
			fn(sid, shard, "shard_reconnect")
		}
	}
}

// SubscribeDownstream registers a downstream client for these agents of a
// session. An empty agentIDs slice defaults to ["main"]. Only the 0->1
// transition sends an upstream subscribe; multiple newly needed agents are
// merged into one subscribe frame.
func (p *Pool) SubscribeDownstream(sessionID string, agentIDs []string, clientID string) error {
	return p.registry.Subscribe(sessionID, agentIDs, clientID)
}

// UnsubscribeDownstream removes a downstream client. Empty agentIDs unsubscribes
// every agent the client held in that session. Upstream unsubscribe is delayed
// by UnsubGrace and skipped if a client rejoins within the grace window.
func (p *Pool) UnsubscribeDownstream(sessionID string, agentIDs []string, clientID string) error {
	return p.registry.Unsubscribe(sessionID, agentIDs, clientID)
}

// ReleaseClient cleans up all subscriptions held by a downstream client (use on
// hard WebSocket disconnect without an explicit unsub).
func (p *Pool) ReleaseClient(clientID string) {
	p.registry.ReleaseClient(clientID)
}

// SendRequest sends a frame on the session's fixed shard (or on the dedicated
// control connection when sessionID is empty). It reuses fields["request_id"]
// when present, otherwise generates a ULID. If sessionID is non-empty and
// fields has no session_id, it is added automatically.
func (p *Pool) SendRequest(ctx context.Context, sessionID string, frameType string, fields map[string]any, timeout time.Duration) (ResponseFrame, error) {
	var sh *Shard
	if sessionID == "" {
		if p.control == nil {
			return ResponseFrame{}, errors.New("upstream: control shard is disabled")
		}
		sh = p.control
	} else {
		idx := p.ShardForSession(sessionID)
		sh = p.shards[idx]
	}
	if timeout <= 0 {
		timeout = p.cfg.CommandTimeout
	}
	reqFields := make(map[string]any, len(fields)+1)
	for k, v := range fields {
		if k == "type" {
			continue
		}
		reqFields[k] = v
	}
	if sessionID != "" {
		if _, ok := reqFields["session_id"]; !ok {
			reqFields["session_id"] = sessionID
		}
	}
	return sh.SendRequest(ctx, frameType, reqFields, timeout)
}

// CallOnSessionShard sends a caller-built frame (map with at least "type") on
// the fixed shard for sessionID. An existing request_id is reused; otherwise a
// ULID is generated.
func (p *Pool) CallOnSessionShard(ctx context.Context, sessionID string, frame map[string]any, timeout time.Duration) (ResponseFrame, error) {
	if frame == nil {
		return ResponseFrame{}, errors.New("upstream: frame is required")
	}
	frameType, ok := frame["type"].(string)
	if !ok || frameType == "" {
		return ResponseFrame{}, errors.New("upstream: frame missing string type")
	}
	fields := make(map[string]any, len(frame))
	for k, v := range frame {
		if k == "type" {
			continue
		}
		fields[k] = v
	}
	if sessionID != "" {
		if _, ok := fields["session_id"]; !ok {
			fields["session_id"] = sessionID
		}
	}
	if timeout <= 0 {
		timeout = p.cfg.CommandTimeout
	}
	idx := p.ShardForSession(sessionID)
	return p.shards[idx].SendRequest(ctx, frameType, fields, timeout)
}

type poolSender struct {
	p *Pool
}

// ShardGeneration implements ShardGenerationProvider.
func (s *poolSender) ShardGeneration(shard int) uint64 {
	if shard < 0 || shard >= len(s.p.shards) {
		return 0
	}
	return s.p.shards[shard].CurrentGeneration()
}

func (s *poolSender) SendSubscribe(ctx context.Context, shard int, sessionID string, agentIDs []string) error {
	if shard < 0 || shard >= len(s.p.shards) {
		return fmt.Errorf("upstream: invalid shard index %d", shard)
	}
	resp, err := s.p.shards[shard].Subscribe(ctx, sessionID, agentIDs, s.p.cfg.SubscribeTimeout)
	if err != nil {
		return err
	}
	if resp.Code != 0 {
		return &APIError{Code: resp.Code, Msg: resp.Msg}
	}
	return nil
}

func (s *poolSender) SendUnsubscribe(ctx context.Context, shard int, sessionID string, agentIDs []string) error {
	if shard < 0 || shard >= len(s.p.shards) {
		return fmt.Errorf("upstream: invalid shard index %d", shard)
	}
	resp, err := s.p.shards[shard].Unsubscribe(ctx, sessionID, agentIDs, s.p.cfg.SubscribeTimeout)
	if err != nil {
		return err
	}
	if resp.Code != 0 {
		return &APIError{Code: resp.Code, Msg: resp.Msg}
	}
	return nil
}

// ActiveSessionsOnShard returns sorted session IDs with downstream clients on shard.
func (p *Pool) ActiveSessionsOnShard(shard int) []string {
	out := p.registry.SessionsOnShard(shard)
	sort.Strings(out)
	return out
}
