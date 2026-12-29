package upstream

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"sync"
	"time"
)

// CommandSender is the upstream command boundary used by SubscriptionRegistry.
// It is an interface so the registry can be unit-tested with a mock sender.
type CommandSender interface {
	SendSubscribe(ctx context.Context, shard int, sessionID string, agentIDs []string) error
	SendUnsubscribe(ctx context.Context, shard int, sessionID string, agentIDs []string) error
}

// ShardGenerationProvider is optionally implemented by a CommandSender that
// knows the live connection generation per shard. It lets the registry skip
// duplicate resubscribes when a subscribe already landed on the current
// connection.
type ShardGenerationProvider interface {
	ShardGeneration(shard int) uint64
}

// RegistryConfig configures SubscriptionRegistry.
type RegistryConfig struct {
	// ShardForSession maps a session ID to its fixed shard. Defaults to shard 0.
	ShardForSession func(sessionID string) int
	// UnsubGrace delays upstream unsubscribe after the last downstream client
	// leaves (default 5s). Zero/negative falls back to 5s.
	UnsubGrace time.Duration
	Sender     CommandSender
	Logger     *slog.Logger
}

type registryKey struct {
	shard     int
	sessionID string
}

type agentState struct {
	clients            map[string]struct{}
	upstreamSubscribed bool
	upstreamGen        uint64
}

type sessionState struct {
	shard     int
	sessionID string
	agents    map[string]*agentState
	pending   map[string]struct{} // agents with 0 clients waiting for unsub grace
	timer     *time.Timer
	timerGen  uint64
}

// SubscriptionRegistry maintains, per (shard, session, agent), the set of
// downstream clients and whether upstream is currently subscribed.
//
// Upstream stores subscriptions in a per-connection Map (not reference-counted)
// and duplicate subscribe re-triggers sync/getOrRestoreAgent, so this registry
// only sends subscribe on 0->1 and only sends unsubscribe after a grace window
// once the client set is empty. The registry state mutex is never held during
// sender I/O; a striped per-session mutex serializes state+send for one session
// without blocking unrelated sessions.
type SubscriptionRegistry struct {
	shardForSession func(string) int
	grace           time.Duration
	sender          CommandSender
	genProvider     ShardGenerationProvider
	logger          *slog.Logger

	stateMu  sync.Mutex
	sessions map[registryKey]*sessionState
	closed   bool

	stripes [64]sync.Mutex
}

func NewSubscriptionRegistry(cfg RegistryConfig) (*SubscriptionRegistry, error) {
	if cfg.Sender == nil {
		return nil, errors.New("upstream: registry sender is required")
	}
	shardFor := cfg.ShardForSession
	if shardFor == nil {
		shardFor = func(string) int { return 0 }
	}
	grace := cfg.UnsubGrace
	if grace <= 0 {
		grace = 5 * time.Second
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	var gp ShardGenerationProvider
	if p, ok := cfg.Sender.(ShardGenerationProvider); ok {
		gp = p
	}
	return &SubscriptionRegistry{
		shardForSession: shardFor,
		grace:           grace,
		sender:          cfg.Sender,
		genProvider:     gp,
		logger:          logger,
		sessions:        make(map[registryKey]*sessionState),
	}, nil
}

func fnv1a32(s string) uint32 {
	const (
		offset = 2166136261
		prime  = 16777619
	)
	h := uint32(offset)
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= prime
	}
	return h
}

func (r *SubscriptionRegistry) stripe(k registryKey) *sync.Mutex {
	h := fnv1a32(k.sessionID)
	h ^= uint32(k.shard) * 2654435761
	return &r.stripes[h%uint32(len(r.stripes))]
}

func normalizeAgentIDs(agentIDs []string) []string {
	if len(agentIDs) == 0 {
		return []string{"main"}
	}
	seen := make(map[string]struct{}, len(agentIDs))
	out := make([]string, 0, len(agentIDs))
	for _, id := range agentIDs {
		if id == "" {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	if len(out) == 0 {
		return []string{"main"}
	}
	return out
}

// Subscribe registers clientID for the session's agents. An empty agentIDs
// slice defaults to ["main"] (matching upstream's default). Multiple newly
// needed agents for the same session are merged into one upstream subscribe.
func (r *SubscriptionRegistry) Subscribe(sessionID string, agentIDs []string, clientID string) error {
	if sessionID == "" {
		return errors.New("upstream: sessionID is required")
	}
	agents := normalizeAgentIDs(agentIDs)
	shard := r.shardForSession(sessionID)
	k := registryKey{shard: shard, sessionID: sessionID}
	stripe := r.stripe(k)
	stripe.Lock()
	defer stripe.Unlock()

	var toSubscribe []string
	r.stateMu.Lock()
	if r.closed {
		r.stateMu.Unlock()
		return ErrRegistryClosed
	}
	st := r.sessions[k]
	if st == nil {
		st = &sessionState{
			shard:     shard,
			sessionID: sessionID,
			agents:    make(map[string]*agentState),
			pending:   make(map[string]struct{}),
		}
		r.sessions[k] = st
	}
	for _, aid := range agents {
		as := st.agents[aid]
		if as == nil {
			as = &agentState{clients: make(map[string]struct{})}
			st.agents[aid] = as
		}
		as.clients[clientID] = struct{}{}
		if _, pending := st.pending[aid]; pending {
			delete(st.pending, aid)
			if len(st.pending) == 0 {
				r.cancelTimerLocked(st)
			}
		}
		if !as.upstreamSubscribed {
			toSubscribe = append(toSubscribe, aid)
		}
	}
	r.cleanupSessionLocked(k, st)
	r.stateMu.Unlock()

	if len(toSubscribe) == 0 {
		return nil
	}
	if err := r.sender.SendSubscribe(context.Background(), shard, sessionID, toSubscribe); err != nil {
		r.logger.Warn("upstream subscribe send failed", "shard", shard, "session_id", sessionID, "agents", toSubscribe, "error", err)
		return err
	}
	var gen uint64
	if r.genProvider != nil {
		gen = r.genProvider.ShardGeneration(shard)
	}
	r.stateMu.Lock()
	if r.closed {
		r.stateMu.Unlock()
		return ErrRegistryClosed
	}
	if st := r.sessions[k]; st != nil {
		for _, aid := range toSubscribe {
			if as := st.agents[aid]; as != nil && len(as.clients) > 0 {
				as.upstreamSubscribed = true
				as.upstreamGen = gen
			}
		}
	}
	r.stateMu.Unlock()
	return nil
}

// Unsubscribe removes clientID from the session's agents. An empty agentIDs
// slice unsubscribes every agent the client held in that session. Upstream
// unsubscribe is deferred by the grace timer until the set stays empty.
func (r *SubscriptionRegistry) Unsubscribe(sessionID string, agentIDs []string, clientID string) error {
	if sessionID == "" {
		return errors.New("upstream: sessionID is required")
	}
	shard := r.shardForSession(sessionID)
	k := registryKey{shard: shard, sessionID: sessionID}
	stripe := r.stripe(k)
	stripe.Lock()
	defer stripe.Unlock()

	var targets []string
	if len(agentIDs) > 0 {
		targets = agentIDs
	}
	r.stateMu.Lock()
	if r.closed {
		r.stateMu.Unlock()
		return ErrRegistryClosed
	}
	st := r.sessions[k]
	if st == nil {
		r.stateMu.Unlock()
		return nil
	}
	if len(targets) == 0 {
		targets = make([]string, 0, len(st.agents))
		for aid := range st.agents {
			targets = append(targets, aid)
		}
	}
	for _, aid := range targets {
		as := st.agents[aid]
		if as == nil {
			continue
		}
		if _, ok := as.clients[clientID]; !ok {
			continue
		}
		delete(as.clients, clientID)
		if len(as.clients) == 0 {
			if as.upstreamSubscribed {
				st.pending[aid] = struct{}{}
				r.ensureTimerLocked(st, k)
			} else {
				delete(st.agents, aid)
				delete(st.pending, aid)
			}
		}
	}
	r.cleanupSessionLocked(k, st)
	r.stateMu.Unlock()
	return nil
}

// ReleaseClient removes clientID from every session/agent (hard disconnect
// fallback). Agents left empty start the same grace timer as Unsubscribe.
func (r *SubscriptionRegistry) ReleaseClient(clientID string) {
	r.stateMu.Lock()
	if r.closed {
		r.stateMu.Unlock()
		return
	}
	affected := make([]registryKey, 0)
	for k, st := range r.sessions {
		found := false
		for _, as := range st.agents {
			if _, ok := as.clients[clientID]; ok {
				found = true
				break
			}
		}
		if found {
			affected = append(affected, k)
		}
	}
	r.stateMu.Unlock()
	sort.Slice(affected, func(i, j int) bool {
		if affected[i].shard != affected[j].shard {
			return affected[i].shard < affected[j].shard
		}
		return affected[i].sessionID < affected[j].sessionID
	})
	for _, k := range affected {
		r.releaseClientForKey(k, clientID)
	}
}

func (r *SubscriptionRegistry) releaseClientForKey(k registryKey, clientID string) {
	stripe := r.stripe(k)
	stripe.Lock()
	defer stripe.Unlock()
	r.stateMu.Lock()
	if r.closed {
		r.stateMu.Unlock()
		return
	}
	st := r.sessions[k]
	if st == nil {
		r.stateMu.Unlock()
		return
	}
	for aid, as := range st.agents {
		if _, ok := as.clients[clientID]; !ok {
			continue
		}
		delete(as.clients, clientID)
		if len(as.clients) == 0 {
			if as.upstreamSubscribed {
				st.pending[aid] = struct{}{}
				r.ensureTimerLocked(st, k)
			} else {
				delete(st.agents, aid)
				delete(st.pending, aid)
			}
		}
	}
	r.cleanupSessionLocked(k, st)
	r.stateMu.Unlock()
}

// OnShardReconnect re-subscribes every (session, agent) on this shard that has
// downstream clients, batched per session, and returns the affected session IDs
// (used by the pool to emit epoch callbacks). Zero-client pending entries are
// dropped because the fresh upstream connection has no subscriptions.
func (r *SubscriptionRegistry) OnShardReconnect(shard int) ([]string, error) {
	return r.OnShardReconnectContext(context.Background(), shard)
}

// OnShardReconnectContext is OnShardReconnect with a caller context that bounds
// the resubscribe sends (the pool passes the connection context so a dying
// connection aborts waiting immediately).
func (r *SubscriptionRegistry) OnShardReconnectContext(ctx context.Context, shard int) ([]string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	r.stateMu.Lock()
	if r.closed {
		r.stateMu.Unlock()
		return nil, ErrRegistryClosed
	}
	keys := make([]registryKey, 0)
	for k := range r.sessions {
		if k.shard == shard {
			keys = append(keys, k)
		}
	}
	r.stateMu.Unlock()
	sort.Slice(keys, func(i, j int) bool { return keys[i].sessionID < keys[j].sessionID })

	activeSessions := make([]string, 0, len(keys))
	var errs []error
	for _, k := range keys {
		stripe := r.stripe(k)
		stripe.Lock()
		r.stateMu.Lock()
		if r.closed {
			r.stateMu.Unlock()
			stripe.Unlock()
			return activeSessions, errors.Join(append(errs, ErrRegistryClosed)...)
		}
		st := r.sessions[k]
		if st == nil {
			r.stateMu.Unlock()
			stripe.Unlock()
			continue
		}
		var currentGen uint64
		if r.genProvider != nil {
			currentGen = r.genProvider.ShardGeneration(k.shard)
		}
		activeAgents := make([]string, 0, len(st.agents))
		sessionActive := false
		keptPending := false
		for aid, as := range st.agents {
			if len(as.clients) == 0 {
				if currentGen != 0 && as.upstreamSubscribed && as.upstreamGen == currentGen {
					// A grace-pending subscription belongs to this very connection
					// (e.g. subscribe+unsubscribe raced the initial connect callback).
					keptPending = true
					continue
				}
				delete(st.agents, aid)
				delete(st.pending, aid)
				continue
			}
			sessionActive = true
			if currentGen != 0 && as.upstreamSubscribed && as.upstreamGen == currentGen {
				// A subscribe already landed on this exact connection generation.
				continue
			}
			as.upstreamSubscribed = false
			as.upstreamGen = 0
			activeAgents = append(activeAgents, aid)
		}
		for aid := range st.pending {
			if _, ok := st.agents[aid]; !ok {
				delete(st.pending, aid)
			}
		}
		if !keptPending {
			r.cancelTimerLocked(st)
		}
		if !sessionActive {
			if len(st.agents) == 0 && len(st.pending) == 0 {
				delete(r.sessions, k)
			}
			r.stateMu.Unlock()
			stripe.Unlock()
			continue
		}
		sort.Strings(activeAgents)
		activeSessions = append(activeSessions, k.sessionID)
		if len(activeAgents) == 0 {
			r.stateMu.Unlock()
			stripe.Unlock()
			continue
		}
		r.stateMu.Unlock()

		if err := r.sender.SendSubscribe(ctx, k.shard, k.sessionID, activeAgents); err != nil {
			r.logger.Warn("upstream resubscribe failed", "shard", k.shard, "session_id", k.sessionID, "agents", activeAgents, "error", err)
			errs = append(errs, err)
		} else {
			r.stateMu.Lock()
			if r.closed {
				r.stateMu.Unlock()
				stripe.Unlock()
				return activeSessions, errors.Join(append(errs, ErrRegistryClosed)...)
			}
			if st := r.sessions[k]; st != nil {
				for _, aid := range activeAgents {
					if as := st.agents[aid]; as != nil && len(as.clients) > 0 {
						as.upstreamSubscribed = true
						as.upstreamGen = currentGen
					}
				}
			}
			r.stateMu.Unlock()
		}
		stripe.Unlock()
	}
	return activeSessions, errors.Join(errs...)
}

// SessionsOnShard returns session IDs on the shard that currently have at least
// one downstream client.
func (r *SubscriptionRegistry) SessionsOnShard(shard int) []string {
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	out := make([]string, 0)
	for k, st := range r.sessions {
		if k.shard != shard {
			continue
		}
		for _, as := range st.agents {
			if len(as.clients) > 0 {
				out = append(out, k.sessionID)
				break
			}
		}
	}
	sort.Strings(out)
	return out
}

// Close stops all grace timers and clears state. It is idempotent.
func (r *SubscriptionRegistry) Close() {
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	if r.closed {
		return
	}
	r.closed = true
	for _, st := range r.sessions {
		if st.timer != nil {
			st.timer.Stop()
			st.timer = nil
		}
		st.timerGen++
	}
	r.sessions = make(map[registryKey]*sessionState)
}

func (r *SubscriptionRegistry) onGraceExpired(k registryKey, gen uint64) {
	stripe := r.stripe(k)
	stripe.Lock()
	defer stripe.Unlock()

	var toUnsubscribe []string
	r.stateMu.Lock()
	if r.closed {
		r.stateMu.Unlock()
		return
	}
	st := r.sessions[k]
	if st == nil || st.timerGen != gen {
		r.stateMu.Unlock()
		return
	}
	st.timer = nil
	for aid := range st.pending {
		as := st.agents[aid]
		if as == nil {
			delete(st.pending, aid)
			continue
		}
		if len(as.clients) > 0 {
			delete(st.pending, aid)
			continue
		}
		if as.upstreamSubscribed {
			as.upstreamSubscribed = false
			toUnsubscribe = append(toUnsubscribe, aid)
		}
		delete(st.agents, aid)
		delete(st.pending, aid)
	}
	if len(toUnsubscribe) == 0 {
		r.cleanupSessionLocked(k, st)
		r.stateMu.Unlock()
		return
	}
	sort.Strings(toUnsubscribe)
	if len(st.agents) == 0 && len(st.pending) == 0 {
		delete(r.sessions, k)
	}
	r.stateMu.Unlock()

	if err := r.sender.SendUnsubscribe(context.Background(), k.shard, k.sessionID, toUnsubscribe); err != nil {
		r.logger.Warn("upstream unsubscribe send failed", "shard", k.shard, "session_id", k.sessionID, "agents", toUnsubscribe, "error", err)
	}
}

func (r *SubscriptionRegistry) ensureTimerLocked(st *sessionState, k registryKey) {
	if st.timer != nil || len(st.pending) == 0 {
		return
	}
	st.timerGen++
	gen := st.timerGen
	key := k
	st.timer = time.AfterFunc(r.grace, func() {
		r.onGraceExpired(key, gen)
	})
}

func (r *SubscriptionRegistry) cancelTimerLocked(st *sessionState) {
	if st.timer != nil {
		st.timer.Stop()
		st.timer = nil
		st.timerGen++
	}
}

func (r *SubscriptionRegistry) cleanupSessionLocked(k registryKey, st *sessionState) {
	if len(st.pending) == 0 {
		r.cancelTimerLocked(st)
	} else {
		r.ensureTimerLocked(st, k)
	}
	if len(st.agents) == 0 && len(st.pending) == 0 {
		r.cancelTimerLocked(st)
		delete(r.sessions, k)
	}
}
