package locks

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// L1 mutation lease lock kinds (subgroups from docs/PLAN.md §5.1).
const (
	SubCompact   = "compact"
	SubHistory   = "history"
	SubLifecycle = "lifecycle"
)

// MutexGroupsConflict is the pure, table-driven L1 mutual exclusion matrix.
//
// Decision locked in by tests (see TestMutexGroupsConflictMatrix):
//   - lifecycle (delete/archive/restore/takeover) conflicts with every other
//     subgroup and with itself.
//   - history and compact conflict with each other as a conservative choice:
//     upstream fork/compact/undo all share the session history boundary and
//     the upstream holdSubmissionForWorktree/quiescence holds share the
//     history lock, so running them concurrently would let one rewrite the
//     history the other is reading.
//   - identical kinds always conflict (two compacts, two undos, etc.).
//   - unknown kinds only conflict with themselves; L2 queue operations are
//     not part of this matrix and do not conflict with compact (only
//     lifecycle excludes them, enforced at the queue lock layer).
func MutexGroupsConflict(a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	if a == b {
		return true
	}
	if a == SubLifecycle || b == SubLifecycle {
		return true
	}
	if (a == SubCompact && b == SubHistory) || (a == SubHistory && b == SubCompact) {
		return true
	}
	return false
}

func validLeaseKind(kind string) bool {
	switch kind {
	case SubCompact, SubHistory, SubLifecycle:
		return true
	default:
		return false
	}
}

// LeaseRequest describes an L1 mutation lease acquisition.
type LeaseRequest struct {
	Scope        string
	Kind         string
	HolderUserID string
	HolderName   string
	Action       string
	TTL          time.Duration
}

// LeaseInfo is a read-only snapshot for diagnostics and UI ("who holds
// what").
type LeaseInfo struct {
	LeaseID      string
	Scope        string
	Kind         string
	HolderUserID string
	HolderName   string
	Action       string
	AcquiredAtMs int64
	ExpiresAtMs  int64
}

// LeaseStats summarizes L1 lease activity.
type LeaseStats struct {
	ActiveLeases  int
	AcquiredTotal uint64
	RenewedTotal  uint64
	ReleasedTotal uint64
	ExpiredTotal  uint64
	ConflictTotal uint64
}

type leaseRecord struct {
	leaseID      string
	token        string
	scope        string
	kind         string
	holderUserID string
	holderName   string
	action       string
	ttl          time.Duration
	acquiredAtMs int64
	expiresAtMs  int64
}

// LeaseHandle is the capability token for an acquired L1 lease. Release is
// token-checked and idempotent: a late Release from an old handle can never
// release a lease that was re-acquired by someone else.
type LeaseHandle struct {
	LeaseID      string
	Token        string
	Scope        string
	Kind         string
	HolderUserID string
	HolderName   string
	Action       string

	expiresAtMs atomic.Int64

	lm          *LeaseManager
	releaseOnce sync.Once
}

// ExpiresAtMs returns the current lease deadline (updated by Renew).
func (h *LeaseHandle) ExpiresAtMs() int64 { return h.expiresAtMs.Load() }

// ExpiresAt returns the current lease deadline as time.Time.
func (h *LeaseHandle) ExpiresAt() time.Time {
	return time.UnixMilli(h.expiresAtMs.Load())
}

// Renew resets the lease TTL and returns nil, or ErrLeaseExpired if this
// handle is no longer the active owner (released, expired, superseded).
func (h *LeaseHandle) Renew() error {
	if h == nil || h.lm == nil {
		return ErrLeaseExpired
	}
	return h.lm.renewLease(h)
}

// Release releases the lease. It is idempotent: repeated calls are safe and
// only the first call with the matching lease token has any effect.
func (h *LeaseHandle) Release() {
	if h == nil || h.lm == nil {
		return
	}
	h.releaseOnce.Do(func() { h.lm.releaseLease(h) })
}

// LeaseManager is the L1 structural mutation lease lock manager.
type LeaseManager struct {
	eng *engine

	mu     sync.Mutex
	scopes map[string]map[string]*leaseRecord // scope -> leaseID -> record

	acquiredTotal uint64
	renewedTotal  uint64
	releasedTotal uint64
	expiredTotal  uint64
	conflictTotal uint64
}

// NewLeaseManager constructs a standalone L1 manager. Call Close on shutdown.
func NewLeaseManager(cfg ...Option) *LeaseManager {
	return newLeaseManagerWithEngine(newEngine(defaultOptions(cfg)))
}

func newLeaseManagerWithEngine(eng *engine) *LeaseManager {
	return &LeaseManager{
		eng:    eng,
		scopes: make(map[string]map[string]*leaseRecord),
	}
}

// Close stops the backing engine (only needed for standalone managers; the
// Manager owns its shared engine).
func (lm *LeaseManager) Close() { lm.eng.close() }

// AcquireLease tries to acquire an L1 lease.
//
// Return convention: a mutex-group conflict is NOT returned as a plain error;
// it is returned as the structured *LockConflictError second value (with nil
// handle, nil error). Plain errors are reserved for invalid requests,
// cancellation and closed-manager conditions.
func (lm *LeaseManager) AcquireLease(ctx context.Context, req LeaseRequest) (*LeaseHandle, *LockConflictError, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if lm.eng.isClosed() {
		return nil, nil, ErrManagerClosed
	}
	if req.Scope == "" {
		return nil, nil, fmt.Errorf("%w: scope is required", ErrInvalidRequest)
	}
	if !validLeaseKind(req.Kind) {
		return nil, nil, fmt.Errorf("%w: unknown lease kind %q", ErrInvalidRequest, req.Kind)
	}
	ttl := req.TTL
	if ttl <= 0 {
		ttl = DefaultLeaseTTL
	}
	nowMs := lm.eng.nowMs()
	expiresAtMs := nowMs + ttl.Milliseconds()

	lm.mu.Lock()
	recs := lm.scopes[req.Scope]
	// Lazy-prune expired records in this scope before checking conflicts.
	for id, rec := range recs {
		if rec.expiresAtMs <= nowMs {
			delete(recs, id)
			lm.expiredTotal++
			expired := *rec
			lm.eng.emit(Event{
				Type: EventLeaseExpired, Scope: expired.scope, Kind: expired.kind, LeaseID: expired.leaseID,
				HolderUserID: expired.holderUserID, HolderName: expired.holderName, Action: expired.action,
				ExpiresAtMs: expired.expiresAtMs,
			})
		}
	}
	var conflict *LockConflictError
	for _, rec := range recs {
		if MutexGroupsConflict(req.Kind, rec.kind) {
			conflict = &LockConflictError{
				Scope: req.Scope, Kind: rec.kind, HolderUserID: rec.holderUserID,
				HolderName: rec.holderName, Action: rec.action, LeaseID: rec.leaseID,
				ExpiresAtMs: rec.expiresAtMs,
			}
			break
		}
	}
	if conflict != nil {
		lm.conflictTotal++
		lm.mu.Unlock()
		return nil, conflict, nil
	}

	rec := &leaseRecord{
		leaseID:      newToken("lease"),
		token:        newToken("tok"),
		scope:        req.Scope,
		kind:         req.Kind,
		holderUserID: req.HolderUserID,
		holderName:   req.HolderName,
		action:       req.Action,
		ttl:          ttl,
		acquiredAtMs: nowMs,
		expiresAtMs:  expiresAtMs,
	}
	if recs == nil {
		recs = make(map[string]*leaseRecord)
		lm.scopes[req.Scope] = recs
	}
	recs[rec.leaseID] = rec
	lm.acquiredTotal++
	lm.mu.Unlock()

	lm.scheduleExpiry(rec.scope, rec.leaseID, rec.token, rec.ttl)
	lm.eng.emit(Event{
		Type: EventLeaseAcquired, Scope: rec.scope, Kind: rec.kind, LeaseID: rec.leaseID,
		HolderUserID: rec.holderUserID, HolderName: rec.holderName, Action: rec.action,
		ExpiresAtMs: rec.expiresAtMs,
	})

	h := &LeaseHandle{
		LeaseID: rec.leaseID, Token: rec.token, Scope: rec.scope, Kind: rec.kind,
		HolderUserID: rec.holderUserID, HolderName: rec.holderName, Action: rec.action,
		lm: lm,
	}
	h.expiresAtMs.Store(expiresAtMs)
	return h, nil, nil
}

func (lm *LeaseManager) scheduleExpiry(scope, leaseID, token string, ttl time.Duration) {
	lm.eng.schedule(ttl, func() {
		lm.expireLease(scope, leaseID, token)
	})
}

func (lm *LeaseManager) expireLease(scope, leaseID, token string) {
	lm.mu.Lock()
	recs := lm.scopes[scope]
	rec := recs[leaseID]
	if rec == nil || rec.token != token {
		lm.mu.Unlock()
		return
	}
	nowMs := lm.eng.nowMs()
	if nowMs < rec.expiresAtMs {
		// Fake clock has not reached the deadline yet: check again later.
		remainingMs := rec.expiresAtMs - nowMs
		lm.mu.Unlock()
		lm.eng.schedule(time.Duration(remainingMs)*time.Millisecond, func() {
			lm.expireLease(scope, leaseID, token)
		})
		return
	}
	delete(recs, leaseID)
	if len(recs) == 0 {
		delete(lm.scopes, scope)
	}
	lm.expiredTotal++
	expired := *rec
	lm.mu.Unlock()
	lm.eng.emit(Event{
		Type: EventLeaseExpired, Scope: expired.scope, Kind: expired.kind, LeaseID: expired.leaseID,
		HolderUserID: expired.holderUserID, HolderName: expired.holderName, Action: expired.action,
		ExpiresAtMs: expired.expiresAtMs,
	})
}

func (lm *LeaseManager) renewLease(h *LeaseHandle) error {
	if lm.eng.isClosed() {
		return ErrManagerClosed
	}
	lm.mu.Lock()
	recs := lm.scopes[h.Scope]
	rec := recs[h.LeaseID]
	if rec == nil || rec.token != h.Token {
		lm.mu.Unlock()
		return ErrLeaseExpired
	}
	nowMs := lm.eng.nowMs()
	if nowMs >= rec.expiresAtMs {
		delete(recs, h.LeaseID)
		if len(recs) == 0 {
			delete(lm.scopes, h.Scope)
		}
		lm.expiredTotal++
		expired := *rec
		lm.mu.Unlock()
		lm.eng.emit(Event{
			Type: EventLeaseExpired, Scope: expired.scope, Kind: expired.kind, LeaseID: expired.leaseID,
			HolderUserID: expired.holderUserID, HolderName: expired.holderName, Action: expired.action,
			ExpiresAtMs: expired.expiresAtMs,
		})
		return ErrLeaseExpired
	}
	ttl := rec.ttl
	newExpires := nowMs + ttl.Milliseconds()
	rec.expiresAtMs = newExpires
	lm.renewedTotal++
	lm.mu.Unlock()

	h.expiresAtMs.Store(newExpires)
	lm.scheduleExpiry(rec.scope, rec.leaseID, rec.token, ttl)
	lm.eng.emit(Event{
		Type: EventLeaseRenewed, Scope: rec.scope, Kind: rec.kind, LeaseID: rec.leaseID,
		HolderUserID: rec.holderUserID, HolderName: rec.holderName, Action: rec.action,
		ExpiresAtMs: newExpires,
	})
	return nil
}

func (lm *LeaseManager) releaseLease(h *LeaseHandle) {
	lm.mu.Lock()
	recs := lm.scopes[h.Scope]
	rec := recs[h.LeaseID]
	if rec == nil || rec.token != h.Token {
		lm.mu.Unlock()
		return
	}
	delete(recs, h.LeaseID)
	if len(recs) == 0 {
		delete(lm.scopes, h.Scope)
	}
	nowMs := lm.eng.nowMs()
	expired := nowMs >= rec.expiresAtMs
	if expired {
		lm.expiredTotal++
	} else {
		lm.releasedTotal++
	}
	snapshot := *rec
	lm.mu.Unlock()
	evtType := EventLeaseReleased
	if expired {
		evtType = EventLeaseExpired
	}
	lm.eng.emit(Event{
		Type: evtType, Scope: snapshot.scope, Kind: snapshot.kind, LeaseID: snapshot.leaseID,
		HolderUserID: snapshot.holderUserID, HolderName: snapshot.holderName, Action: snapshot.action,
		ExpiresAtMs: snapshot.expiresAtMs,
	})
}

// ListLeases returns active leases for scope (or all scopes when scope == "").
func (lm *LeaseManager) ListLeases(scope string) []LeaseInfo {
	nowMs := lm.eng.nowMs()
	lm.mu.Lock()
	var out []LeaseInfo
	for sc, recs := range lm.scopes {
		if scope != "" && sc != scope {
			continue
		}
		for id, rec := range recs {
			if rec.expiresAtMs <= nowMs {
				delete(recs, id)
				lm.expiredTotal++
				continue
			}
			out = append(out, LeaseInfo{
				LeaseID: rec.leaseID, Scope: rec.scope, Kind: rec.kind,
				HolderUserID: rec.holderUserID, HolderName: rec.holderName, Action: rec.action,
				AcquiredAtMs: rec.acquiredAtMs, ExpiresAtMs: rec.expiresAtMs,
			})
		}
		if len(recs) == 0 {
			delete(lm.scopes, sc)
		}
	}
	lm.mu.Unlock()
	sort.Slice(out, func(i, j int) bool {
		if out[i].ExpiresAtMs != out[j].ExpiresAtMs {
			return out[i].ExpiresAtMs < out[j].ExpiresAtMs
		}
		return out[i].LeaseID < out[j].LeaseID
	})
	return out
}

// Stats returns a snapshot of lease counters.
func (lm *LeaseManager) Stats() LeaseStats {
	nowMs := lm.eng.nowMs()
	lm.mu.Lock()
	active := 0
	for sc, recs := range lm.scopes {
		for id, rec := range recs {
			if rec.expiresAtMs <= nowMs {
				delete(recs, id)
				lm.expiredTotal++
				continue
			}
			active++
		}
		if len(recs) == 0 {
			delete(lm.scopes, sc)
		}
	}
	st := LeaseStats{
		ActiveLeases:  active,
		AcquiredTotal: lm.acquiredTotal,
		RenewedTotal:  lm.renewedTotal,
		ReleasedTotal: lm.releasedTotal,
		ExpiredTotal:  lm.expiredTotal,
		ConflictTotal: lm.conflictTotal,
	}
	lm.mu.Unlock()
	return st
}

// StartAutoRenew renews the handle every interval (default 5s) until ctx is
// cancelled, the handle is released/expired, or the manager closes. The
// returned stop function is idempotent and cancels the renew goroutine.
func (lm *LeaseManager) StartAutoRenew(ctx context.Context, h *LeaseHandle, interval time.Duration) func() {
	if ctx == nil {
		ctx = context.Background()
	}
	if interval <= 0 {
		interval = DefaultAutoRenewInterval
	}
	runCtx, cancel := context.WithCancel(ctx)
	stop := func() { cancel() }
	if h == nil {
		cancel()
		return stop
	}
	started := lm.eng.spawn(func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
				if err := h.Renew(); err != nil {
					return
				}
			}
		}
	})
	if !started {
		cancel()
	}
	return stop
}
