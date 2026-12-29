package locks

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// L2 queue drag soft-lock key format.
func DragLockKey(sessionID, promptID string) string {
	return "queue_drag:" + sessionID + ":" + promptID
}

// DragLockHandle is the capability token for an L2 queue drag soft lock.
// Release is idempotent and token-checked: a late Release from a superseded
// handle (e.g. after same-user reentrant renewal) never removes the new lock.
type DragLockHandle struct {
	Key          string
	SessionID    string
	PromptID     string
	Token        string
	HolderUserID string
	HolderName   string

	expiresAtMs atomic.Int64

	qm          *QueueManager
	releaseOnce sync.Once
}

// ExpiresAtMs returns the current drag lock deadline.
func (h *DragLockHandle) ExpiresAtMs() int64 { return h.expiresAtMs.Load() }

// ExpiresAt returns the current drag lock deadline as time.Time.
func (h *DragLockHandle) ExpiresAt() time.Time {
	return time.UnixMilli(h.expiresAtMs.Load())
}

// Renew extends the drag lock TTL by its original TTL.
func (h *DragLockHandle) Renew() error {
	if h == nil || h.qm == nil {
		return ErrLeaseExpired
	}
	return h.qm.renewDragLock(h)
}

// Release releases the drag lock. Idempotent and token-checked.
func (h *DragLockHandle) Release() {
	if h == nil || h.qm == nil {
		return
	}
	h.releaseOnce.Do(func() { h.qm.releaseDragLock(h) })
}

// DragLockInfo is a diagnostic snapshot of an active drag lock.
type DragLockInfo struct {
	Key          string
	SessionID    string
	PromptID     string
	HolderUserID string
	HolderName   string
	ExpiresAtMs  int64
}

type dragRecord struct {
	key         string
	sessionID   string
	promptID    string
	token       string
	userID      string
	userName    string
	ttl         time.Duration
	expiresAtMs int64
}

type singleFlightRecord struct {
	key         string
	token       string
	ttl         time.Duration
	expiresAtMs int64
}

// QueueStats summarizes L2 queue lock activity.
type QueueStats struct {
	ActiveDragLocks      int
	ActiveSingleFlights  int
	DragConflicts        uint64
	DragReleased         uint64
	DragExpired          uint64
	SingleFlightAcquired uint64
	SingleFlightRejected uint64
}

// QueueManager implements L2: per-prompt drag soft locks, queueRev optimistic
// version counters and TTL single-flight locks for steer/abort.
type QueueManager struct {
	eng *engine

	dragMu sync.Mutex
	drags  map[string]*dragRecord

	sfMu sync.Mutex
	sf   map[string]*singleFlightRecord

	revMu sync.Mutex
	revs  map[string]uint64

	statsMu      sync.Mutex
	dragConf     uint64
	dragReleased uint64
	dragExpired  uint64
	sfAcquired   uint64
	sfRejected   uint64
}

// NewQueueManager constructs a standalone L2 manager. Call Close on shutdown.
func NewQueueManager(cfg ...Option) *QueueManager {
	return newQueueManagerWithEngine(newEngine(defaultOptions(cfg)))
}

func newQueueManagerWithEngine(eng *engine) *QueueManager {
	return &QueueManager{
		eng:   eng,
		drags: make(map[string]*dragRecord),
		sf:    make(map[string]*singleFlightRecord),
		revs:  make(map[string]uint64),
	}
}

// Close stops the backing engine (standalone managers only).
func (qm *QueueManager) Close() { qm.eng.close() }

// AcquireDragLock acquires a soft lock for dragging a single queued prompt
// (granularity: prompt_id, never the whole queue).
//
// Same-user reentrancy rule: if the same user already holds the lock for that
// prompt, the lock is renewed with a rotating token and a NEW handle is
// returned; the previous handle's token becomes invalid, so a late Release
// from the old handle cannot delete the refreshed lock.
func (qm *QueueManager) AcquireDragLock(ctx context.Context, sessionID, promptID, userID, userName string, ttl time.Duration) (*DragLockHandle, *LockConflictError, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if qm.eng.isClosed() {
		return nil, nil, ErrManagerClosed
	}
	if sessionID == "" || promptID == "" || userID == "" {
		return nil, nil, fmt.Errorf("%w: sessionID, promptID and userID are required", ErrInvalidRequest)
	}
	if ttl <= 0 {
		ttl = DefaultDragLockTTL
	}
	key := DragLockKey(sessionID, promptID)
	nowMs := qm.eng.nowMs()
	expiresAtMs := nowMs + ttl.Milliseconds()

	qm.dragMu.Lock()
	rec := qm.drags[key]
	if rec != nil && rec.expiresAtMs <= nowMs {
		delete(qm.drags, key)
		expired := *rec
		qm.dragMu.Unlock()
		qm.bumpDragExpired()
		qm.eng.emit(Event{
			Type: EventDragLockExpired, SessionID: expired.sessionID, PromptID: expired.promptID,
			Scope: expired.key, Kind: "queue_drag", HolderUserID: expired.userID, HolderName: expired.userName,
			ExpiresAtMs: expired.expiresAtMs,
		})
		qm.scheduleDragExpiry(key, expired.token, expired.ttl)
		qm.dragMu.Lock()
		rec = qm.drags[key]
	}
	if rec != nil {
		if rec.userID != userID {
			conflict := &LockConflictError{
				Scope: key, Kind: "queue_drag", HolderUserID: rec.userID,
				HolderName: rec.userName, Action: "adjust_queue_order",
				LeaseID: rec.token, ExpiresAtMs: rec.expiresAtMs,
			}
			qm.dragMu.Unlock()
			qm.bumpDragConflict()
			return nil, conflict, nil
		}
		// Same user reentrant acquire: renew with a rotated token.
		rec.token = newToken("dragtok")
		if userName != "" {
			rec.userName = userName
		}
		rec.ttl = ttl
		rec.expiresAtMs = expiresAtMs
		snapshot := *rec
		qm.dragMu.Unlock()
		qm.eng.schedule(ttl, func() { qm.expireDragLock(key, snapshot.token) })
		qm.eng.emit(Event{
			Type: EventDragLockAcquired, SessionID: sessionID, PromptID: promptID, Scope: key,
			Kind: "queue_drag", HolderUserID: snapshot.userID, HolderName: snapshot.userName,
			Action: "adjust_queue_order", ExpiresAtMs: expiresAtMs,
		})
		return newDragHandle(&snapshot, expiresAtMs, qm), nil, nil
	}

	rec = &dragRecord{
		key: key, sessionID: sessionID, promptID: promptID, token: newToken("dragtok"),
		userID: userID, userName: userName, ttl: ttl, expiresAtMs: expiresAtMs,
	}
	qm.drags[key] = rec
	snapshot := *rec
	qm.dragMu.Unlock()

	qm.eng.schedule(ttl, func() { qm.expireDragLock(key, snapshot.token) })
	qm.eng.emit(Event{
		Type: EventDragLockAcquired, SessionID: sessionID, PromptID: promptID, Scope: key,
		Kind: "queue_drag", HolderUserID: snapshot.userID, HolderName: snapshot.userName,
		Action: "adjust_queue_order", ExpiresAtMs: expiresAtMs,
	})
	return newDragHandle(&snapshot, expiresAtMs, qm), nil, nil
}

func newDragHandle(rec *dragRecord, expiresAtMs int64, qm *QueueManager) *DragLockHandle {
	h := &DragLockHandle{
		Key: rec.key, SessionID: rec.sessionID, PromptID: rec.promptID, Token: rec.token,
		HolderUserID: rec.userID, HolderName: rec.userName, qm: qm,
	}
	h.expiresAtMs.Store(expiresAtMs)
	return h
}

func (qm *QueueManager) scheduleDragExpiry(key, token string, ttl time.Duration) {
	qm.eng.schedule(ttl, func() { qm.expireDragLock(key, token) })
}

func (qm *QueueManager) expireDragLock(key, token string) {
	qm.dragMu.Lock()
	rec := qm.drags[key]
	if rec == nil || rec.token != token {
		qm.dragMu.Unlock()
		return
	}
	nowMs := qm.eng.nowMs()
	if nowMs < rec.expiresAtMs {
		remaining := time.Duration(rec.expiresAtMs-nowMs) * time.Millisecond
		ttl := rec.ttl
		qm.dragMu.Unlock()
		qm.eng.schedule(remaining, func() { qm.expireDragLock(key, token) })
		_ = ttl
		return
	}
	delete(qm.drags, key)
	snapshot := *rec
	qm.dragMu.Unlock()
	qm.bumpDragExpired()
	qm.eng.emit(Event{
		Type: EventDragLockExpired, SessionID: snapshot.sessionID, PromptID: snapshot.promptID,
		Scope: snapshot.key, Kind: "queue_drag", HolderUserID: snapshot.userID,
		HolderName: snapshot.userName, ExpiresAtMs: snapshot.expiresAtMs,
	})
}

func (qm *QueueManager) renewDragLock(h *DragLockHandle) error {
	if qm.eng.isClosed() {
		return ErrManagerClosed
	}
	qm.dragMu.Lock()
	rec := qm.drags[h.Key]
	nowMs := qm.eng.nowMs()
	if rec == nil || rec.token != h.Token {
		qm.dragMu.Unlock()
		return ErrLeaseExpired
	}
	if rec.expiresAtMs <= nowMs {
		delete(qm.drags, h.Key)
		snapshot := *rec
		qm.dragMu.Unlock()
		qm.bumpDragExpired()
		qm.eng.emit(Event{
			Type: EventDragLockExpired, SessionID: snapshot.sessionID, PromptID: snapshot.promptID,
			Scope: snapshot.key, Kind: "queue_drag", HolderUserID: snapshot.userID,
			HolderName: snapshot.userName, ExpiresAtMs: snapshot.expiresAtMs,
		})
		return ErrLeaseExpired
	}
	newExpires := nowMs + rec.ttl.Milliseconds()
	rec.expiresAtMs = newExpires
	ttl := rec.ttl
	snapshot := *rec
	qm.dragMu.Unlock()

	h.expiresAtMs.Store(newExpires)
	qm.eng.schedule(ttl, func() { qm.expireDragLock(h.Key, h.Token) })
	qm.eng.emit(Event{
		Type: EventDragLockRenewed, SessionID: snapshot.sessionID, PromptID: snapshot.promptID,
		Scope: snapshot.key, Kind: "queue_drag", HolderUserID: snapshot.userID,
		HolderName: snapshot.userName, Action: "adjust_queue_order", ExpiresAtMs: newExpires,
	})
	return nil
}

// RenewDragLock extends the drag lock TTL (client drag heartbeat).
func (qm *QueueManager) RenewDragLock(h *DragLockHandle) error {
	if h == nil || h.qm != qm {
		return ErrLeaseExpired
	}
	return qm.renewDragLock(h)
}

func (qm *QueueManager) releaseDragLock(h *DragLockHandle) {
	qm.dragMu.Lock()
	rec := qm.drags[h.Key]
	if rec == nil || rec.token != h.Token {
		qm.dragMu.Unlock()
		return
	}
	delete(qm.drags, h.Key)
	snapshot := *rec
	qm.dragMu.Unlock()
	qm.statsMu.Lock()
	qm.dragReleased++
	qm.statsMu.Unlock()
	qm.eng.emit(Event{
		Type: EventDragLockReleased, SessionID: snapshot.sessionID, PromptID: snapshot.promptID,
		Scope: snapshot.key, Kind: "queue_drag", HolderUserID: snapshot.userID,
		HolderName: snapshot.userName, ExpiresAtMs: snapshot.expiresAtMs,
	})
}

// ListDragLocks returns active drag locks (all sessions when sessionID is "").
func (qm *QueueManager) ListDragLocks(sessionID string) []DragLockInfo {
	nowMs := qm.eng.nowMs()
	qm.dragMu.Lock()
	out := make([]DragLockInfo, 0, len(qm.drags))
	for key, rec := range qm.drags {
		if rec.expiresAtMs <= nowMs {
			delete(qm.drags, key)
			qm.bumpDragExpired()
			continue
		}
		if sessionID != "" && rec.sessionID != sessionID {
			continue
		}
		out = append(out, DragLockInfo{
			Key: rec.key, SessionID: rec.sessionID, PromptID: rec.promptID,
			HolderUserID: rec.userID, HolderName: rec.userName, ExpiresAtMs: rec.expiresAtMs,
		})
	}
	qm.dragMu.Unlock()
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}

// TryAcquireSingleFlight acquires a TTL-bounded single-flight lock for key
// (e.g. "steer:session:prompt" or "abort:session:prompt"). Default TTL is 5s
// so a crashed handler cannot deadlock the key forever. The release function
// is idempotent and token-checked (cannot release a newer holder's lock).
func (qm *QueueManager) TryAcquireSingleFlight(key string, ttl time.Duration) (release func(), ok bool) {
	if key == "" || qm.eng.isClosed() {
		return nil, false
	}
	if ttl <= 0 {
		ttl = DefaultSingleFlightTTL
	}
	nowMs := qm.eng.nowMs()
	expiresAtMs := nowMs + ttl.Milliseconds()

	qm.sfMu.Lock()
	rec := qm.sf[key]
	if rec != nil && rec.expiresAtMs <= nowMs {
		delete(qm.sf, key)
		rec = nil
	}
	if rec != nil {
		qm.sfMu.Unlock()
		qm.statsMu.Lock()
		qm.sfRejected++
		qm.statsMu.Unlock()
		return nil, false
	}
	rec = &singleFlightRecord{key: key, token: newToken("sf"), ttl: ttl, expiresAtMs: expiresAtMs}
	qm.sf[key] = rec
	token := rec.token
	qm.sfMu.Unlock()

	qm.statsMu.Lock()
	qm.sfAcquired++
	qm.statsMu.Unlock()
	qm.eng.schedule(ttl, func() { qm.expireSingleFlight(key, token) })
	qm.eng.emit(Event{
		Type: EventSingleFlightAcquired, Scope: key, Kind: "singleflight", LeaseID: token,
		ExpiresAtMs: expiresAtMs,
	})

	var once sync.Once
	release = func() {
		once.Do(func() {
			qm.sfMu.Lock()
			cur := qm.sf[key]
			if cur == nil || cur.token != token {
				qm.sfMu.Unlock()
				return
			}
			delete(qm.sf, key)
			qm.sfMu.Unlock()
			qm.eng.emit(Event{
				Type: EventSingleFlightReleased, Scope: key, Kind: "singleflight", LeaseID: token,
			})
		})
	}
	return release, true
}

func (qm *QueueManager) expireSingleFlight(key, token string) {
	qm.sfMu.Lock()
	rec := qm.sf[key]
	if rec == nil || rec.token != token {
		qm.sfMu.Unlock()
		return
	}
	nowMs := qm.eng.nowMs()
	if nowMs < rec.expiresAtMs {
		remaining := time.Duration(rec.expiresAtMs-nowMs) * time.Millisecond
		qm.sfMu.Unlock()
		qm.eng.schedule(remaining, func() { qm.expireSingleFlight(key, token) })
		return
	}
	delete(qm.sf, key)
	expiresAt := rec.expiresAtMs
	qm.sfMu.Unlock()
	qm.eng.emit(Event{
		Type: EventSingleFlightExpired, Scope: key, Kind: "singleflight", LeaseID: token,
		ExpiresAtMs: expiresAt,
	})
}

// queueRevKey builds the (session_id, agent_id) queueRev map key.
func queueRevKey(sessionID, agentID string) string {
	if agentID == "" {
		agentID = "main"
	}
	return sessionID + "\x00" + agentID
}

// BumpQueueRev increments and returns the optimistic queue revision for
// (sessionID, agentID). upstreamGenerationHint is reserved for optional
// generation dedup and currently ignored (simple monotonic increment per
// upstream queue frame, docs/PLAN.md §5.1 L2 / §21.1).
func (qm *QueueManager) BumpQueueRev(sessionID, agentID string, upstreamGenerationHint ...string) uint64 {
	if sessionID == "" {
		return 0
	}
	key := queueRevKey(sessionID, agentID)
	qm.revMu.Lock()
	qm.revs[key]++
	rev := qm.revs[key]
	qm.revMu.Unlock()
	qm.eng.emit(Event{
		Type: EventQueueRevBumped, SessionID: sessionID, AgentID: agentID, QueueRev: rev,
	})
	return rev
}

// CurrentQueueRev returns the current queueRev for (sessionID, agentID).
func (qm *QueueManager) CurrentQueueRev(sessionID, agentID string) uint64 {
	key := queueRevKey(sessionID, agentID)
	qm.revMu.Lock()
	defer qm.revMu.Unlock()
	return qm.revs[key]
}

// CompareQueueRev returns the current rev and whether baseRev matches it
// (exact match; callers implement intent-anchor rebase when it does not).
func (qm *QueueManager) CompareQueueRev(sessionID, agentID string, baseRev uint64) (uint64, bool) {
	cur := qm.CurrentQueueRev(sessionID, agentID)
	return cur, cur == baseRev
}

func (qm *QueueManager) bumpDragConflict() {
	qm.statsMu.Lock()
	qm.dragConf++
	qm.statsMu.Unlock()
}

func (qm *QueueManager) bumpDragExpired() {
	qm.statsMu.Lock()
	qm.dragExpired++
	qm.statsMu.Unlock()
}

// Stats returns a snapshot of L2 counters.
func (qm *QueueManager) Stats() QueueStats {
	nowMs := qm.eng.nowMs()
	qm.dragMu.Lock()
	activeDrag := 0
	for key, rec := range qm.drags {
		if rec.expiresAtMs <= nowMs {
			delete(qm.drags, key)
			continue
		}
		activeDrag++
	}
	qm.dragMu.Unlock()
	qm.sfMu.Lock()
	activeSF := 0
	for key, rec := range qm.sf {
		if rec.expiresAtMs <= nowMs {
			delete(qm.sf, key)
			continue
		}
		activeSF++
	}
	qm.sfMu.Unlock()
	qm.statsMu.Lock()
	defer qm.statsMu.Unlock()
	return QueueStats{
		ActiveDragLocks: activeDrag, ActiveSingleFlights: activeSF,
		DragConflicts: qm.dragConf, DragReleased: qm.dragReleased, DragExpired: qm.dragExpired,
		SingleFlightAcquired: qm.sfAcquired, SingleFlightRejected: qm.sfRejected,
	}
}
