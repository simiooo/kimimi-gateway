package locks

import (
	"context"
	"fmt"
	"sync"
)

// FieldChangeRequest describes an L3 agent_config field write.
type FieldChangeRequest struct {
	SessionID        string
	Field            string
	TargetValue      string
	WriterUserID     string
	ExpectedFieldRev int64
}

// FieldChangeResult reports the outcome of ApplyFieldChange.
type FieldChangeResult struct {
	SessionID     string
	Field         string
	Value         string
	PreviousValue string
	WriterUserID  string
	Rev           int64
	Changed       bool
}

type fieldKey struct {
	sessionID string
	field     string
}

type fieldState struct {
	rev          int64
	value        string
	lastWriterID string
	updatedAtMs  int64
}

// FieldWritePermit is the low-level serialization token returned by
// CheckAndAcquireFieldWrite. While held, no other writer for the same
// (sessionID, field) can enter the critical section; unrelated fields
// proceed in parallel.
//
// Contract: callers MUST call exactly one of Commit or Release (both are
// idempotent). Release after Commit is a no-op. If AlreadyApplied is true the
// target value already equaled the current value: no apply function should
// run, rev is NOT incremented, and no per-field lock is held.
type FieldWritePermit struct {
	SessionID      string
	Field          string
	ExpectedRev    int64
	CurrentRev     int64
	CurrentValue   string
	TargetValue    string
	WriterUserID   string
	AlreadyApplied bool

	reg          *FieldRevRegistry
	key          fieldKey
	releaseLock  func()
	mu           sync.Mutex
	done         bool
	committed    bool
	committedRev int64
}

// Commit records TargetValue as the new field value, atomically increments
// the field revision and releases the per-field serialization lock.
func (p *FieldWritePermit) Commit() (int64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.done {
		if p.committed {
			return p.committedRev, nil
		}
		return 0, ErrPermitReleased
	}
	p.done = true
	if p.AlreadyApplied {
		p.committed = true
		p.committedRev = p.CurrentRev
		return p.CurrentRev, nil
	}
	newRev, updatedAtMs := p.reg.applyCommitted(p.key, p.TargetValue, p.WriterUserID)
	p.committed = true
	p.committedRev = newRev
	if p.releaseLock != nil {
		p.releaseLock()
	}
	p.reg.eng.emit(Event{
		Type: EventFieldChanged, SessionID: p.SessionID, Field: p.Field,
		Value: p.TargetValue, WriterID: p.WriterUserID,
	})
	_ = updatedAtMs
	return newRev, nil
}

// Release abandons the write (without bumping the revision) and releases the
// per-field lock. Idempotent and safe after Commit.
func (p *FieldWritePermit) Release() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.done {
		return
	}
	p.done = true
	if p.releaseLock != nil {
		p.releaseLock()
	}
}

// FieldRevRegistry maintains monotonic per-(session_id, field) revisions and
// last-known values for agent_config fields (L3).
type FieldRevRegistry struct {
	eng *engine

	mu     sync.Mutex
	fields map[fieldKey]*fieldState
	keys   *keyedMutex
}

// NewFieldRevRegistry constructs a standalone L3 registry. Call Close on
// shutdown.
func NewFieldRevRegistry(cfg ...Option) *FieldRevRegistry {
	return newFieldRevRegistryWithEngine(newEngine(defaultOptions(cfg)))
}

func newFieldRevRegistryWithEngine(eng *engine) *FieldRevRegistry {
	return &FieldRevRegistry{
		eng:    eng,
		fields: make(map[fieldKey]*fieldState),
		keys:   newKeyedMutex(),
	}
}

// Close stops the backing engine (standalone managers only).
func (r *FieldRevRegistry) Close() { r.eng.close() }

// CheckAndAcquireFieldWrite atomically validates expectedFieldRev for
// (sessionID, field) and acquires the per-field write serialization lock.
//
// Rules (docs/PLAN.md §5.1 L3):
//   - Different fields of the same session never block each other.
//   - Same field writes are serialized; the revision check happens inside the
//     serialized section immediately before the permit is returned.
//   - If the current value already equals targetValue, this returns a permit
//     with AlreadyApplied=true (idempotent success, Changed=false, rev NOT
//     incremented) regardless of expectedFieldRev.
//   - If expectedFieldRev matches the current revision, the permit is
//     returned with the per-field lock held until Commit/Release.
//   - Otherwise a structured *FieldConflictError (42003) is returned as the
//     second value with nil plain error.
func (r *FieldRevRegistry) CheckAndAcquireFieldWrite(ctx context.Context, sessionID, field string, expectedFieldRev int64, targetValue, writerUserID string) (*FieldWritePermit, *FieldConflictError, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if r.eng.isClosed() {
		return nil, nil, ErrManagerClosed
	}
	if sessionID == "" || field == "" {
		return nil, nil, fmt.Errorf("%w: session_id and field are required", ErrInvalidRequest)
	}
	key := fieldKey{sessionID: sessionID, field: field}
	lockKey := sessionID + "\x00" + field
	releaseLock, err := r.keys.acquire(ctx, lockKey)
	if err != nil {
		return nil, nil, err
	}

	r.mu.Lock()
	st := r.fields[key]
	var curRev int64
	var curVal, lastWriter string
	var updatedAtMs int64
	if st != nil {
		curRev = st.rev
		curVal = st.value
		lastWriter = st.lastWriterID
		updatedAtMs = st.updatedAtMs
	}

	if curVal == targetValue {
		r.mu.Unlock()
		releaseLock()
		return &FieldWritePermit{
			SessionID: sessionID, Field: field, ExpectedRev: expectedFieldRev,
			CurrentRev: curRev, CurrentValue: curVal, TargetValue: targetValue,
			WriterUserID: writerUserID, AlreadyApplied: true, reg: r, key: key,
		}, nil, nil
	}

	if expectedFieldRev != curRev {
		r.mu.Unlock()
		releaseLock()
		return nil, &FieldConflictError{
			SessionID: sessionID, Field: field, ExpectedRev: expectedFieldRev,
			CurrentRev: curRev, CurrentValue: curVal, TargetValue: targetValue,
			LastWriterID: lastWriter, UpdatedAtMs: updatedAtMs,
		}, nil
	}
	r.mu.Unlock()

	return &FieldWritePermit{
		SessionID: sessionID, Field: field, ExpectedRev: expectedFieldRev,
		CurrentRev: curRev, CurrentValue: curVal, TargetValue: targetValue,
		WriterUserID: writerUserID, reg: r, key: key, releaseLock: releaseLock,
	}, nil, nil
}

func (r *FieldRevRegistry) applyCommitted(key fieldKey, value, writerUserID string) (int64, int64) {
	nowMs := r.eng.nowMs()
	r.mu.Lock()
	st := r.fields[key]
	if st == nil {
		st = &fieldState{}
		r.fields[key] = st
	}
	st.rev++
	st.value = value
	st.lastWriterID = writerUserID
	st.updatedAtMs = nowMs
	rev := st.rev
	r.mu.Unlock()
	return rev, nowMs
}

// ApplyFieldChange is the high-level convenience method: it acquires the
// per-field serialization permit, short-circuits idempotent no-ops (applyFn
// is NOT called when the target already equals the current value), runs
// applyFn outside the registry mutex (external network timeouts are governed
// by the caller's ctx), then bumps the field revision on success. On applyFn
// error the lock is released and the revision is not bumped.
func (r *FieldRevRegistry) ApplyFieldChange(ctx context.Context, req FieldChangeRequest, applyFn func(ctx context.Context) error) (FieldChangeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	permit, conflict, err := r.CheckAndAcquireFieldWrite(ctx, req.SessionID, req.Field, req.ExpectedFieldRev, req.TargetValue, req.WriterUserID)
	if err != nil {
		return FieldChangeResult{}, err
	}
	if conflict != nil {
		return FieldChangeResult{}, conflict
	}
	if permit.AlreadyApplied {
		permit.Release()
		return FieldChangeResult{
			SessionID: req.SessionID, Field: req.Field, Value: req.TargetValue,
			PreviousValue: permit.CurrentValue, Rev: permit.CurrentRev, Changed: false,
		}, nil
	}
	if applyFn != nil {
		if err := applyFn(ctx); err != nil {
			permit.Release()
			return FieldChangeResult{}, err
		}
	}
	newRev, err := permit.Commit()
	if err != nil {
		return FieldChangeResult{}, err
	}
	return FieldChangeResult{
		SessionID: req.SessionID, Field: req.Field, Value: req.TargetValue,
		PreviousValue: permit.CurrentValue, WriterUserID: req.WriterUserID,
		Rev: newRev, Changed: true,
	}, nil
}

// GetFieldRev returns the current revision and cached canonical string value
// for (sessionID, field). Unknown fields return (0, "").
func (r *FieldRevRegistry) GetFieldRev(sessionID, field string) (int64, string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	st := r.fields[fieldKey{sessionID: sessionID, field: field}]
	if st == nil {
		return 0, ""
	}
	return st.rev, st.value
}

// BumpFieldRevOnUpstreamEvent calibrates the local field revision from an
// upstream agent frame / profile_revision event. It is idempotent: repeating
// the same observed value does not bump the revision (so duplicate upstream
// broadcasts never inflate fieldRev and cause spurious client conflicts).
// A previously unknown field starts at rev 1.
func (r *FieldRevRegistry) BumpFieldRevOnUpstreamEvent(sessionID, field, observedValue string) int64 {
	nowMs := r.eng.nowMs()
	r.mu.Lock()
	key := fieldKey{sessionID: sessionID, field: field}
	st := r.fields[key]
	var rev int64
	changed := false
	if st == nil {
		if observedValue == "" {
			r.mu.Unlock()
			return 0
		}
		st = &fieldState{rev: 1, value: observedValue, lastWriterID: "upstream", updatedAtMs: nowMs}
		r.fields[key] = st
		rev = 1
		changed = true
	} else if st.value != observedValue {
		st.rev++
		st.value = observedValue
		st.lastWriterID = "upstream"
		st.updatedAtMs = nowMs
		rev = st.rev
		changed = true
	} else {
		rev = st.rev
	}
	r.mu.Unlock()
	if changed {
		r.eng.emit(Event{
			Type: EventFieldChanged, SessionID: sessionID, Field: field,
			Value: observedValue, WriterID: "upstream",
		})
	}
	return rev
}
