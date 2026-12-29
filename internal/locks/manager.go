package locks

import (
	"context"
	"time"
)

// Default TTL / retention durations from docs/PLAN.md §5.1.
const (
	DefaultLeaseTTL            = 15 * time.Second
	DefaultAutoRenewInterval   = 5 * time.Second
	DefaultDragLockTTL         = 8 * time.Second
	DefaultSingleFlightTTL     = 5 * time.Second
	DefaultInteractionCacheTTL = 10 * time.Minute
)

type options struct {
	clock     Clock
	wheelTick time.Duration
	wheelSize int64
}

// Option configures a Manager or standalone sub-manager.
type Option func(*options)

// WithClock injects a custom clock (used by tests to advance long TTL
// windows without sleeping).
func WithClock(c Clock) Option {
	return func(o *options) {
		if c != nil {
			o.clock = c
		}
	}
}

// WithTimingWheel overrides the timing wheel resolution (default tick 20ms,
// wheel size 512). Intended for tests that need finer-grained expiry.
func WithTimingWheel(tick time.Duration, wheelSize int64) Option {
	return func(o *options) {
		if tick > 0 {
			o.wheelTick = tick
		}
		if wheelSize > 0 {
			o.wheelSize = wheelSize
		}
	}
}

func defaultOptions(cfg []Option) options {
	o := options{
		clock:     realClock{},
		wheelTick: 20 * time.Millisecond,
		wheelSize: 512,
	}
	for _, fn := range cfg {
		if fn != nil {
			fn(&o)
		}
	}
	return o
}

// Manager is the single facade over the four in-memory fine-grained lock
// sub-managers (L1 leases, L2 queue locks/queueRev/single-flight, L3 field
// revisions, L5 interaction decisions; L4 metadata checks are stateless
// helpers). All state is process-local and expires via a shared timing wheel.
// Call Close() on shutdown to stop the wheel and wait for background workers.
type Manager struct {
	Leases       *LeaseManager
	Fields       *FieldRevRegistry
	Queue        *QueueManager
	Interactions *InteractionManager
	Metadata     *MetadataRegistry

	eng *engine
}

// NewManager builds a Manager sharing one timing wheel, clock and event bus.
func NewManager(cfg ...Option) *Manager {
	eng := newEngine(defaultOptions(cfg))
	return &Manager{
		Leases:       newLeaseManagerWithEngine(eng),
		Fields:       newFieldRevRegistryWithEngine(eng),
		Queue:        newQueueManagerWithEngine(eng),
		Interactions: newInteractionManagerWithEngine(eng),
		Metadata:     NewMetadataRegistry(),
		eng:          eng,
	}
}

// Close stops the timing wheel, notification worker and waits for tracked
// callbacks/goroutines. Safe to call multiple times.
func (m *Manager) Close() {
	if m == nil || m.eng == nil {
		return
	}
	m.eng.close()
}

// Subscribe registers a buffered non-blocking event channel for lock state
// notifications. The returned unsubscribe function is idempotent and closes
// the channel.
func (m *Manager) Subscribe(buffer int) (<-chan Event, func()) {
	return m.eng.bus.subscribe(buffer)
}

// OnInteractionDecided registers a non-blocking callback invoked once per
// applied interaction decision (dispatched on a dedicated worker goroutine so
// a slow callback never blocks lock operations).
func (m *Manager) OnInteractionDecided(cb func(sessionID, interactionID, outcome, decidedBy string)) {
	m.eng.setOnInteractionDecided(cb)
}

// --- L1 delegation ---

func (m *Manager) AcquireLease(ctx context.Context, req LeaseRequest) (*LeaseHandle, *LockConflictError, error) {
	return m.Leases.AcquireLease(ctx, req)
}

func (m *Manager) ListLeases(scope string) []LeaseInfo { return m.Leases.ListLeases(scope) }
func (m *Manager) LeaseStats() LeaseStats              { return m.Leases.Stats() }
func (m *Manager) StartAutoRenew(ctx context.Context, h *LeaseHandle, interval time.Duration) func() {
	return m.Leases.StartAutoRenew(ctx, h, interval)
}

// --- L2 delegation ---

func (m *Manager) AcquireDragLock(ctx context.Context, sessionID, promptID, userID, userName string, ttl time.Duration) (*DragLockHandle, *LockConflictError, error) {
	return m.Queue.AcquireDragLock(ctx, sessionID, promptID, userID, userName, ttl)
}

func (m *Manager) RenewDragLock(h *DragLockHandle) error { return m.Queue.RenewDragLock(h) }
func (m *Manager) BumpQueueRev(sessionID, agentID string, upstreamGenerationHint ...string) uint64 {
	return m.Queue.BumpQueueRev(sessionID, agentID, upstreamGenerationHint...)
}
func (m *Manager) CurrentQueueRev(sessionID, agentID string) uint64 {
	return m.Queue.CurrentQueueRev(sessionID, agentID)
}
func (m *Manager) CompareQueueRev(sessionID, agentID string, baseRev uint64) (uint64, bool) {
	return m.Queue.CompareQueueRev(sessionID, agentID, baseRev)
}
func (m *Manager) TryAcquireSingleFlight(key string, ttl time.Duration) (func(), bool) {
	return m.Queue.TryAcquireSingleFlight(key, ttl)
}

// --- L3 delegation ---

func (m *Manager) CheckAndAcquireFieldWrite(ctx context.Context, sessionID, field string, expectedFieldRev int64, targetValue, writerUserID string) (*FieldWritePermit, *FieldConflictError, error) {
	return m.Fields.CheckAndAcquireFieldWrite(ctx, sessionID, field, expectedFieldRev, targetValue, writerUserID)
}

func (m *Manager) ApplyFieldChange(ctx context.Context, req FieldChangeRequest, applyFn func(ctx context.Context) error) (FieldChangeResult, error) {
	return m.Fields.ApplyFieldChange(ctx, req, applyFn)
}

func (m *Manager) GetFieldRev(sessionID, field string) (int64, string) {
	return m.Fields.GetFieldRev(sessionID, field)
}

func (m *Manager) BumpFieldRevOnUpstreamEvent(sessionID, field, observedValue string) int64 {
	return m.Fields.BumpFieldRevOnUpstreamEvent(sessionID, field, observedValue)
}

// --- L4 delegation ---

func (m *Manager) CheckMetadataChange(entityKind, entityID, field string, expectedRev, currentRev int64) *MetadataConflictError {
	return m.Metadata.CheckMetadataChange(entityKind, entityID, field, expectedRev, currentRev)
}

func (m *Manager) CheckMetadataChangeDetailed(entityKind, entityID, field string, expectedRev, currentRev int64, currentValue, newValue, updatedBy string) *MetadataConflictError {
	return m.Metadata.CheckMetadataChangeDetailed(entityKind, entityID, field, expectedRev, currentRev, currentValue, newValue, updatedBy)
}

// --- L5 delegation ---

func (m *Manager) DecideInteraction(ctx context.Context, sessionID, interactionID, outcome, decidedByUserID, decidedByName string, upstreamCall func(ctx context.Context) (InteractionUpstreamResult, error)) (InteractionDecisionResult, error) {
	return m.Interactions.DecideInteraction(ctx, sessionID, interactionID, outcome, decidedByUserID, decidedByName, upstreamCall)
}

func (m *Manager) GetInteractionDecision(interactionID string) (InteractionDecisionResult, bool) {
	return m.Interactions.GetInteractionDecision(interactionID)
}

func (m *Manager) ForgetForSession(sessionID string) { m.Interactions.ForgetForSession(sessionID) }
func (m *Manager) SetInteractionVerifyFn(fn InteractionVerifyFn) {
	m.Interactions.SetVerifyFn(fn)
}
