package locks

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/RussellLuo/timingwheel"
)

// EventType enumerates lock state change notifications emitted for future WS
// broadcasting to room members ("who is compacting / who is reordering").
type EventType string

const (
	EventLeaseAcquired        EventType = "lease_acquired"
	EventLeaseRenewed         EventType = "lease_renewed"
	EventLeaseReleased        EventType = "lease_released"
	EventLeaseExpired         EventType = "lease_expired"
	EventDragLockAcquired     EventType = "queue_drag_acquired"
	EventDragLockRenewed      EventType = "queue_drag_renewed"
	EventDragLockReleased     EventType = "queue_drag_released"
	EventDragLockExpired      EventType = "queue_drag_expired"
	EventQueueRevBumped       EventType = "queue_rev_bumped"
	EventSingleFlightAcquired EventType = "singleflight_acquired"
	EventSingleFlightReleased EventType = "singleflight_released"
	EventSingleFlightExpired  EventType = "singleflight_expired"
	EventFieldChanged         EventType = "field_changed"
	EventInteractionDecided   EventType = "interaction_decided"
)

// Event is the payload delivered to subscribers on every lock state change.
type Event struct {
	Type EventType

	Scope        string
	Kind         string
	LeaseID      string
	HolderUserID string
	HolderName   string
	Action       string
	ExpiresAtMs  int64

	SessionID string
	AgentID   string
	PromptID  string
	Field     string
	Value     string
	WriterID  string
	QueueRev  uint64

	InteractionID   string
	Outcome         string
	DecidedByUserID string
	DecidedByName   string

	AtMs int64
}

type eventSubscriber struct {
	ch        chan Event
	closeOnce sync.Once
}

type eventBus struct {
	mu     sync.Mutex
	subs   map[*eventSubscriber]struct{}
	closed bool
}

func newEventBus() *eventBus {
	return &eventBus{subs: make(map[*eventSubscriber]struct{})}
}

func (b *eventBus) subscribe(buffer int) (<-chan Event, func()) {
	if buffer <= 0 {
		buffer = 64
	}
	sub := &eventSubscriber{ch: make(chan Event, buffer)}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		sub.closeOnce.Do(func() { close(sub.ch) })
		return sub.ch, func() {}
	}
	b.subs[sub] = struct{}{}
	b.mu.Unlock()

	var once sync.Once
	unsub := func() {
		once.Do(func() {
			b.mu.Lock()
			if _, ok := b.subs[sub]; ok {
				delete(b.subs, sub)
			}
			b.mu.Unlock()
			sub.closeOnce.Do(func() { close(sub.ch) })
		})
	}
	return sub.ch, unsub
}

// publish delivers events to every subscriber without ever blocking: a slow
// consumer with a full buffer simply drops that event for itself.
func (b *eventBus) publish(evt Event) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	for sub := range b.subs {
		select {
		case sub.ch <- evt:
		default:
		}
	}
}

func (b *eventBus) close() {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.closed = true
	subs := b.subs
	b.subs = make(map[*eventSubscriber]struct{})
	b.mu.Unlock()
	for sub := range subs {
		sub.closeOnce.Do(func() { close(sub.ch) })
	}
}

type decisionBroadcast struct {
	sessionID     string
	interactionID string
	outcome       string
	decidedBy     string
}

// engine owns the shared timing wheel, injectable clock, event bus and
// background notification dispatcher for a Manager (or a standalone
// sub-manager). Close is idempotent and waits for every tracked goroutine so
// goleak passes cleanly.
type engine struct {
	clock     Clock
	wheel     *timingwheel.TimingWheel
	wheelTick time.Duration
	bus       *eventBus

	mu        sync.Mutex
	closing   bool
	wg        sync.WaitGroup
	closeOnce sync.Once
	stopCh    chan struct{}

	decMu        sync.Mutex
	onDecided    func(sessionID, interactionID, outcome, decidedBy string)
	decQueue     []decisionBroadcast
	decSig       chan struct{}
	decScheduled atomic.Uint64
	decProcessed atomic.Uint64
}

func newEngine(opts options) *engine {
	tw := timingwheel.NewTimingWheel(opts.wheelTick, opts.wheelSize)
	tw.Start()
	e := &engine{
		clock:     opts.clock,
		wheel:     tw,
		wheelTick: opts.wheelTick,
		bus:       newEventBus(),
		stopCh:    make(chan struct{}),
		decSig:    make(chan struct{}, 1),
	}
	e.wg.Add(1)
	go e.notifyLoop()
	return e
}

func (e *engine) nowMs() int64 {
	return e.clock.Now().UnixMilli()
}

// schedule runs fn asynchronously when d elapses (or after Engine.Close, in
// which case it is skipped). Running callbacks are tracked so Close waits for
// them.
func (e *engine) schedule(d time.Duration, fn func()) {
	if min := e.wheelTick * 2; d < min {
		d = min
	}
	e.mu.Lock()
	if e.closing {
		e.mu.Unlock()
		return
	}
	e.wheel.AfterFunc(d, func() {
		e.mu.Lock()
		if e.closing {
			e.mu.Unlock()
			return
		}
		e.wg.Add(1)
		e.mu.Unlock()
		defer e.wg.Done()
		fn()
	})
	e.mu.Unlock()
}

// spawn starts a tracked background goroutine, returning false if the engine
// is already closing.
func (e *engine) spawn(fn func()) bool {
	e.mu.Lock()
	if e.closing {
		e.mu.Unlock()
		return false
	}
	e.wg.Add(1)
	e.mu.Unlock()
	go func() {
		defer e.wg.Done()
		fn()
	}()
	return true
}

func (e *engine) isClosed() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.closing
}

func (e *engine) emit(evt Event) {
	if evt.AtMs == 0 {
		evt.AtMs = e.nowMs()
	}
	e.bus.publish(evt)
}

func (e *engine) setOnInteractionDecided(cb func(sessionID, interactionID, outcome, decidedBy string)) {
	e.decMu.Lock()
	e.onDecided = cb
	e.decMu.Unlock()
}

func (e *engine) notifyInteractionDecided(sessionID, interactionID, outcome, decidedBy string) {
	b := decisionBroadcast{
		sessionID:     sessionID,
		interactionID: interactionID,
		outcome:       outcome,
		decidedBy:     decidedBy,
	}
	e.decMu.Lock()
	if e.onDecided == nil {
		e.decMu.Unlock()
		return
	}
	e.decQueue = append(e.decQueue, b)
	e.decMu.Unlock()
	e.decScheduled.Add(1)
	select {
	case e.decSig <- struct{}{}:
	default:
	}
}

func (e *engine) notifyLoop() {
	defer e.wg.Done()
	drain := func() {
		for {
			e.decMu.Lock()
			if len(e.decQueue) == 0 {
				e.decMu.Unlock()
				return
			}
			b := e.decQueue[0]
			e.decQueue = e.decQueue[1:]
			cb := e.onDecided
			e.decMu.Unlock()
			if cb != nil {
				func() {
					defer func() { _ = recover() }()
					cb(b.sessionID, b.interactionID, b.outcome, b.decidedBy)
				}()
			}
			e.decProcessed.Add(1)
		}
	}
	for {
		select {
		case <-e.decSig:
			drain()
		case <-e.stopCh:
			drain()
			return
		}
	}
}

func (e *engine) close() {
	e.closeOnce.Do(func() {
		e.mu.Lock()
		e.closing = true
		e.mu.Unlock()
		e.wheel.Stop()
		close(e.stopCh)
		e.wg.Wait()
		e.bus.close()
	})
}
