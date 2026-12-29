package collab

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/reearth/ygo/crdt"
	"github.com/riverqueue/river"
	"github.com/simiooo/kimimi-gateway/internal/jobs"
	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/uptrace/bun"
	"golang.org/x/sync/singleflight"
)

// Config configures a RoomManager. Zero values fall back to the defaults from
// docs/PLAN.md §22.16(B)(2): idle TTL 10 minutes, compact after 500 uncompacted
// updates or 30 minutes, maintenance sweep every 60 seconds.
type Config struct {
	IdleTTL             time.Duration
	CompactMaxUpdates   int
	CompactAge          time.Duration
	MaintenanceInterval time.Duration
	Now                 func() time.Time
	Logger              *slog.Logger
	// OnSlowConsumer is invoked (after room.mu is released) for each subscriber
	// whose bounded channel overflowed and was closed for resync.
	OnSlowConsumer func(roomKey, clientID string)
}

const (
	DefaultIdleTTL             = 10 * time.Minute
	DefaultCompactMaxUpdates   = 500
	DefaultCompactAge          = 30 * time.Minute
	DefaultMaintenanceInterval = 60 * time.Second
)

// RoomManager owns the in-memory draft rooms for one Gateway process and
// serialises all CRDT persistence against the shared database. A single
// manager is intended per process (single-instance file lock guarantees one
// writer process; docs/PLAN.md §22.16(B)(1)).
//
// Lock order: roomsMu -> room.mu. Code holding room.mu must never acquire
// roomsMu (see the Room locking comment). All database transactions are
// executed while holding room.mu for the affected room, and the sweeper's
// unload/compact paths only run with inflight==0.
type RoomManager struct {
	st    *store.Store
	river *river.Client[*sql.Tx]

	idleTTL             time.Duration
	compactMaxUpdates   int
	compactAge          time.Duration
	maintenanceInterval time.Duration
	now                 func() time.Time
	logger              *slog.Logger
	onSlowConsumer      func(roomKey, clientID string)

	roomsMu   sync.Mutex
	rooms     map[string]*Room
	closed    bool
	loadGroup singleflight.Group

	// sweepMu serialises SweepOnce, RunMaintenance ticks and Close's final
	// pass so a room is never compacted/unloaded by two goroutines at once.
	sweepMu sync.Mutex

	stopCh    chan struct{}
	wg        sync.WaitGroup
	closeOnce sync.Once
	maintOnce sync.Once
}

// NewRoomManager constructs a RoomManager. riverClient may be nil in unit
// tests; when nil, CommitSend still writes outbox rows atomically but does not
// call jobs.AdvanceLaneTx.
func NewRoomManager(st *store.Store, riverClient *river.Client[*sql.Tx], cfg Config) (*RoomManager, error) {
	if st == nil {
		return nil, ErrNilStore
	}
	m := &RoomManager{
		st:                  st,
		river:               riverClient,
		idleTTL:             cfg.IdleTTL,
		compactMaxUpdates:   cfg.CompactMaxUpdates,
		compactAge:          cfg.CompactAge,
		maintenanceInterval: cfg.MaintenanceInterval,
		now:                 cfg.Now,
		logger:              cfg.Logger,
		onSlowConsumer:      cfg.OnSlowConsumer,
		rooms:               make(map[string]*Room),
		stopCh:              make(chan struct{}),
	}
	if m.idleTTL <= 0 {
		m.idleTTL = DefaultIdleTTL
	}
	if m.compactMaxUpdates <= 0 {
		m.compactMaxUpdates = DefaultCompactMaxUpdates
	}
	if m.compactAge <= 0 {
		m.compactAge = DefaultCompactAge
	}
	if m.maintenanceInterval <= 0 {
		m.maintenanceInterval = DefaultMaintenanceInterval
	}
	if m.now == nil {
		m.now = time.Now
	}
	if m.logger == nil {
		m.logger = slog.Default()
	}
	return m, nil
}

// RoomLease is a reference-counted handle keeping a Room alive (inflight > 0)
// so the sweeper cannot unload it. Release is idempotent and must be called
// once when the caller is done with Room().
type RoomLease struct {
	mgr  *RoomManager
	room *Room
	once sync.Once
}

// Room returns the leased room. The pointer is valid until Release.
func (l *RoomLease) Room() *Room {
	if l == nil {
		return nil
	}
	return l.room
}

// Release decrements the room's inflight count exactly once.
func (l *RoomLease) Release() {
	if l == nil {
		return
	}
	l.once.Do(func() {
		if l.mgr != nil && l.room != nil {
			l.mgr.releaseRoom(l.room)
		}
	})
}

func (m *RoomManager) releaseRoom(r *Room) {
	remaining := r.inflight.Add(-1)
	if remaining < 0 {
		// Defensive: never let a double release corrupt the counter.
		r.inflight.Store(0)
	}
}

// AcquireRoom returns a lease for roomKey, loading the room from draft_docs +
// draft_updates on first access. Concurrent loads of the same key are merged
// with singleflight. Rooms marked unloading are never returned: a new instance
// is loaded from the database instead.
func (m *RoomManager) AcquireRoom(ctx context.Context, roomKey string) (*RoomLease, error) {
	if m == nil || m.st == nil {
		return nil, ErrNilStore
	}
	if roomKey == "" {
		return nil, ErrRoomKeyRequired
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		m.roomsMu.Lock()
		if m.closed {
			m.roomsMu.Unlock()
			return nil, ErrManagerClosed
		}
		if r, ok := m.rooms[roomKey]; ok && !r.unloading.Load() {
			r.inflight.Add(1)
			m.roomsMu.Unlock()
			return &RoomLease{mgr: m, room: r}, nil
		}
		m.roomsMu.Unlock()

		// Load outside roomsMu. Use a detached context so one caller's
		// cancellation does not fail the shared singleflight load for others.
		loadCtx := context.WithoutCancel(ctx)
		ch := m.loadGroup.DoChan(roomKey, func() (any, error) {
			return m.loadAndInstall(loadCtx, roomKey)
		})
		select {
		case res := <-ch:
			if res.Err != nil {
				return nil, res.Err
			}
			// Loop back to re-check the map and increment inflight under
			// roomsMu. If the room was unloaded in between, we reload.
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (m *RoomManager) loadAndInstall(ctx context.Context, roomKey string) (*Room, error) {
	m.roomsMu.Lock()
	if m.closed {
		m.roomsMu.Unlock()
		return nil, ErrManagerClosed
	}
	if r, ok := m.rooms[roomKey]; ok && !r.unloading.Load() {
		m.roomsMu.Unlock()
		return r, nil
	}
	m.roomsMu.Unlock()

	r, err := m.loadRoomFromDB(ctx, roomKey)
	if err != nil {
		return nil, err
	}

	m.roomsMu.Lock()
	defer m.roomsMu.Unlock()
	if m.closed {
		r.mu.Lock()
		r.destroyLocked()
		r.mu.Unlock()
		return nil, ErrManagerClosed
	}
	if existing, ok := m.rooms[roomKey]; ok && !existing.unloading.Load() {
		r.mu.Lock()
		r.destroyLocked()
		r.mu.Unlock()
		return existing, nil
	}
	m.rooms[roomKey] = r
	return r, nil
}

// WithRoom executes fn with the room's mutex held and its inflight lease
// active. Inside fn only the *Locked Room accessors may be used; calling
// Room.Text/FullState or any RoomManager method that uses the same room would
// self-deadlock.
func (m *RoomManager) WithRoom(ctx context.Context, roomKey string, fn func(r *Room) error) error {
	if fn == nil {
		return ErrNilRoomCallback
	}
	lease, err := m.AcquireRoom(ctx, roomKey)
	if err != nil {
		return err
	}
	defer lease.Release()
	r := lease.Room()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.destroyed {
		return ErrManagerClosed
	}
	return fn(r)
}

// Subscribe registers an online subscriber for a room. The returned channel
// receives V1 update bytes for broadcasts; it is closed when the subscriber is
// cancelled or evicted as a slow consumer. The cancel function is idempotent.
func (m *RoomManager) Subscribe(roomKey, clientID string, bufferSize int) (<-chan []byte, func()) {
	ch, cancel, err := m.SubscribeContext(context.Background(), roomKey, clientID, bufferSize)
	if err != nil {
		if m != nil && m.logger != nil {
			m.logger.Warn("collab: subscribe failed", "room_key", roomKey, "client_id", clientID, "error", err)
		}
		closed := make(chan []byte)
		close(closed)
		return closed, func() {}
	}
	return ch, cancel
}

// SubscribeContext is Subscribe with a context and error result.
func (m *RoomManager) SubscribeContext(ctx context.Context, roomKey, clientID string, bufferSize int) (<-chan []byte, func(), error) {
	if m == nil || m.st == nil {
		return nil, nil, ErrNilStore
	}
	if roomKey == "" {
		return nil, nil, ErrRoomKeyRequired
	}
	if clientID == "" {
		return nil, nil, errors.New("collab: client_id is required")
	}
	if bufferSize <= 0 {
		bufferSize = DefaultSubscriberBuffer
	}
	lease, err := m.AcquireRoom(ctx, roomKey)
	if err != nil {
		return nil, nil, err
	}
	defer lease.Release()
	r := lease.Room()
	r.mu.Lock()
	if r.destroyed {
		r.mu.Unlock()
		return nil, nil, ErrManagerClosed
	}
	if old, ok := r.subscribers[clientID]; ok {
		delete(r.subscribers, clientID)
		if !old.closed {
			old.closed = true
			close(old.ch)
		}
		r.subscriberCount.Add(-1)
	}
	entry := &subscriber{ch: make(chan []byte, bufferSize)}
	r.subscribers[clientID] = entry
	r.subscriberCount.Add(1)
	r.touchLocked(m.now())
	r.mu.Unlock()

	var once sync.Once
	cancel := func() {
		once.Do(func() {
			r.mu.Lock()
			defer r.mu.Unlock()
			if cur, ok := r.subscribers[clientID]; ok && cur == entry {
				delete(r.subscribers, clientID)
				if !cur.closed {
					cur.closed = true
					close(cur.ch)
				}
				r.subscriberCount.Add(-1)
			}
		})
	}
	return entry.ch, cancel, nil
}

// CommitInput is the input for CommitSend. PromptID is the business idempotency
// key; UpstreamPromptID defaults to PromptID.
type CommitInput struct {
	RoomKey          string
	PromptID         string
	UpstreamPromptID string
	UserID           string
	SessionID        string
	AgentID          string // default "main"
	DraftID          *string

	PayloadSource string // consume_room (default) | fixed_payload

	ClientYjsUpdate []byte // optional full/diff V1 update from the sending client

	FixedContent []map[string]any // fixed_payload only
	FixedSkills  []SkillItem      // fixed_payload only

	Delivery           string // optional "queue" | "steer"
	IntentTTLMs        int64  // default 30 minutes
	AttachmentResolver AttachmentResolver
}

// CommitResult is the outcome of CommitSend. Kind discriminates a normal
// prompt (outbox row created) from a builtin_action (Action/ActionArg set, no
// outbox row; the caller executes the action API itself).
type CommitResult struct {
	PromptID            string
	UpstreamPromptID    string
	OutboxPromptID      string
	OutboxState         string
	DeliverySeq         int64
	Kind                string
	Action              string
	ActionArg           string
	BodyJSON            []byte
	ConsumedText        string
	ConsumedChars       int
	ConsumedAttachments []string
	ConsumedSkills      []UpstreamSkill
	DeltaUpdate         []byte
	FullDocState        []byte
	Seq                 int64
	Idempotent          bool
}

func normalizeCommitInput(in *CommitInput) error {
	if in.RoomKey == "" {
		return ErrRoomKeyRequired
	}
	if strings.TrimSpace(in.PromptID) == "" {
		return ErrPromptIDRequired
	}
	if strings.TrimSpace(in.UserID) == "" {
		return ErrUserIDRequired
	}
	if strings.TrimSpace(in.SessionID) == "" {
		return ErrSessionIDRequired
	}
	if in.AgentID == "" {
		in.AgentID = DefaultAgentID
	}
	if in.UpstreamPromptID == "" {
		in.UpstreamPromptID = in.PromptID
	}
	if in.PayloadSource == "" {
		in.PayloadSource = PayloadSourceConsumeRoom
	}
	switch in.PayloadSource {
	case PayloadSourceConsumeRoom, PayloadSourceFixedPayload:
	default:
		return fmt.Errorf("%w: %q", ErrInvalidPayloadSource, in.PayloadSource)
	}
	if in.Delivery != "" && in.Delivery != DeliveryQueue && in.Delivery != DeliverySteer {
		return fmt.Errorf("%w: %q", ErrInvalidDelivery, in.Delivery)
	}
	if len(in.ClientYjsUpdate) == 0 {
		in.ClientYjsUpdate = nil
	}
	if in.IntentTTLMs <= 0 {
		in.IntentTTLMs = DefaultIntentTTLMs
	}
	return nil
}

func resultFromOutbox(row *store.OutboxPrompt, idempotent bool) *CommitResult {
	if row == nil {
		return nil
	}
	return &CommitResult{
		PromptID:         row.PromptID,
		UpstreamPromptID: row.UpstreamPromptID,
		OutboxPromptID:   row.PromptID,
		OutboxState:      row.DeliveryState,
		DeliverySeq:      row.DeliverySeq,
		Kind:             PromptKindPrompt,
		BodyJSON:         []byte(row.BodyJSON),
		Idempotent:       idempotent,
	}
}

const insertDraftUpdateSQL = `INSERT INTO draft_updates (room_key, seq, update_data, created_at_ms) VALUES (?, ?, ?, ?)`

// CommitSend performs the atomic draft consume + outbox persistence described
// in docs/PLAN.md §6.3 / §22.15(A).
//
// Sequence inside the room mutex:
//  1. Idempotency check on outbox_prompts.prompt_id (fast path before room
//     lock, re-checked under room.mu; PK uniqueness is the final authority).
//  2. Apply client_yjs_update into the authoritative doc (outside Transact).
//  3. Attempt the commit transaction: for consume_room, delete consumed text /
//     attachments / command state in a pure in-memory doc.Transact, compute the
//     exact delta via EncodeStateAsUpdateV1(doc, svBefore), then in ONE Bun tx
//     append draft_updates(delta) + insert outbox_prompts(body_json) +
//     jobs.AdvanceLaneTx (when a River client is configured).
//  4. On tx failure reload the in-memory doc from draft_docs + draft_updates
//     (compensation) and do NOT broadcast. On success update seq watermarks and
//     broadcast delta non-blockingly to subscribers.
//
// Nothing-to-send / pending attachment: the draft is not consumed and no
// outbox row is created; if a client update was merged, that merge is persisted
// as its own draft_updates row and broadcast before returning the error so no
// typed characters are ever lost.
func (m *RoomManager) CommitSend(ctx context.Context, input CommitInput) (*CommitResult, error) {
	if m == nil || m.st == nil {
		return nil, ErrNilStore
	}
	if err := normalizeCommitInput(&input); err != nil {
		return nil, err
	}
	// Fast idempotency path (no room lock needed): an already accepted
	// prompt_id returns its existing state before touching the draft.
	if row, err := store.GetOutbox(ctx, m.st.Bun(), input.PromptID); err == nil {
		return resultFromOutbox(row, true), nil
	} else if !errors.Is(err, store.ErrOutboxNotFound) {
		return nil, err
	}
	if len(input.ClientYjsUpdate) > MaxClientUpdateBytes {
		return nil, ErrUpdateTooLarge
	}

	lease, err := m.AcquireRoom(ctx, input.RoomKey)
	if err != nil {
		return nil, err
	}
	defer lease.Release()
	room := lease.Room()

	room.mu.Lock()
	res, slow, err := m.commitSendLocked(ctx, room, input)
	room.mu.Unlock()
	m.notifySlow(room.key, slow)
	return res, err
}

// commitSendLocked runs under room.mu.
func (m *RoomManager) commitSendLocked(ctx context.Context, room *Room, in CommitInput) (*CommitResult, []string, error) {
	if room.destroyed {
		return nil, nil, ErrManagerClosed
	}
	// Re-check idempotency under the room mutex so a room-local retry does not
	// mutate the doc before discovering the outbox row exists.
	if row, err := store.GetOutbox(ctx, m.st.Bun(), in.PromptID); err == nil {
		return resultFromOutbox(row, true), nil, nil
	} else if !errors.Is(err, store.ErrOutboxNotFound) {
		return nil, nil, err
	}

	now := m.now()
	svBefore := room.doc.StateVector()
	merged := false
	if len(in.ClientYjsUpdate) > 0 {
		if err := crdt.ApplyUpdateV1(room.doc, in.ClientYjsUpdate, originRemote); err != nil {
			if rerr := m.reloadRoomDocLocked(ctx, room); rerr != nil {
				return nil, nil, errors.Join(fmt.Errorf("%w: %v", ErrInvalidClientUpdate, err), rerr)
			}
			return nil, nil, fmt.Errorf("%w: %v", ErrInvalidClientUpdate, err)
		}
		merged = true
	}

	// persistMergeOnError persists the already-merged client update (so no
	// typed text is lost) and returns the original build error.
	persistMergeOnError := func(buildErr error) (*CommitResult, []string, error) {
		if !merged {
			return nil, nil, buildErr
		}
		delta := crdt.EncodeStateAsUpdateV1(room.doc, svBefore)
		_, slow, perr := m.persistDraftDeltaLocked(ctx, room, delta, now)
		if perr != nil {
			return nil, nil, errors.Join(buildErr, perr)
		}
		return nil, slow, buildErr
	}

	switch in.PayloadSource {
	case PayloadSourceConsumeRoom:
		snap, err := extractSnapshotLocked(room)
		if err != nil {
			return persistMergeOnError(err)
		}
		built, err := BuildUpstreamBody(snap, BodyBuildOptions{
			Delivery: in.Delivery,
			AgentID:  in.AgentID,
			Resolver: in.AttachmentResolver,
		})
		if err != nil {
			return persistMergeOnError(err)
		}

		if built.Kind == PromptKindBuiltinAction {
			consumeBuiltinActionLocked(room, built)
			delta := crdt.EncodeStateAsUpdateV1(room.doc, svBefore)
			seq, slow, perr := m.persistDraftDeltaLocked(ctx, room, delta, now)
			if perr != nil {
				return nil, slow, perr
			}
			res := &CommitResult{
				PromptID:      in.PromptID,
				Kind:          PromptKindBuiltinAction,
				Action:        built.Action,
				ActionArg:     built.ActionArg,
				ConsumedText:  built.ConsumedText,
				ConsumedChars: built.ConsumedChars,
				DeltaUpdate:   delta,
				FullDocState:  room.fullStateLocked(),
				Seq:           seq,
			}
			return res, slow, nil
		}

		changed := consumePromptLocked(room, snap, built)
		docMutated := merged || changed
		delta := crdt.EncodeStateAsUpdateV1(room.doc, svBefore)
		if !docMutated {
			delta = nil
		}
		seq := room.nextSeq
		var row *store.OutboxPrompt
		err = m.st.Bun().RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
			if _, gerr := store.GetOutbox(ctx, tx, in.PromptID); gerr == nil {
				return errAlreadyInOutbox
			} else if !errors.Is(gerr, store.ErrOutboxNotFound) {
				return gerr
			}
			if docMutated {
				if _, ierr := tx.ExecContext(ctx, insertDraftUpdateSQL, room.key, seq, delta, now.UnixMilli()); ierr != nil {
					return ierr
				}
			}
			r, ierr := store.InsertOutboxTx(ctx, tx, store.NewOutboxPrompt{
				PromptID:         in.PromptID,
				UpstreamPromptID: in.UpstreamPromptID,
				SessionID:        in.SessionID,
				AgentID:          in.AgentID,
				UserID:           in.UserID,
				DraftID:          in.DraftID,
				AttachmentsReady: true,
				BodyJSON:         string(built.BodyJSON),
				IntentTTLMs:      in.IntentTTLMs,
				CreatedAtMs:      now.UnixMilli(),
				UpdatedAtMs:      now.UnixMilli(),
			})
			if ierr != nil {
				return ierr
			}
			row = r
			if m.river != nil {
				if aerr := jobs.AdvanceLaneTx(ctx, tx, m.river, in.SessionID, in.AgentID); aerr != nil {
					return aerr
				}
			}
			return nil
		})
		if err != nil {
			if errors.Is(err, errAlreadyInOutbox) {
				if rerr := m.reloadRoomDocLocked(ctx, room); rerr != nil {
					return nil, nil, errors.Join(err, rerr)
				}
				existing, gerr := store.GetOutbox(ctx, m.st.Bun(), in.PromptID)
				if gerr != nil {
					return nil, nil, gerr
				}
				return resultFromOutbox(existing, true), nil, nil
			}
			if rerr := m.reloadRoomDocLocked(ctx, room); rerr != nil {
				return nil, nil, errors.Join(err, rerr)
			}
			return nil, nil, err
		}
		if docMutated {
			room.nextSeq = seq + 1
			room.persistedMaxSeq = seq
		}
		room.touchLocked(now)
		var slow []string
		if docMutated {
			slow = room.broadcastLocked(delta, "")
		}
		res := &CommitResult{
			PromptID:            row.PromptID,
			UpstreamPromptID:    row.UpstreamPromptID,
			OutboxPromptID:      row.PromptID,
			OutboxState:         row.DeliveryState,
			DeliverySeq:         row.DeliverySeq,
			Kind:                PromptKindPrompt,
			BodyJSON:            built.BodyJSON,
			ConsumedText:        built.ConsumedText,
			ConsumedChars:       built.ConsumedChars,
			ConsumedAttachments: built.ConsumedAttachmentIDs,
			ConsumedSkills:      built.ConsumedSkills,
			FullDocState:        room.fullStateLocked(),
		}
		if docMutated {
			res.DeltaUpdate = delta
			res.Seq = seq
		}
		return res, slow, nil

	default: // PayloadSourceFixedPayload
		_, bodyJSON, skillsOut, err := buildFixedBody(in.FixedContent, in.FixedSkills, in.Delivery, in.AgentID)
		if err != nil {
			return persistMergeOnError(err)
		}
		docMutated := merged
		var delta []byte
		if docMutated {
			delta = crdt.EncodeStateAsUpdateV1(room.doc, svBefore)
		}
		seq := room.nextSeq
		var row *store.OutboxPrompt
		err = m.st.Bun().RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
			if _, gerr := store.GetOutbox(ctx, tx, in.PromptID); gerr == nil {
				return errAlreadyInOutbox
			} else if !errors.Is(gerr, store.ErrOutboxNotFound) {
				return gerr
			}
			if docMutated {
				if _, ierr := tx.ExecContext(ctx, insertDraftUpdateSQL, room.key, seq, delta, now.UnixMilli()); ierr != nil {
					return ierr
				}
			}
			r, ierr := store.InsertOutboxTx(ctx, tx, store.NewOutboxPrompt{
				PromptID:         in.PromptID,
				UpstreamPromptID: in.UpstreamPromptID,
				SessionID:        in.SessionID,
				AgentID:          in.AgentID,
				UserID:           in.UserID,
				DraftID:          in.DraftID,
				AttachmentsReady: true,
				BodyJSON:         string(bodyJSON),
				IntentTTLMs:      in.IntentTTLMs,
				CreatedAtMs:      now.UnixMilli(),
				UpdatedAtMs:      now.UnixMilli(),
			})
			if ierr != nil {
				return ierr
			}
			row = r
			if m.river != nil {
				if aerr := jobs.AdvanceLaneTx(ctx, tx, m.river, in.SessionID, in.AgentID); aerr != nil {
					return aerr
				}
			}
			return nil
		})
		if err != nil {
			if errors.Is(err, errAlreadyInOutbox) {
				if rerr := m.reloadRoomDocLocked(ctx, room); rerr != nil {
					return nil, nil, errors.Join(err, rerr)
				}
				existing, gerr := store.GetOutbox(ctx, m.st.Bun(), in.PromptID)
				if gerr != nil {
					return nil, nil, gerr
				}
				return resultFromOutbox(existing, true), nil, nil
			}
			if rerr := m.reloadRoomDocLocked(ctx, room); rerr != nil {
				return nil, nil, errors.Join(err, rerr)
			}
			return nil, nil, err
		}
		if docMutated {
			room.nextSeq = seq + 1
			room.persistedMaxSeq = seq
		}
		room.touchLocked(now)
		var slow []string
		if docMutated {
			slow = room.broadcastLocked(delta, "")
		}
		res := &CommitResult{
			PromptID:         row.PromptID,
			UpstreamPromptID: row.UpstreamPromptID,
			OutboxPromptID:   row.PromptID,
			OutboxState:      row.DeliveryState,
			DeliverySeq:      row.DeliverySeq,
			Kind:             PromptKindPrompt,
			BodyJSON:         bodyJSON,
			ConsumedSkills:   skillsOut,
			FullDocState:     room.fullStateLocked(),
		}
		if docMutated {
			res.DeltaUpdate = delta
			res.Seq = seq
		}
		return res, slow, nil
	}
}

// persistDraftDeltaLocked appends delta as a new draft_updates row. On DB
// failure the in-memory doc is reloaded from the database (compensation). On
// success seq watermarks are updated and delta is broadcast to subscribers.
// Caller MUST hold room.mu.
func (m *RoomManager) persistDraftDeltaLocked(ctx context.Context, room *Room, delta []byte, now time.Time) (int64, []string, error) {
	seq := room.nextSeq
	err := m.st.Bun().RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		_, ierr := tx.ExecContext(ctx, insertDraftUpdateSQL, room.key, seq, delta, now.UnixMilli())
		return ierr
	})
	if err != nil {
		if rerr := m.reloadRoomDocLocked(ctx, room); rerr != nil {
			return 0, nil, errors.Join(err, rerr)
		}
		return 0, nil, err
	}
	room.nextSeq = seq + 1
	room.persistedMaxSeq = seq
	room.touchLocked(now)
	slow := room.broadcastLocked(delta, "")
	return seq, slow, nil
}

// consumePromptLocked applies the pure in-memory CRDT consumption transaction
// for a normal prompt (docs/PLAN.md §6.5(F)): delete the text range, remove
// consumed attachments from attachment_order and the attachments map, and reset
// consumed command state. All reads needed by the transaction are precomputed
// before Transact; the closure only performs pure CRDT writes (ygo Transact
// does not roll back on panic and must not do I/O or lock re-entry).
// Caller MUST hold room.mu.
func consumePromptLocked(room *Room, snap *ConsumeSnapshot, built *BuiltPrompt) bool {
	textLen := room.text.Len()

	consumedSet := make(map[string]bool, len(built.ConsumedAttachmentIDs))
	for _, id := range built.ConsumedAttachmentIDs {
		consumedSet[id] = true
	}
	var orderDel []int
	var attKeys []string
	if built.ConsumeAttachments {
		orderSlice := room.order.ToSlice()
		for i, v := range orderSlice {
			if s, ok := v.(string); ok && consumedSet[s] {
				orderDel = append(orderDel, i)
			}
		}
		for id := range consumedSet {
			if _, ok := getMapString(room.atts, id); ok {
				attKeys = append(attKeys, id)
			}
		}
		sort.Strings(attKeys)
	}
	resetCmd := built.ResetCommandState

	room.doc.Transact(func(txn *crdt.Transaction) {
		if textLen > 0 {
			room.text.Delete(txn, 0, textLen)
		}
		for i := len(orderDel) - 1; i >= 0; i-- {
			room.order.Delete(txn, orderDel[i], 1)
		}
		for _, k := range attKeys {
			room.atts.Delete(txn, k)
		}
		if resetCmd {
			room.cmd.Set(txn, CommandStateKeyMode, CommandModeNormal)
			room.cmd.Set(txn, CommandStateKeySelectedSkills, "[]")
			room.cmd.Delete(txn, CommandStateKeyActiveBuiltinAction)
			room.cmd.Delete(txn, CommandStateKeyCommandDisplayLabel)
		}
	}, originConsume)

	return textLen > 0 || len(orderDel) > 0 || len(attKeys) > 0 || resetCmd
}

// consumeBuiltinActionLocked consumes the draft text and resets command_state
// after a builtin action (docs/PLAN.md §6.5(C)/(F)). Attachments are left
// untouched because a builtin action does not send them. Caller MUST hold room.mu.
func consumeBuiltinActionLocked(room *Room, built *BuiltPrompt) bool {
	textLen := room.text.Len()
	room.doc.Transact(func(txn *crdt.Transaction) {
		if textLen > 0 {
			room.text.Delete(txn, 0, textLen)
		}
		room.cmd.Set(txn, CommandStateKeyMode, CommandModeNormal)
		room.cmd.Set(txn, CommandStateKeySelectedSkills, "[]")
		room.cmd.Delete(txn, CommandStateKeyActiveBuiltinAction)
		room.cmd.Delete(txn, CommandStateKeyCommandDisplayLabel)
	}, originConsume)
	return textLen > 0 || built != nil
}

// ApplySyncUpdate merges a remote CRDT update into the room, persists the
// resulting delta as a draft_updates row and broadcasts it to subscribers other
// than excludeClientID (pass "" to broadcast to everyone). On DB failure or an
// invalid update the in-memory doc is reloaded from the database and nothing is
// broadcast.
func (m *RoomManager) ApplySyncUpdate(ctx context.Context, roomKey string, update []byte, excludeClientID string) error {
	if m == nil || m.st == nil {
		return ErrNilStore
	}
	if roomKey == "" {
		return ErrRoomKeyRequired
	}
	if len(update) == 0 {
		return ErrEmptyUpdate
	}
	if len(update) > MaxClientUpdateBytes {
		return ErrUpdateTooLarge
	}
	lease, err := m.AcquireRoom(ctx, roomKey)
	if err != nil {
		return err
	}
	defer lease.Release()
	room := lease.Room()

	room.mu.Lock()
	if room.destroyed {
		room.mu.Unlock()
		return ErrManagerClosed
	}
	slow, err := m.applySyncUpdateLocked(ctx, room, update, excludeClientID)
	room.mu.Unlock()
	m.notifySlow(room.key, slow)
	return err
}

func (m *RoomManager) applySyncUpdateLocked(ctx context.Context, room *Room, update []byte, excludeClientID string) ([]string, error) {
	now := m.now()
	if err := crdt.ApplyUpdateV1(room.doc, update, originRemote); err != nil {
		if rerr := m.reloadRoomDocLocked(ctx, room); rerr != nil {
			return nil, errors.Join(fmt.Errorf("%w: %v", ErrInvalidClientUpdate, err), rerr)
		}
		return nil, fmt.Errorf("%w: %v", ErrInvalidClientUpdate, err)
	}
	// Persist the input update bytes as-is: they are already an incremental
	// (or full-state, idempotent) V1 update, so replaying them against the
	// preceding log reproduces the exact same state. This avoids re-encoding a
	// growing delete set on every sync exchange.
	seq := room.nextSeq
	err := m.st.Bun().RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		_, ierr := tx.ExecContext(ctx, insertDraftUpdateSQL, room.key, seq, update, now.UnixMilli())
		return ierr
	})
	if err != nil {
		if rerr := m.reloadRoomDocLocked(ctx, room); rerr != nil {
			return nil, errors.Join(err, rerr)
		}
		return nil, err
	}
	room.nextSeq = seq + 1
	room.persistedMaxSeq = seq
	room.touchLocked(now)
	slow := room.broadcastLocked(update, excludeClientID)
	return slow, nil
}

func (m *RoomManager) notifySlow(roomKey string, slow []string) {
	if m.onSlowConsumer == nil || len(slow) == 0 {
		return
	}
	for _, id := range slow {
		m.onSlowConsumer(roomKey, id)
	}
}

// draftLog is the persisted state loaded from draft_docs + draft_updates.
type draftLog struct {
	snapshot []byte
	updates  [][]byte
	maxSeq   int64
}

func (m *RoomManager) loadDraftFromDB(ctx context.Context, roomKey string) (*draftLog, error) {
	var snapshot []byte
	err := m.st.Bun().QueryRowContext(ctx, `SELECT snapshot_blob FROM draft_docs WHERE room_key = ?`, roomKey).Scan(&snapshot)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: read snapshot: %v", ErrSnapshotLoad, err)
	}
	rows, err := m.st.Bun().QueryContext(ctx,
		`SELECT seq, update_data FROM draft_updates WHERE room_key = ? ORDER BY seq ASC`, roomKey)
	if err != nil {
		return nil, fmt.Errorf("%w: read updates: %v", ErrSnapshotLoad, err)
	}
	defer rows.Close()
	log := &draftLog{snapshot: snapshot}
	for rows.Next() {
		var seq int64
		var data []byte
		if err := rows.Scan(&seq, &data); err != nil {
			return nil, fmt.Errorf("%w: scan update: %v", ErrSnapshotLoad, err)
		}
		log.updates = append(log.updates, data)
		if seq > log.maxSeq {
			log.maxSeq = seq
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%w: iterate updates: %v", ErrSnapshotLoad, err)
	}
	return log, nil
}

// loadRoomFromDB builds a Room from draft_docs.snapshot_blob plus every
// uncompacted draft_updates row ordered by seq.
func (m *RoomManager) loadRoomFromDB(ctx context.Context, roomKey string) (*Room, error) {
	log, err := m.loadDraftFromDB(ctx, roomKey)
	if err != nil {
		return nil, err
	}
	maxSeq := log.maxSeq
	compacted := maxSeq - int64(len(log.updates))
	if compacted < 0 {
		compacted = 0
	}
	r, err := newRoomWithSeq(roomKey, log.snapshot, log.updates, maxSeq+1, maxSeq, compacted)
	if err != nil {
		return nil, err
	}
	now := m.now()
	r.touchNow(now)
	r.lastCompactedAt = now
	return r, nil
}

// reloadRoomDocLocked rebuilds the in-memory doc from the database, replacing
// the possibly-mutated doc and all five cached handles, then destroys the old
// doc. Used as compensation when a failed DB transaction followed an in-memory
// CRDT mutation. Caller MUST hold room.mu.
func (m *RoomManager) reloadRoomDocLocked(ctx context.Context, room *Room) error {
	log, err := m.loadDraftFromDB(ctx, room.key)
	if err != nil {
		return err
	}
	h, err := newDocFrom(log.snapshot, log.updates)
	if err != nil {
		return err
	}
	old := room.doc
	room.doc = h.doc
	room.text = h.text
	room.order = h.order
	room.atts = h.atts
	room.cmd = h.cmd
	room.meta = h.meta
	maxSeq := log.maxSeq
	room.nextSeq = maxSeq + 1
	room.persistedMaxSeq = maxSeq
	compacted := maxSeq - int64(len(log.updates))
	if compacted < 0 {
		compacted = 0
	}
	room.compactedThroughSeq = compacted
	if old != nil {
		old.Destroy()
	}
	return nil
}
