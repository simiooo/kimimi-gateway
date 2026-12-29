package collab

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/reearth/ygo/crdt"
)

// Package-level sentinel errors returned by RoomManager and CommitSend.
var (
	// ErrNothingToSend maps to HTTP 400 / code 40001 "nothing to send".
	ErrNothingToSend = errors.New("collab: nothing to send")
	// ErrAttachmentPending means at least one attachment to send has no
	// upstream file_id yet. The draft is not consumed; the client should retry
	// once the attachment transfer completes. This strict rule guarantees the
	// frozen outbox body_json never needs to change after enqueue.
	ErrAttachmentPending     = errors.New("collab: attachment pending upstream file_id")
	ErrRoomKeyRequired       = errors.New("collab: room_key is required")
	ErrPromptIDRequired      = errors.New("collab: prompt_id is required")
	ErrUserIDRequired        = errors.New("collab: user_id is required")
	ErrSessionIDRequired     = errors.New("collab: session_id is required")
	ErrInvalidPayloadSource  = errors.New("collab: invalid payload_source")
	ErrInvalidDelivery       = errors.New("collab: invalid delivery")
	ErrUpdateTooLarge        = errors.New("collab: client yjs update exceeds 2MiB")
	ErrInvalidClientUpdate   = errors.New("collab: invalid client yjs update")
	ErrInvalidCommandState   = errors.New("collab: invalid command_state JSON")
	ErrInvalidAttachmentMeta = errors.New("collab: invalid attachment metadata JSON")
	ErrInvalidBuiltinAction  = errors.New("collab: active_builtin_action has no action")
	ErrManagerClosed         = errors.New("collab: room manager is closed")
	ErrMixedBodyBuild        = errors.New("collab: failed to assemble upstream body")
	errAlreadyInOutbox       = errors.New("collab: prompt already exists in outbox")
	ErrNilStore              = errors.New("collab: store is nil")
	ErrNilRoomCallback       = errors.New("collab: nil WithRoom callback")
	ErrEmptyUpdate           = errors.New("collab: empty yjs update")
	ErrInvalidRoomSnapshot   = errors.New("collab: invalid room snapshot/updates")
	ErrSnapshotLoad          = errors.New("collab: failed to load draft room from database")
)

// subscriber is one online room member. All fields are guarded by Room.mu.
type subscriber struct {
	ch     chan []byte
	closed bool
}

// Room is one in-memory CRDT draft room. It is always owned by a
// RoomManager; callers reach it through AcquireRoom/WithRoom leases so the
// manager can reclaim idle rooms without handing out destroyed pointers.
//
// Locking rules (non-reentrant sync.Mutex, read carefully before editing):
//   - room.mu guards every ygo document read/write (doc and the five cached
//     shared-type handles), nextSeq/persistedMaxSeq/compactedThroughSeq,
//     lastCompactedAt, subscribers and destroyed.
//   - RoomManager.roomsMu guards the rooms map, the closed flag, and loading
//     state. Lock order is ALWAYS roomsMu -> room.mu (if both are needed).
//     Code holding room.mu must never acquire roomsMu.
//   - inflight, unloading, subscriberCount and lastTouchedUnixNano are atomics
//     so the sweeper can inspect them under roomsMu without lock inversion.
//     inflight/unloading are still mutated under roomsMu to serialize against
//     AcquireRoom; subscriberCount is mutated under room.mu.
//   - Public Room accessors (Text, FullState) lock room.mu themselves. Inside
//     a WithRoom callback room.mu is already held, so only the *Locked
//     accessors may be called (calling a locking accessor would self-deadlock).
type Room struct {
	key string

	mu    sync.Mutex
	doc   *crdt.Doc
	text  *crdt.YText
	order *crdt.YArray
	atts  *crdt.YMap
	cmd   *crdt.YMap
	meta  *crdt.YMap

	// nextSeq is the seq to assign to the next draft_updates row; initialized
	// to max(draft_updates.seq)+1 when loaded.
	nextSeq int64
	// persistedMaxSeq is the highest seq confirmed committed to draft_updates
	// for the in-memory doc. Under the single-writer room.mu it equals
	// nextSeq-1 after every successful write.
	persistedMaxSeq int64
	// compactedThroughSeq is the highest seq already covered by the snapshot in
	// draft_docs. Uncompacted rows are (compactedThroughSeq, persistedMaxSeq].
	compactedThroughSeq int64
	lastCompactedAt     time.Time

	subscribers map[string]*subscriber

	destroyed bool

	// Lifecycle stats (atomics, see locking rules above).
	inflight            atomic.Int64
	unloading           atomic.Bool
	subscriberCount     atomic.Int32
	lastTouchedUnixNano atomic.Int64
}

// docHandles bundles a fresh doc with its pre-created shared-type handles.
type docHandles struct {
	doc   *crdt.Doc
	text  *crdt.YText
	order *crdt.YArray
	atts  *crdt.YMap
	cmd   *crdt.YMap
	meta  *crdt.YMap
}

// newDocFrom creates a Y.Doc with all five shared types pre-created BEFORE any
// ApplyUpdateV1 (docs/PLAN.md §16.1 and §22.17(B) rule 2), then replays the
// snapshot and updates in order.
//
// No long-lived OnUpdate observer is registered: every business mutation
// computes its persisted update by diffing against a StateVector captured
// before the mutation (crdt.EncodeStateAsUpdateV1(doc, svBefore)), which
// includes the delete set and avoids observer lifetime/leak concerns.
func newDocFrom(snapshot []byte, updates [][]byte) (*docHandles, error) {
	doc := crdt.New()
	h := &docHandles{
		doc:   doc,
		text:  doc.GetText(SharedKeyText),
		order: doc.GetArray(SharedKeyAttachmentOrder),
		atts:  doc.GetMap(SharedKeyAttachments),
		cmd:   doc.GetMap(SharedKeyCommandState),
		meta:  doc.GetMap(SharedKeyMeta),
	}
	if len(snapshot) > 0 {
		if err := crdt.ApplyUpdateV1(doc, snapshot, originLoadSnapshot); err != nil {
			doc.Destroy()
			return nil, errors.Join(ErrSnapshotLoad, errors.New("apply snapshot: "+err.Error()))
		}
	}
	for i, u := range updates {
		if len(u) == 0 {
			continue
		}
		if err := crdt.ApplyUpdateV1(doc, u, originLoadUpdate); err != nil {
			doc.Destroy()
			return nil, errors.Join(ErrSnapshotLoad, fmt.Errorf("apply update #%d: %w", i, err))
		}
	}
	// Keep meta.schema_version = "1" as a plain Y.Map string value, matching
	// Flutter's YMap<String, String> (all map values are strings).
	// A freshly seeded in-memory doc gets this item from the initial state;
	// when loading from an updates-only log without a snapshot the value is
	// reasserted with the same canonical "1" (Yjs merges equal-valued map
	// writes by client id, so the observable value never diverges). Once the
	// first compact snapshot is written it is carried by the snapshot.
	if !h.meta.Has("schema_version") {
		doc.Transact(func(txn *crdt.Transaction) {
			h.meta.Set(txn, "schema_version", SchemaVersion)
		}, originInit)
	}
	return h, nil
}

// NewRoom constructs a standalone room from an optional snapshot and ordered
// update log. nextSeq starts at 1 (persistedMaxSeq 0); RoomManager overrides
// these from draft_updates.seq when loading from the database.
func NewRoom(roomKey string, snapshot []byte, updates [][]byte) (*Room, error) {
	if roomKey == "" {
		return nil, ErrRoomKeyRequired
	}
	r, err := newRoomWithSeq(roomKey, snapshot, updates, 1, 0, 0)
	if err != nil {
		return nil, err
	}
	r.touchNow(time.Now())
	return r, nil
}

func newRoomWithSeq(roomKey string, snapshot []byte, updates [][]byte, nextSeq, persistedMaxSeq, compactedThroughSeq int64) (*Room, error) {
	h, err := newDocFrom(snapshot, updates)
	if err != nil {
		return nil, err
	}
	r := &Room{
		key:                 roomKey,
		doc:                 h.doc,
		text:                h.text,
		order:               h.order,
		atts:                h.atts,
		cmd:                 h.cmd,
		meta:                h.meta,
		nextSeq:             nextSeq,
		persistedMaxSeq:     persistedMaxSeq,
		compactedThroughSeq: compactedThroughSeq,
		subscribers:         make(map[string]*subscriber),
	}
	return r, nil
}

// Key returns the room key (immutable).
func (r *Room) Key() string { return r.key }

// Text returns the current wire text. It locks room.mu; do not call inside a
// WithRoom callback (use TextLocked there).
func (r *Room) Text() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.destroyed {
		return ""
	}
	return r.text.ToString()
}

// FullState returns the full V1 state update of the room doc. It locks
// room.mu; do not call inside a WithRoom callback (use FullStateLocked).
func (r *Room) FullState() []byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.destroyed {
		return nil
	}
	return r.fullStateLocked()
}

func (r *Room) fullStateLocked() []byte {
	return crdt.EncodeStateAsUpdateV1(r.doc, crdt.StateVector{})
}

// TextLocked returns the wire text. Caller MUST hold room.mu (WithRoom).
func (r *Room) TextLocked() string { return r.text.ToString() }

// TextLenLocked returns the UTF-16 code unit length of the text. Caller MUST
// hold room.mu (WithRoom).
func (r *Room) TextLenLocked() int { return r.text.Len() }

// AttachmentOrderLocked returns the attachment_order entries as strings.
// Caller MUST hold room.mu (WithRoom).
func (r *Room) AttachmentOrderLocked() []string {
	raw := r.order.ToSlice()
	out := make([]string, 0, len(raw))
	for _, v := range raw {
		if s, ok := v.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

// AttachmentMetaLocked returns the raw JSON string stored for attID.
// Caller MUST hold room.mu (WithRoom).
func (r *Room) AttachmentMetaLocked(attID string) (string, bool) {
	return getMapString(r.atts, attID)
}

// CommandStateLocked returns the raw JSON string stored for key in
// command_state. Caller MUST hold room.mu (WithRoom).
func (r *Room) CommandStateLocked(key string) (string, bool) {
	return getMapString(r.cmd, key)
}

// MetaLocked returns the raw JSON string stored for key in meta. Caller MUST
// hold room.mu (WithRoom).
func (r *Room) MetaLocked(key string) (string, bool) {
	return getMapString(r.meta, key)
}

// FullStateLocked returns the full V1 state update. Caller MUST hold room.mu.
func (r *Room) FullStateLocked() []byte { return r.fullStateLocked() }

// touchLocked records the last access time (caller holds room.mu).
func (r *Room) touchLocked(now time.Time) {
	r.lastTouchedUnixNano.Store(now.UnixNano())
}

// touchNow records the current time without requiring room.mu. Used during
// construction and lifecycle transitions.
func (r *Room) touchNow(now time.Time) {
	r.lastTouchedUnixNano.Store(now.UnixNano())
}

// lastTouched returns the last access time (lock-free, for the sweeper).
func (r *Room) lastTouched() time.Time {
	ns := r.lastTouchedUnixNano.Load()
	if ns == 0 {
		return time.Time{}
	}
	return time.Unix(0, ns)
}

// broadcastLocked enqueues update to every subscriber except excludeClientID.
// It never blocks: a subscriber whose buffer is full is removed and its
// channel closed so the upper layer observes EOF and reconnects with a fresh
// snapshot. Returns the ids of slow subscribers that were removed.
// Caller MUST hold room.mu. The update slice is shared read-only across
// channels; subscribers must not mutate it.
func (r *Room) broadcastLocked(update []byte, excludeClientID string) []string {
	if len(r.subscribers) == 0 {
		return nil
	}
	var slow []string
	for id, sub := range r.subscribers {
		if excludeClientID != "" && id == excludeClientID {
			continue
		}
		if sub.closed {
			continue
		}
		select {
		case sub.ch <- update:
		default:
			delete(r.subscribers, id)
			sub.closed = true
			close(sub.ch)
			r.subscriberCount.Add(-1)
			slow = append(slow, id)
		}
	}
	return slow
}

// destroyLocked releases the ygo doc and closes all subscriber channels. The
// Room pointer is dead afterwards. Caller MUST hold room.mu.
func (r *Room) destroyLocked() {
	if r.destroyed {
		return
	}
	for id, sub := range r.subscribers {
		delete(r.subscribers, id)
		if !sub.closed {
			sub.closed = true
			close(sub.ch)
		}
	}
	r.subscriberCount.Store(0)
	if r.doc != nil {
		r.doc.Destroy()
	}
	r.doc = nil
	r.text = nil
	r.order = nil
	r.atts = nil
	r.cmd = nil
	r.meta = nil
	r.destroyed = true
}
