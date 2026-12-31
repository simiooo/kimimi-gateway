package sync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/oklog/ulid/v2"
	"github.com/uptrace/bun"

	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

const (
	defaultMaxChannelEvents = 10000
	defaultMaxListChanges   = 5000
	defaultQueueSize        = 4096
	defaultMaxSubBuffer     = 2000
	defaultSnapshotPage     = 50
)

// ErrEngineClosed is returned once Close has been called.
var ErrEngineClosed = errors.New("sync: engine is closed")

// UpstreamBridge is the narrow upstream subscription boundary satisfied by
// *upstream.Pool.
type UpstreamBridge interface {
	SubscribeDownstream(sessionID string, agentIDs []string, clientID string) error
	UnsubscribeDownstream(sessionID string, agentIDs []string, clientID string) error
}

// ACLResolver resolves read authorization for sync handshakes and list
// filtering. *tenancy.Resolver satisfies it.
type ACLResolver interface {
	Resolve(ctx context.Context, p tenancy.Principal, ref tenancy.ResourceRef) (tenancy.Decision, error)
}

// ListSnapshotProvider supplies the full visible session projection for a
// principal (used by GET /api/v1/sync/list?since_rev=0). When nil the engine
// falls back to its in-memory session summaries filtered through ACLResolver.
type ListSnapshotProvider func(ctx context.Context, p tenancy.Principal) ([]map[string]any, error)

// Config configures an Engine. Store, ACLResolver are required.
type Config struct {
	Store                *store.Store
	ACLResolver          ACLResolver
	Upstream             UpstreamBridge
	SnapshotLoader       SnapshotLoader
	UpstreamDoer         UpstreamDoer
	SnapshotPageSize     int
	ListSnapshotProvider ListSnapshotProvider
	Deliver              func(clientID string, frame Frame) bool
	Logger               *slog.Logger
	Clock                func() time.Time
	MaxChannelEvents     int
	MaxListChanges       int
	JournalMaxAge        time.Duration
	QueueSize            int
	MaxSubBuffer         int
}

// Engine owns channel journals, subscription handshakes, digest reconciliation,
// list_rev projection and session_summary aggregation.
type Engine struct {
	cfg     Config
	store   *store.Store
	db      *bun.DB
	journal *journalStore
	logger  *slog.Logger
	clock   func() time.Time

	startMu sync.Mutex
	started bool
	closed  atomic.Bool
	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup

	queue         chan queuedFrame
	droppedFrames atomic.Int64

	resyncMu     sync.Mutex
	resyncNeeded map[string]bool

	channelsMu    sync.RWMutex
	channels      map[string]*channelState
	channelInitMu sync.Mutex

	clientMu       sync.Mutex
	clientChannels map[string]map[string]bool

	summariesMu sync.RWMutex
	summaries   map[string]*sessionSummaryState

	listSubsMu sync.Mutex
	listSubs   map[int]*listSub
	listSubSeq int
}

type queuedFrame struct {
	sessionID string
	agentID   string
	raw       []byte
}

type subState int

const (
	subSyncing subState = iota
	subReady
	subDead
)

type bufferedEvent struct {
	seq   int64
	frame Frame
}

type subscriptionEntry struct {
	clientID  string
	sessionID string
	agentID   string
	principal tenancy.Principal

	mu       sync.Mutex
	state    subState
	buffer   []bufferedEvent
	overflow bool
	sendMu   sync.Mutex
}

type channelState struct {
	sessionID string
	agentID   string

	// writeMu serializes journal appends and epoch rotations for this channel
	// so sequence/epoch allocation stay ordered without holding db I/O under mu.
	writeMu sync.Mutex

	mu             sync.Mutex
	epoch          string
	currentSeq     int64
	lastTurnID     string
	minRetainedSeq int64
	updatedAtMs    int64
	subs           map[string]*subscriptionEntry
}

type ListChange struct {
	Entity      string         `json:"entity"`
	Op          string         `json:"op"`
	Rev         int64          `json:"rev"`
	ID          string         `json:"id"`
	WorkspaceID string         `json:"workspace_id,omitempty"`
	Data        map[string]any `json:"data,omitempty"`
	Tombstone   bool           `json:"tombstone"`
}

type SyncListResult struct {
	Changes       []ListChange `json:"changes"`
	NextRev       int64        `json:"next_rev"`
	ResetRequired bool         `json:"reset_required"`
}

type Stats struct {
	DroppedFrames int64
	QueueDepth    int
	QueueCapacity int
	ResyncNeeded  int
}

// NewEngine validates cfg and constructs an Engine. Call Start before serving.
func NewEngine(cfg Config) (*Engine, error) {
	if cfg.Store == nil || cfg.Store.Bun() == nil {
		return nil, errors.New("sync: Config.Store is required")
	}
	if cfg.ACLResolver == nil {
		return nil, errors.New("sync: Config.ACLResolver is required")
	}
	if cfg.MaxChannelEvents <= 0 {
		cfg.MaxChannelEvents = defaultMaxChannelEvents
	}
	if cfg.MaxListChanges <= 0 {
		cfg.MaxListChanges = defaultMaxListChanges
	}
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = defaultQueueSize
	}
	if cfg.MaxSubBuffer <= 0 {
		cfg.MaxSubBuffer = defaultMaxSubBuffer
	}
	if cfg.SnapshotPageSize <= 0 {
		cfg.SnapshotPageSize = defaultSnapshotPage
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}
	if cfg.SnapshotLoader == nil {
		if cfg.UpstreamDoer != nil {
			cfg.SnapshotLoader = NewHTTPSnapshotLoader(cfg.UpstreamDoer, cfg.SnapshotPageSize)
		} else {
			cfg.SnapshotLoader = emptySnapshotLoader
		}
	}
	e := &Engine{
		cfg:            cfg,
		store:          cfg.Store,
		db:             cfg.Store.Bun(),
		journal:        newJournalStore(cfg.Store.Bun(), cfg.MaxChannelEvents, cfg.MaxListChanges, cfg.JournalMaxAge),
		logger:         cfg.Logger,
		clock:          cfg.Clock,
		queue:          make(chan queuedFrame, cfg.QueueSize),
		resyncNeeded:   make(map[string]bool),
		channels:       make(map[string]*channelState),
		clientChannels: make(map[string]map[string]bool),
		summaries:      make(map[string]*sessionSummaryState),
		listSubs:       make(map[int]*listSub),
	}
	return e, nil
}

func (e *Engine) nowMs() int64 { return e.clock().UnixMilli() }

// Start launches the single ingest worker. Idempotent.
func (e *Engine) Start(ctx context.Context) error {
	e.startMu.Lock()
	defer e.startMu.Unlock()
	if e.closed.Load() {
		return ErrEngineClosed
	}
	if e.started {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	e.ctx, e.cancel = context.WithCancel(ctx)
	e.started = true
	e.wg.Add(1)
	go e.workerLoop()
	return nil
}

// Close stops the ingest worker, closes list broadcast subscribers and clears
// in-memory subscriptions. Idempotent.
func (e *Engine) Close() error {
	e.startMu.Lock()
	if e.closed.Swap(true) {
		e.startMu.Unlock()
		return nil
	}
	cancel := e.cancel
	started := e.started
	e.startMu.Unlock()

	if cancel != nil {
		cancel()
	}
	if started {
		e.wg.Wait()
	}
	e.listSubsMu.Lock()
	for id, sub := range e.listSubs {
		delete(e.listSubs, id)
		sub.close()
	}
	e.listSubsMu.Unlock()
	return nil
}

func (e *Engine) workerLoop() {
	defer e.wg.Done()
	for {
		select {
		case <-e.ctx.Done():
			return
		case msg := <-e.queue:
			if e.ctx.Err() != nil {
				return
			}
			e.processQueuedFrame(msg)
		}
	}
}

// Stats reports queue and resync counters for admin/metrics wiring.
func (e *Engine) Stats() Stats {
	e.resyncMu.Lock()
	resyncCount := len(e.resyncNeeded)
	e.resyncMu.Unlock()
	return Stats{
		DroppedFrames: e.droppedFrames.Load(),
		QueueDepth:    len(e.queue),
		QueueCapacity: cap(e.queue),
		ResyncNeeded:  resyncCount,
	}
}

func (e *Engine) markResyncNeeded(sessionID string) {
	if sessionID == "" {
		sessionID = "_global"
	}
	e.resyncMu.Lock()
	e.resyncNeeded[sessionID] = true
	e.resyncMu.Unlock()
}

// ResyncNeeded reports and clears the overflow resync flag for sessionID.
func (e *Engine) TakeResyncNeeded(sessionID string) bool {
	if sessionID == "" {
		sessionID = "_global"
	}
	e.resyncMu.Lock()
	defer e.resyncMu.Unlock()
	v := e.resyncNeeded[sessionID]
	delete(e.resyncNeeded, sessionID)
	return v
}

func channelKey(sessionID, agentID string) string {
	return sessionID + "\x00" + agentID
}

func splitChannelKey(key string) (string, string) {
	parts := strings.SplitN(key, "\x00", 2)
	if len(parts) != 2 {
		return key, "main"
	}
	return parts[0], parts[1]
}

func newEpochID() string {
	return ulid.Make().String()
}

func minValidCursorSeq(minRetainedSeq int64) int64 {
	if minRetainedSeq <= 1 {
		return 0
	}
	return minRetainedSeq - 1
}

func (e *Engine) getChannel(sessionID, agentID string) *channelState {
	e.channelsMu.RLock()
	ch := e.channels[channelKey(sessionID, agentID)]
	e.channelsMu.RUnlock()
	return ch
}

func (e *Engine) getOrCreateChannel(ctx context.Context, sessionID, agentID string) (*channelState, error) {
	if ch := e.getChannel(sessionID, agentID); ch != nil {
		return ch, nil
	}
	e.channelInitMu.Lock()
	defer e.channelInitMu.Unlock()
	if ch := e.getChannel(sessionID, agentID); ch != nil {
		return ch, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	jc, err := e.journal.GetChannel(ctx, sessionID, agentID)
	if err != nil {
		return nil, err
	}
	nowMs := e.nowMs()
	if !jc.Found {
		epoch := newEpochID()
		if err := e.journal.CreateChannel(ctx, sessionID, agentID, epoch, nowMs); err != nil {
			return nil, err
		}
		jc, err = e.journal.GetChannel(ctx, sessionID, agentID)
		if err != nil {
			return nil, err
		}
		if !jc.Found {
			return nil, fmt.Errorf("sync: channel %s/%s create failed", sessionID, agentID)
		}
	}
	if jc.UpdatedAtMs == 0 {
		jc.UpdatedAtMs = nowMs
	}
	ch := &channelState{
		sessionID:      sessionID,
		agentID:        agentID,
		epoch:          jc.Epoch,
		currentSeq:     jc.CurrentSeq,
		lastTurnID:     jc.LastTurnID,
		minRetainedSeq: jc.MinRetainedSeq,
		updatedAtMs:    jc.UpdatedAtMs,
		subs:           make(map[string]*subscriptionEntry),
	}
	e.channelsMu.Lock()
	e.channels[channelKey(sessionID, agentID)] = ch
	e.channelsMu.Unlock()
	return ch, nil
}

// shouldJournalFrame filters global/control frames out of the conversation
// journal. Everything else (turn/item/agent/interaction/queue/task/task.list/
// context/goal/todo/...) is journaled on its (session_id, agent_id) channel.
func shouldJournalFrame(frameType string) bool {
	switch frameType {
	case "", "session", "workspace", "config", "invalidated",
		"event.host.changed", "event.capability.changed",
		"event.session.access_changed", "ui_preferences", "events":
		return false
	}
	return true
}

// IngestUpstreamFrame is safe to call from the upstream WS read loop: it
// copies rawFrame and enqueues it for the single serial ingest worker. It
// never performs blocking I/O. On queue overflow it records metrics and flags
// the session for resync rather than silently dropping a sequence number.
func (e *Engine) IngestUpstreamFrame(sessionID, agentID string, rawFrame []byte) error {
	if e.closed.Load() {
		return ErrEngineClosed
	}
	if len(rawFrame) == 0 {
		return nil
	}
	cp := make([]byte, len(rawFrame))
	copy(cp, rawFrame)
	msg := queuedFrame{sessionID: sessionID, agentID: agentID, raw: cp}
	select {
	case e.queue <- msg:
		return nil
	default:
		e.droppedFrames.Add(1)
		e.markResyncNeeded(sessionID)
		e.logger.Warn("sync: ingest queue full; marking session for resync",
			"session_id", sessionID, "dropped_total", e.droppedFrames.Load())
		return nil
	}
}

func (e *Engine) processQueuedFrame(msg queuedFrame) {
	var frame map[string]any
	if err := json.Unmarshal(msg.raw, &frame); err != nil || frame == nil {
		e.logger.Warn("sync: dropped malformed upstream frame", "error", err)
		return
	}
	typ := stringVal(frame["type"])
	sid := msg.sessionID
	if sid == "" {
		sid = stringVal(frame["session_id"])
	}
	aid := msg.agentID
	if aid == "" {
		aid = stringVal(frame["agent_id"])
	}
	if sid == "" {
		if nested := mapVal(frame["session"]); nested != nil {
			sid = stringVal(nested["id"])
			if aid == "" {
				aid = stringVal(nested["agent_id"])
			}
		}
	}
	if aid == "" {
		aid = "main"
	}
	if sid == "" {
		return
	}
	nowMs := e.nowMs()

	if shouldJournalFrame(typ) {
		payloadJSON, err := json.Marshal(frame)
		if err != nil {
			e.logger.Warn("sync: marshal journal payload failed", "error", err)
		} else if err := e.appendAndBroadcast(e.ctx, sid, aid, typ, frame, payloadJSON, nowMs); err != nil {
			e.logger.Warn("sync: append journal event failed", "session_id", sid, "agent_id", aid, "error", err)
		}
	}

	if err := e.applyFrameSummary(e.ctx, sid, aid, typ, frame, nowMs); err != nil {
		e.logger.Warn("sync: apply session summary failed", "session_id", sid, "error", err)
	}
}

func nextLastTurnID(frameType string, frame map[string]any, current string) string {
	switch frameType {
	case "turn.started", "turn.ended", "turn.failed", "turn.cancelled", "turns.failed":
		if id := stringVal(frame["turn_id"]); id != "" {
			return id
		}
		if turn := mapVal(frame["turn"]); turn != nil {
			if id := stringVal(turn["turn_id"]); id != "" {
				return id
			}
		}
	}
	return current
}

func (e *Engine) appendAndBroadcast(
	ctx context.Context,
	sessionID, agentID, eventType string,
	frame map[string]any,
	payloadJSON []byte,
	nowMs int64,
) error {
	ch, err := e.getOrCreateChannel(ctx, sessionID, agentID)
	if err != nil {
		return err
	}
	floor := int64(0)
	if e.cfg.MaxSubBuffer > 0 {
		floor = int64(e.cfg.MaxSubBuffer)
	}

	ch.writeMu.Lock()
	defer ch.writeMu.Unlock()

	ch.mu.Lock()
	epoch := ch.epoch
	currentTurn := ch.lastTurnID
	ch.mu.Unlock()

	lastTurn := nextLastTurnID(eventType, frame, currentTurn)
	seq, minRetained, err := e.journal.AppendEvent(ctx, sessionID, agentID, epoch, eventType, lastTurn, payloadJSON, nowMs)
	if err != nil {
		return err
	}
	cursor := encodeCursor(epoch, seq)
	evFrame := newFrame("ev", map[string]any{
		"session_id":  sessionID,
		"agent_id":    agentID,
		"channel_seq": seq,
		"last_cursor": cursor,
		"payload":     frame,
	})

	var deliveries []*subscriptionEntry
	ch.mu.Lock()
	ch.currentSeq = seq
	if lastTurn != "" {
		ch.lastTurnID = lastTurn
	}
	if minRetained > 0 {
		ch.minRetainedSeq = minRetained
	}
	ch.updatedAtMs = nowMs

	for _, entry := range ch.subs {
		entry.mu.Lock()
		switch entry.state {
		case subSyncing:
			if !entry.overflow {
				if int64(len(entry.buffer)) >= floor && floor > 0 {
					entry.overflow = true
				} else {
					entry.buffer = append(entry.buffer, bufferedEvent{seq: seq, frame: evFrame})
				}
			}
		case subReady:
			deliveries = append(deliveries, entry)
		}
		entry.mu.Unlock()
	}
	ch.mu.Unlock()

	for _, entry := range deliveries {
		e.deliverToEntry(entry, evFrame)
	}
	return nil
}

func (e *Engine) deliverToEntry(entry *subscriptionEntry, frame Frame) {
	entry.sendMu.Lock()
	entry.mu.Lock()
	if entry.state != subReady {
		entry.mu.Unlock()
		entry.sendMu.Unlock()
		return
	}
	entry.mu.Unlock()
	deliver := e.cfg.Deliver
	ok := true
	if deliver != nil {
		ok = deliver(entry.clientID, frame)
	}
	if !ok {
		entry.mu.Lock()
		if entry.state == subReady {
			entry.state = subDead
		}
		entry.mu.Unlock()
	}
	entry.sendMu.Unlock()
	if !ok {
		e.cleanupDeadEntry(entry)
	}
}

func (e *Engine) cleanupDeadEntry(entry *subscriptionEntry) {
	if entry == nil {
		return
	}
	ch := e.getChannel(entry.sessionID, entry.agentID)
	removed := false
	if ch != nil {
		ch.mu.Lock()
		if cur, ok := ch.subs[entry.clientID]; ok && cur == entry {
			delete(ch.subs, entry.clientID)
			removed = true
		}
		ch.mu.Unlock()
	}
	if removed {
		e.removeClientChannel(entry.clientID, entry.sessionID, entry.agentID)
	}
}

func (e *Engine) ensureClientChannel(clientID, sessionID, agentID string) error {
	key := channelKey(sessionID, agentID)
	e.clientMu.Lock()
	m := e.clientChannels[clientID]
	if m == nil {
		m = make(map[string]bool)
		e.clientChannels[clientID] = m
	}
	exists := m[key]
	if !exists {
		m[key] = true
	}
	e.clientMu.Unlock()
	if exists || e.cfg.Upstream == nil {
		return nil
	}
	if err := e.cfg.Upstream.SubscribeDownstream(sessionID, []string{agentID}, clientID); err != nil {
		e.clientMu.Lock()
		if m := e.clientChannels[clientID]; m != nil {
			delete(m, key)
			if len(m) == 0 {
				delete(e.clientChannels, clientID)
			}
		}
		e.clientMu.Unlock()
		return err
	}
	return nil
}

func (e *Engine) removeClientChannel(clientID, sessionID, agentID string) {
	key := channelKey(sessionID, agentID)
	e.clientMu.Lock()
	changed := false
	if m := e.clientChannels[clientID]; m != nil {
		if m[key] {
			delete(m, key)
			changed = true
		}
		if len(m) == 0 {
			delete(e.clientChannels, clientID)
		}
	}
	e.clientMu.Unlock()
	if changed && e.cfg.Upstream != nil {
		if err := e.cfg.Upstream.UnsubscribeDownstream(sessionID, []string{agentID}, clientID); err != nil {
			e.logger.Warn("sync: upstream unsubscribe failed",
				"client_id", clientID, "session_id", sessionID, "agent_id", agentID, "error", err)
		}
	}
}

// HandleSubSync processes a C->S sub.sync request. It returns the ordered
// handshake frames the caller must write to the connection (sync.ready followed
// by sync.snapshot or sync.catchup and any buffered realtime ev frames). After
// this returns, subsequent realtime frames are pushed through Config.Deliver.
func (e *Engine) HandleSubSync(
	ctx context.Context,
	principal tenancy.Principal,
	clientID string,
	payload map[string]any,
) ([]Frame, error) {
	if e.closed.Load() {
		return nil, ErrEngineClosed
	}
	if strings.TrimSpace(clientID) == "" {
		return nil, errInvalidPayload("clientID is required")
	}
	sessionID := strings.TrimSpace(stringVal(payload["session_id"]))
	if sessionID == "" {
		return nil, errInvalidPayload("session_id is required")
	}
	decision, err := e.cfg.ACLResolver.Resolve(ctx, principal, tenancy.ResourceRef{SessionID: sessionID})
	if err != nil || !decision.CanRead {
		return nil, errTenantForbidden()
	}
	agentIDs := extractAgentIDs(payload)
	cursor := strings.TrimSpace(stringVal(payload["cursor"]))

	var frames []Frame
	for _, agentID := range agentIDs {
		if _, err := e.getOrCreateChannel(ctx, sessionID, agentID); err != nil {
			return nil, err
		}
		if err := e.ensureClientChannel(clientID, sessionID, agentID); err != nil {
			return nil, err
		}
		agentFrames, err := e.handshakeAgent(ctx, principal, clientID, sessionID, agentID, cursor)
		if err != nil {
			return nil, err
		}
		frames = append(frames, agentFrames...)
	}
	return frames, nil
}

func (e *Engine) handshakeAgent(
	ctx context.Context,
	principal tenancy.Principal,
	clientID, sessionID, agentID, cursor string,
) ([]Frame, error) {
	ch, err := e.getOrCreateChannel(ctx, sessionID, agentID)
	if err != nil {
		return nil, err
	}
	entry := &subscriptionEntry{
		clientID:  clientID,
		sessionID: sessionID,
		agentID:   agentID,
		principal: principal,
		state:     subSyncing,
	}

	ch.mu.Lock()
	old := ch.subs[clientID]
	if old != nil && old != entry {
		old.mu.Lock()
		old.state = subDead
		old.mu.Unlock()
	}
	ch.subs[clientID] = entry
	epoch := ch.epoch
	watermarkSeq := ch.currentSeq
	lastTurnID := ch.lastTurnID
	updatedAtMs := ch.updatedAtMs
	minRetainedSeq := ch.minRetainedSeq
	ch.mu.Unlock()

	if updatedAtMs == 0 {
		updatedAtMs = e.nowMs()
	}

	useDelta := false
	var cursorSeq int64
	if cursor != "" {
		if cEpoch, cSeq, ok := decodeCursor(cursor); ok &&
			cEpoch == epoch &&
			cSeq <= watermarkSeq &&
			cSeq >= minValidCursorSeq(minRetainedSeq) {
			useDelta = true
			cursorSeq = cSeq
		}
	}

	var handshakeFrames []Frame
	floorSeq := watermarkSeq
	if useDelta {
		events, err := e.journal.EventsAfter(ctx, sessionID, agentID, cursorSeq, watermarkSeq)
		if err != nil {
			e.dropEntryIfCurrent(ch, entry)
			return nil, err
		}
		readyCursor := encodeCursor(epoch, watermarkSeq)
		head := headMarkerMap(readyCursor, updatedAtMs, lastTurnID)
		readyPayload := map[string]any{
			"session_id":  sessionID,
			"agent_id":    agentID,
			"mode":        "delta",
			"cursor":      readyCursor,
			"head_marker": head,
			"epoch":       epoch,
			"current_seq": watermarkSeq,
		}
		if latest, lerr := e.journal.LatestStateFrames(ctx, sessionID, agentID, []string{"agent", "context", "queue"}); lerr == nil && len(latest) > 0 {
			statesMap := make(map[string]any, len(latest))
			for k, v := range latest {
				statesMap[k] = v
			}
			readyPayload["states"] = statesMap
		}
		ready := newFrame("sync.ready", readyPayload)
		evList := make([]map[string]any, 0, len(events))
		for _, ev := range events {
			var evPayload map[string]any
			if err := json.Unmarshal([]byte(ev.PayloadJSON), &evPayload); err != nil || evPayload == nil {
				evPayload = map[string]any{}
			}
			evList = append(evList, map[string]any{
				"seq":     ev.Seq,
				"cursor":  encodeCursor(ev.Epoch, ev.Seq),
				"type":    ev.EventType,
				"payload": evPayload,
			})
		}
		catchup := newFrame("sync.catchup", map[string]any{
			"session_id":  sessionID,
			"agent_id":    agentID,
			"events":      evList,
			"cursor":      readyCursor,
			"head_marker": head,
		})
		handshakeFrames = append(handshakeFrames, ready, catchup)
		floorSeq = watermarkSeq
	} else {
		// Snapshot path: record watermark before loading, then replay journal
		// events buffered after baseSeq once the snapshot is emitted.
		baseSeq := watermarkSeq
		snap, err := e.cfg.SnapshotLoader(ctx, sessionID, agentID)
		if err != nil {
			e.dropEntryIfCurrent(ch, entry)
			return nil, err
		}
		turns := snap.Turns
		if turns == nil {
			turns = []map[string]any{}
		}
		states := snap.States
		if states == nil {
			states = map[string]any{}
		}
		if latest, lerr := e.journal.LatestStateFrames(ctx, sessionID, agentID, []string{"agent"}); lerr == nil {
			if agentState, ok := latest["agent"]; ok {
				mergedAgent := map[string]any{}
				if existing, ok := states["agent"].(map[string]any); ok {
					for k, v := range existing {
						mergedAgent[k] = v
					}
				}
				for k, v := range agentState {
					mergedAgent[k] = v
				}
				states["agent"] = mergedAgent
			}
		}
		headTurn := lastTurnID
		if headTurn == "" {
			headTurn = snap.LastTurnID
		}
		snapCursor := encodeCursor(epoch, baseSeq)
		head := headMarkerMap(snapCursor, updatedAtMs, headTurn)
		ready := newFrame("sync.ready", map[string]any{
			"session_id":  sessionID,
			"agent_id":    agentID,
			"mode":        "snapshot",
			"cursor":      snapCursor,
			"head_marker": head,
			"epoch":       epoch,
			"current_seq": baseSeq,
		})
		snapshot := newFrame("sync.snapshot", map[string]any{
			"session_id":  sessionID,
			"agent_id":    agentID,
			"epoch":       epoch,
			"base_seq":    baseSeq,
			"cursor":      snapCursor,
			"head_marker": head,
			"turns":       turns,
			"has_more":    snap.HasMore,
			"states":      states,
		})
		handshakeFrames = append(handshakeFrames, ready, snapshot)
		floorSeq = baseSeq
	}

	// Atomically collect buffered realtime events with seq > floorSeq and
	// switch the subscription to ready. Events arriving after this point are
	// delivered through Deliver; ordering with the caller's write of the
	// returned frames is enforced by gatewayws (hold the connection outbound
	// lock while calling HandleSubSync and writing its returned frames).
	entry.mu.Lock()
	buffered := entry.buffer
	overflow := entry.overflow
	entry.buffer = nil
	entry.overflow = false
	superseded := entry.state == subDead
	if !superseded {
		entry.state = subReady
	}
	entry.mu.Unlock()

	if superseded {
		return nil, nil
	}
	if len(buffered) > 0 {
		sort.SliceStable(buffered, func(i, j int) bool { return buffered[i].seq < buffered[j].seq })
		var lastSeq int64 = -1
		for _, be := range buffered {
			if be.seq <= floorSeq || be.seq == lastSeq {
				continue
			}
			handshakeFrames = append(handshakeFrames, be.frame)
			lastSeq = be.seq
		}
	}
	if overflow {
		handshakeFrames = append(handshakeFrames, newFrame("sync.reset_required", map[string]any{
			"session_id": sessionID,
			"agent_id":   agentID,
			"reason":     "buffer_overflow",
		}))
	}
	return handshakeFrames, nil
}

func (e *Engine) dropEntryIfCurrent(ch *channelState, entry *subscriptionEntry) {
	ch.mu.Lock()
	if cur, ok := ch.subs[entry.clientID]; ok && cur == entry {
		delete(ch.subs, entry.clientID)
	}
	ch.mu.Unlock()
	entry.mu.Lock()
	entry.state = subDead
	entry.mu.Unlock()
	e.removeClientChannel(entry.clientID, entry.sessionID, entry.agentID)
}

func headMarkerMap(cursor string, updatedAtMs int64, lastTurnID string) map[string]any {
	m := map[string]any{
		"cursor":        cursor,
		"updated_at_ms": updatedAtMs,
	}
	if lastTurnID != "" {
		m["last_turn_id"] = lastTurnID
	}
	return m
}

// HandleUnsub removes the client's subscription for the specified session and
// agent(s). With neither agent_id nor agent_ids it removes every agent channel
// the client holds for that session.
func (e *Engine) HandleUnsub(clientID string, payload map[string]any) {
	if strings.TrimSpace(clientID) == "" {
		return
	}
	sessionID := strings.TrimSpace(stringVal(payload["session_id"]))
	if sessionID == "" {
		return
	}
	agentIDs := dedupeStrings(stringSliceVal(payload["agent_ids"]))
	if len(agentIDs) == 0 {
		if aid := strings.TrimSpace(stringVal(payload["agent_id"])); aid != "" {
			agentIDs = []string{aid}
		}
	}
	if len(agentIDs) == 0 {
		// Collect every channel key the client holds for this session.
		e.clientMu.Lock()
		keys := make([]string, 0, len(e.clientChannels[clientID]))
		for key := range e.clientChannels[clientID] {
			sid, aid := splitChannelKey(key)
			if sid == sessionID {
				keys = append(keys, aid)
			}
		}
		e.clientMu.Unlock()
		agentIDs = keys
	}
	for _, aid := range agentIDs {
		e.removeClientSubscription(clientID, sessionID, aid)
	}
}

func (e *Engine) removeClientSubscription(clientID, sessionID, agentID string) {
	ch := e.getChannel(sessionID, agentID)
	hadEntry := false
	if ch != nil {
		ch.mu.Lock()
		if entry, ok := ch.subs[clientID]; ok {
			delete(ch.subs, clientID)
			hadEntry = true
			entry.mu.Lock()
			entry.state = subDead
			entry.mu.Unlock()
		}
		ch.mu.Unlock()
	}
	if hadEntry {
		e.removeClientChannel(clientID, sessionID, agentID)
		return
	}
	// Even without a live channel entry, clean any upstream tracking.
	key := channelKey(sessionID, agentID)
	e.clientMu.Lock()
	hasTracked := false
	if m := e.clientChannels[clientID]; m != nil && m[key] {
		hasTracked = true
	}
	e.clientMu.Unlock()
	if hasTracked {
		e.removeClientChannel(clientID, sessionID, agentID)
	}
}

// RemoveClient cleans up every subscription held by clientID (WS disconnect).
func (e *Engine) RemoveClient(clientID string) {
	if strings.TrimSpace(clientID) == "" {
		return
	}
	type chRef struct{ sid, aid string }
	var removed []chRef
	seen := make(map[string]bool)

	e.channelsMu.RLock()
	chans := make([]*channelState, 0, len(e.channels))
	for _, ch := range e.channels {
		chans = append(chans, ch)
	}
	e.channelsMu.RUnlock()

	for _, ch := range chans {
		ch.mu.Lock()
		if entry, ok := ch.subs[clientID]; ok {
			delete(ch.subs, clientID)
			entry.mu.Lock()
			entry.state = subDead
			entry.mu.Unlock()
			key := channelKey(ch.sessionID, ch.agentID)
			if !seen[key] {
				seen[key] = true
				removed = append(removed, chRef{ch.sessionID, ch.agentID})
			}
		}
		ch.mu.Unlock()
	}

	e.clientMu.Lock()
	for key := range e.clientChannels[clientID] {
		if !seen[key] {
			seen[key] = true
			sid, aid := splitChannelKey(key)
			removed = append(removed, chRef{sid, aid})
		}
	}
	delete(e.clientChannels, clientID)
	e.clientMu.Unlock()

	if len(removed) == 0 || e.cfg.Upstream == nil {
		return
	}
	if releaser, ok := e.cfg.Upstream.(interface{ ReleaseClient(clientID string) }); ok {
		releaser.ReleaseClient(clientID)
		return
	}
	for _, ref := range removed {
		if err := e.cfg.Upstream.UnsubscribeDownstream(ref.sid, []string{ref.aid}, clientID); err != nil {
			e.logger.Warn("sync: upstream unsubscribe on client removal failed",
				"client_id", clientID, "session_id", ref.sid, "agent_id", ref.aid, "error", err)
		}
	}
}

// RevokeAccess removes matching subscriptions after an ACL revocation and
// notifies affected connections with access.revoked. Empty filters match all.
// It returns the number of removed subscriptions.
func (e *Engine) RevokeAccess(userID, workspaceID, sessionID string) int {
	e.summariesMu.RLock()
	workspaces := make(map[string]string, len(e.summaries))
	for sid, st := range e.summaries {
		workspaces[sid] = st.summary.WorkspaceID
	}
	e.summariesMu.RUnlock()
	sessionAllowed := func(sid string) bool {
		if sessionID != "" && sid != sessionID {
			return false
		}
		if workspaceID != "" && workspaces[sid] != workspaceID {
			return false
		}
		return true
	}

	type chRef struct{ sid, aid string }
	var removedRefs []chRef
	notifyClients := make(map[string]tenancy.Principal)
	seen := make(map[string]bool)

	e.channelsMu.RLock()
	chans := make([]*channelState, 0, len(e.channels))
	for _, ch := range e.channels {
		chans = append(chans, ch)
	}
	e.channelsMu.RUnlock()

	type removedSub struct {
		clientID string
		sid      string
		aid      string
	}
	var toUnsub []removedSub
	for _, ch := range chans {
		if !sessionAllowed(ch.sessionID) {
			continue
		}
		ch.mu.Lock()
		for clientID, entry := range ch.subs {
			if userID != "" && entry.principal.UserID != userID {
				continue
			}
			delete(ch.subs, clientID)
			entry.mu.Lock()
			entry.state = subDead
			entry.mu.Unlock()
			notifyClients[clientID] = entry.principal
			toUnsub = append(toUnsub, removedSub{clientID: clientID, sid: ch.sessionID, aid: ch.agentID})
			key := channelKey(ch.sessionID, ch.agentID)
			if !seen[key] {
				seen[key] = true
				removedRefs = append(removedRefs, chRef{ch.sessionID, ch.agentID})
			}
		}
		ch.mu.Unlock()
	}
	for _, r := range toUnsub {
		e.removeClientChannel(r.clientID, r.sid, r.aid)
	}

	scope := "gateway"
	payload := map[string]any{"reason": "access_revoked"}
	if sessionID != "" {
		scope = "session"
		payload["session_id"] = sessionID
		if workspaceID != "" {
			payload["workspace_id"] = workspaceID
		}
	} else if workspaceID != "" {
		scope = "project"
		payload["workspace_id"] = workspaceID
	}
	payload["scope"] = scope
	frame := newFrame("access.revoked", payload)
	for clientID := range notifyClients {
		if e.cfg.Deliver != nil {
			_ = e.cfg.Deliver(clientID, frame)
		}
	}
	return len(removedRefs)
}

// NotifySessionEpoch rotates the epoch of every agent channel for a session
// and pushes sync.reset_required to all of its current subscribers.
func (e *Engine) NotifySessionEpoch(sessionID, reason string) {
	if sessionID == "" {
		return
	}
	if reason == "" {
		reason = "epoch_changed"
	}
	e.channelsMu.RLock()
	var chans []*channelState
	for _, ch := range e.channels {
		if ch.sessionID == sessionID {
			chans = append(chans, ch)
		}
	}
	e.channelsMu.RUnlock()

	for _, ch := range chans {
		ch.writeMu.Lock()
		newEpoch := newEpochID()
		nowMs := e.nowMs()
		if err := e.journal.UpdateChannelEpoch(e.ctx, ch.sessionID, ch.agentID, newEpoch, nowMs); err != nil {
			ch.writeMu.Unlock()
			e.logger.Warn("sync: update channel epoch failed", "session_id", ch.sessionID, "agent_id", ch.agentID, "error", err)
			continue
		}
		ch.mu.Lock()
		ch.epoch = newEpoch
		ch.updatedAtMs = nowMs
		entries := make([]*subscriptionEntry, 0, len(ch.subs))
		for _, entry := range ch.subs {
			entries = append(entries, entry)
		}
		ch.mu.Unlock()
		ch.writeMu.Unlock()

		frame := newFrame("sync.reset_required", map[string]any{
			"session_id": ch.sessionID,
			"agent_id":   ch.agentID,
			"reason":     reason,
		})
		for _, entry := range entries {
			e.deliverFrameToEntry(entry, frame)
		}
	}
}

func (e *Engine) deliverFrameToEntry(entry *subscriptionEntry, frame Frame) {
	entry.sendMu.Lock()
	entry.mu.Lock()
	state := entry.state
	entry.mu.Unlock()
	if state != subReady {
		entry.sendMu.Unlock()
		return
	}
	deliver := e.cfg.Deliver
	ok := true
	if deliver != nil {
		ok = deliver(entry.clientID, frame)
	}
	if !ok {
		entry.mu.Lock()
		if entry.state == subReady {
			entry.state = subDead
		}
		entry.mu.Unlock()
	}
	entry.sendMu.Unlock()
	if !ok {
		e.cleanupDeadEntry(entry)
	}
}

// HandleDigest validates client cursors and list_rev, returning a digest_ack
// frame. Invalid/unknown/stale cursors are listed in reset_channels; list_reset
// is true when list_rev is stale or ahead of the server.
func (e *Engine) HandleDigest(ctx context.Context, principal tenancy.Principal, payload map[string]any) (Frame, error) {
	items := mapSliceVal(payload["items"])
	clientListRev, _ := intVal(payload["list_rev"])

	resetChannels := make([]map[string]any, 0)
	for _, item := range items {
		sid := strings.TrimSpace(stringVal(item["session_id"]))
		if sid == "" {
			continue
		}
		aid := strings.TrimSpace(stringVal(item["agent_id"]))
		if aid == "" {
			aid = "main"
		}
		cursor := strings.TrimSpace(stringVal(item["cursor"]))
		valid := false
		if decision, err := e.cfg.ACLResolver.Resolve(ctx, principal, tenancy.ResourceRef{SessionID: sid}); err == nil && decision.CanRead {
			valid = e.cursorValidForDigest(ctx, sid, aid, cursor)
		}
		if !valid {
			resetChannels = append(resetChannels, map[string]any{
				"session_id": sid,
				"agent_id":   aid,
			})
		}
	}

	currentRev, minValidSince, err := e.journal.ListRev(ctx)
	if err != nil {
		return Frame{}, err
	}
	listReset := clientListRev < minValidSince || clientListRev > currentRev

	ack := newFrame("digest_ack", map[string]any{
		"ok":             true,
		"reset_channels": resetChannels,
		"list_reset":     listReset,
		"list_rev":       currentRev,
	})
	return ack, nil
}

func (e *Engine) cursorValidForDigest(ctx context.Context, sessionID, agentID, cursor string) bool {
	if cursor == "" {
		return false
	}
	cEpoch, cSeq, ok := decodeCursor(cursor)
	if !ok {
		return false
	}
	jc, err := e.journal.GetChannel(ctx, sessionID, agentID)
	if err != nil || !jc.Found {
		return false
	}
	if cEpoch != jc.Epoch {
		return false
	}
	if cSeq > jc.CurrentSeq {
		return false
	}
	return cSeq >= minValidCursorSeq(jc.MinRetainedSeq)
}

// RecordListChange appends a generic list projection change (project/member/
// acl/draft/session) allocating a new global list_rev.
func (e *Engine) RecordListChange(
	ctx context.Context,
	entity, op, entityID, workspaceID string,
	data map[string]any,
	tombstone bool,
) (int64, error) {
	var dataJSON []byte
	var err error
	if data != nil {
		dataJSON, err = json.Marshal(data)
		if err != nil {
			return 0, err
		}
	}
	return e.journal.AppendListChange(ctx, entity, op, entityID, workspaceID, dataJSON, tombstone, e.nowMs())
}
