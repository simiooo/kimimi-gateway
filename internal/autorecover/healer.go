package autorecover

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/uptrace/bun"

	"github.com/simiooo/kimimi-gateway/internal/version"
)

// Recovery channels (recovery_records.channel).
const (
	ChannelB1Continue      = "b1_continue"
	ChannelB2Prompt        = "b2_prompt"
	ChannelCompactContinue = "compact_continue"
	ChannelHookNote        = "hook_note"
	ChannelManual          = "manual"
)

// Recovery record states (recovery_records.state).
const (
	StateClaimed   = "claimed"
	StateInjected  = "injected"
	StateSucceeded = "succeeded"
	StateFailed    = "failed"
)

// Trigger sources.
const (
	SourceAuto       = "auto"
	SourceUserManual = "user_manual"
)

// CompactionInstruction is the fixed :compact instruction used by the
// context-overflow recovery orchestration (PLAN §20.5(3)).
const CompactionInstruction = "保留当前未完成的任务状态与下一步计划（由 kimimi-gateway 上下文超限恢复触发）"

// RuntimeSnapshot is the loop/session state gate input. Writable maps to
// upstream session_access.writable (false when a cross-process TUI lock holds
// the session).
type RuntimeSnapshot struct {
	Busy              bool   `json:"busy"`
	Compacting        bool   `json:"compacting"`
	PendingCompaction bool   `json:"pending_compaction"`
	Writable          bool   `json:"writable"`
	ServerID          string `json:"server_id,omitempty"`
}

// UpstreamBridge decouples autorecover from internal/upstream and collab so
// tests and CTO wiring can inject fake implementations.
type UpstreamBridge interface {
	ContinueSession(ctx context.Context, sessionID string) (statusCode int, code int, err error)
	PutPrompt(ctx context.Context, sessionID, upstreamPromptID string, bodyJSON []byte) (statusCode int, code int, err error)
	CompactSession(ctx context.Context, sessionID, promptID, instruction string) (statusCode int, code int, ackPromptID string, err error)
	SessionRuntimeSnapshot(ctx context.Context, sessionID string) (RuntimeSnapshot, error)
}

// Config configures a Healer. Zero values select plan defaults.
type Config struct {
	// MaxAutoRecoveries is the consecutive auto recovery budget (default 2).
	MaxAutoRecoveries int
	// DedupeWindow suppresses the same signature inside this window (default 120s).
	DedupeWindow time.Duration
	// MinInterval is the minimum gap between active recoveries (default 10s).
	MinInterval time.Duration
	// EnabledByDefault reflects auto_heal.enabled. The plan default is true and
	// the zero value also keeps recovery enabled; use DisableGlobally or
	// SetGlobalEnabled(false) to turn it off.
	EnabledByDefault bool
	// DisableGlobally explicitly opts out of auto recovery globally.
	DisableGlobally bool
	// Clock is injectable for interval/dedupe tests.
	Clock func() time.Time
	// WaitCompactionFn waits until a compaction really completes (success) or
	// fails/times out (false + reason). Production subscribes to WS
	// agent.compacting frames. It must honour ctx cancellation.
	WaitCompactionFn func(ctx context.Context, sessionID string) (success bool, errMsg string)
	// OnRecoveryEvent is an optional notification hook (UI card / governance).
	OnRecoveryEvent func(RecoveryEvent)
	// GatewayVersion is embedded into B-2 prompt bodies.
	GatewayVersion string
	// Notes optionally overrides the NoteService owned by the Healer.
	Notes *NoteService
	// CompactionTimeout bounds WaitCompactionFn (default 120s).
	CompactionTimeout time.Duration
	// StopFailureTimeout bounds asynchronous StopFailure work (default 60s).
	StopFailureTimeout time.Duration
}

func (c Config) withDefaults() Config {
	if c.MaxAutoRecoveries <= 0 {
		c.MaxAutoRecoveries = 2
	}
	if c.DedupeWindow <= 0 {
		c.DedupeWindow = 120 * time.Second
	}
	if c.MinInterval <= 0 {
		c.MinInterval = 10 * time.Second
	}
	if c.Clock == nil {
		c.Clock = time.Now
	}
	if c.GatewayVersion == "" {
		c.GatewayVersion = version.Version
	}
	if c.CompactionTimeout <= 0 {
		c.CompactionTimeout = 120 * time.Second
	}
	if c.StopFailureTimeout <= 0 {
		c.StopFailureTimeout = 60 * time.Second
	}
	return c
}

// RecoveryRecord mirrors one recovery_records row.
type RecoveryRecord struct {
	RecoveryID       string `json:"recovery_id"`
	SessionID        string `json:"session_id"`
	AgentID          string `json:"agent_id"`
	FailedTurnID     string `json:"failed_turn_id,omitempty"`
	Signature        string `json:"signature"`
	Channel          string `json:"channel"`
	State            string `json:"state"`
	UpstreamPromptID string `json:"upstream_prompt_id,omitempty"`
	CreatedAtMs      int64  `json:"created_at_ms"`
	UpdatedAtMs      int64  `json:"updated_at_ms"`
}

// RecoveryEvent is emitted to Config.OnRecoveryEvent.
type RecoveryEvent struct {
	SessionID   string `json:"session_id"`
	RecoveryID  string `json:"recovery_id"`
	Channel     string `json:"channel,omitempty"`
	Outcome     string `json:"outcome"`
	Reason      string `json:"reason,omitempty"`
	Source      string `json:"source"`
	Gate        string `json:"gate,omitempty"`
	Code        int    `json:"code,omitempty"`
	TimestampMs int64  `json:"timestamp_ms"`
}

// RecoveryStatus is the recovery-state management payload (snake_case).
type RecoveryStatus struct {
	SessionID                 string           `json:"session_id"`
	ConsecutiveAutoRecoveries int              `json:"consecutive_auto_recoveries"`
	MaxAutoRecoveries         int              `json:"max_auto_recoveries"`
	UserHalted                bool             `json:"user_halted"`
	Fused                     bool             `json:"fused"`
	Enabled                   bool             `json:"enabled"`
	LastRecoveryAtMs          int64            `json:"last_recovery_at_ms"`
	BudgetRemaining           int              `json:"budget_remaining"`
	PendingNotesCount         int              `json:"pending_notes_count"`
	RecentRecoveries          []RecoveryRecord `json:"recent_recoveries,omitempty"`
}

// RecoveryStatusJSON is an alias for JSON-oriented callers.
type RecoveryStatusJSON = RecoveryStatus

// TriggerRequest is the input for Healer.Trigger.
type TriggerRequest struct {
	SessionID    string
	AgentID      string
	Err          BridgeError
	Source       string
	Instruction  string
	FailedTurnID string
}

// TriggerResult describes the decision and outcome of a recovery trigger.
type TriggerResult struct {
	RecoveryID       string `json:"recovery_id"`
	SessionID        string `json:"session_id"`
	Channel          string `json:"channel,omitempty"`
	State            string `json:"state"`
	Allowed          bool   `json:"allowed"`
	AlreadyProcessed bool   `json:"already_processed,omitempty"`
	Gate             string `json:"gate,omitempty"`
	Reason           string `json:"reason,omitempty"`
	Message          string `json:"message,omitempty"`
	HTTPStatus       int    `json:"http_status,omitempty"`
	Code             int    `json:"code,omitempty"`
	Delivery         string `json:"delivery,omitempty"`
	NoteID           string `json:"note_id,omitempty"`
}

type sessionState struct {
	mu                        sync.Mutex
	consecutiveAutoRecoveries int
	lastRecoveryAtMs          int64
	lastSignatures            map[string]int64
	userHalted                bool
	manualOverride            bool
	inflight                  bool
	enabledOverride           *bool
}

// Healer implements the six gates, recovery_records PK claim and channel
// execution.
type Healer struct {
	db     *bun.DB
	bridge UpstreamBridge
	notes  *NoteService
	cfg    Config

	mu       sync.Mutex
	sessions map[string]*sessionState

	globalEnabled atomic.Bool

	asyncMu     sync.Mutex
	asyncWG     sync.WaitGroup
	asyncClosed bool
}

// NewHealer constructs a Healer. db may be nil in unit tests that only
// exercise gate rejections; bridge may be nil when only gate/note paths run.
func NewHealer(db *bun.DB, bridge UpstreamBridge, cfg Config) (*Healer, error) {
	cfg = cfg.withDefaults()
	if cfg.Notes == nil && db != nil {
		cfg.Notes = &NoteService{DB: db, Clock: func() time.Time { return cfg.Clock() }}
	}
	h := &Healer{
		db:       db,
		bridge:   bridge,
		notes:    cfg.Notes,
		cfg:      cfg,
		sessions: make(map[string]*sessionState),
	}
	h.globalEnabled.Store(!cfg.DisableGlobally)
	return h, nil
}

// New is a convenience alias for NewHealer.
func New(db *bun.DB, bridge UpstreamBridge, cfg Config) (*Healer, error) {
	return NewHealer(db, bridge, cfg)
}

func (h *Healer) now() time.Time {
	if h != nil && h.cfg.Clock != nil {
		return h.cfg.Clock()
	}
	return time.Now()
}

func (h *Healer) nowMs() int64 { return timeToMs(h.now()) }

func (h *Healer) session(sessionID string) *sessionState {
	h.mu.Lock()
	defer h.mu.Unlock()
	st := h.sessions[sessionID]
	if st == nil {
		st = &sessionState{lastSignatures: make(map[string]int64)}
		h.sessions[sessionID] = st
	}
	return st
}

func (h *Healer) isEnabledLocked(st *sessionState) bool {
	if st != nil && st.enabledOverride != nil {
		return *st.enabledOverride
	}
	return h.globalEnabled.Load()
}

// SetEnabled toggles auto recovery for a session. An empty sessionID sets the
// global switch.
func (h *Healer) SetEnabled(sessionID string, enabled bool) {
	if strings.TrimSpace(sessionID) == "" {
		h.globalEnabled.Store(enabled)
		return
	}
	st := h.session(sessionID)
	st.mu.Lock()
	v := enabled
	st.enabledOverride = &v
	st.mu.Unlock()
}

// SetGlobalEnabled toggles auto recovery for all sessions without an explicit
// per-session override.
func (h *Healer) SetGlobalEnabled(enabled bool) {
	h.globalEnabled.Store(enabled)
}

// IsEnabled reports whether auto recovery is enabled for sessionID.
func (h *Healer) IsEnabled(sessionID string) bool {
	st := h.session(sessionID)
	st.mu.Lock()
	defer st.mu.Unlock()
	return h.isEnabledLocked(st)
}

// MarkUserHalted marks the session as halted by an explicit user stop.
func (h *Healer) MarkUserHalted(sessionID string) {
	if strings.TrimSpace(sessionID) == "" {
		return
	}
	st := h.session(sessionID)
	st.mu.Lock()
	st.userHalted = true
	st.mu.Unlock()
}

// ClearUserHaltedOnManualPrompt clears user_halted when the user sends a new
// prompt manually.
func (h *Healer) ClearUserHaltedOnManualPrompt(sessionID string) {
	if strings.TrimSpace(sessionID) == "" {
		return
	}
	st := h.session(sessionID)
	st.mu.Lock()
	st.userHalted = false
	st.mu.Unlock()
}

// ObserveTurnCompleted clears the auto recovery budget and user_halted when a
// turn completes normally (outcome=completed). Rationale: user_halted is
// cleared because the session demonstrably ran a complete normal turn after
// any earlier stop.
func (h *Healer) ObserveTurnCompleted(sessionID string) {
	if strings.TrimSpace(sessionID) == "" {
		return
	}
	st := h.session(sessionID)
	st.mu.Lock()
	st.consecutiveAutoRecoveries = 0
	st.userHalted = false
	st.manualOverride = false
	st.mu.Unlock()
}

// ObserveAssistantActivity confirms previously delivered notes as consumed
// after observing new assistant activity for the session/agent.
func (h *Healer) ObserveAssistantActivity(sessionID, agentID string) (int64, error) {
	if h.notes == nil {
		return 0, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return h.notes.ConfirmConsumedBySessionAgent(ctx, sessionID, agentID)
}

// ResetBudget resets the consecutive auto recovery budget, fuse state and
// dedupe signature window for a session.
func (h *Healer) ResetBudget(sessionID string) {
	if strings.TrimSpace(sessionID) == "" {
		return
	}
	st := h.session(sessionID)
	st.mu.Lock()
	st.consecutiveAutoRecoveries = 0
	st.manualOverride = false
	st.lastSignatures = make(map[string]int64)
	st.mu.Unlock()
}

// Status returns the current recovery status for a session.
func (h *Healer) Status(sessionID string) RecoveryStatus {
	st := h.session(sessionID)
	st.mu.Lock()
	consecutive := st.consecutiveAutoRecoveries
	lastAt := st.lastRecoveryAtMs
	halted := st.userHalted
	enabled := h.isEnabledLocked(st)
	st.mu.Unlock()

	remaining := h.cfg.MaxAutoRecoveries - consecutive
	if remaining < 0 {
		remaining = 0
	}
	status := RecoveryStatus{
		SessionID:                 sessionID,
		ConsecutiveAutoRecoveries: consecutive,
		MaxAutoRecoveries:         h.cfg.MaxAutoRecoveries,
		UserHalted:                halted,
		Fused:                     consecutive >= h.cfg.MaxAutoRecoveries,
		Enabled:                   enabled,
		LastRecoveryAtMs:          lastAt,
		BudgetRemaining:           remaining,
	}
	if h.notes != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if n, err := h.notes.PendingCount(ctx, sessionID, ""); err == nil {
			status.PendingNotesCount = n
		}
		cancel()
	}
	if h.db != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if recs, err := ListRecentRecoveries(ctx, h.db, sessionID, 5); err == nil {
			status.RecentRecoveries = recs
		}
		cancel()
	}
	return status
}

// Close waits for asynchronous StopFailure work started by the hook handler
// to finish and prevents new work from being registered.
func (h *Healer) Close() {
	if h == nil {
		return
	}
	h.asyncMu.Lock()
	h.asyncClosed = true
	h.asyncMu.Unlock()
	h.asyncWG.Wait()
}

// runAsync runs fn in a goroutine tracked by the Healer wait group with a
// background timeout context. It returns false if the healer is closing.
func (h *Healer) runAsync(fn func(ctx context.Context)) bool {
	h.asyncMu.Lock()
	if h.asyncClosed {
		h.asyncMu.Unlock()
		return false
	}
	h.asyncWG.Add(1)
	timeout := h.cfg.StopFailureTimeout
	h.asyncMu.Unlock()
	go func() {
		defer h.asyncWG.Done()
		defer func() { _ = recover() }()
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		fn(ctx)
	}()
	return true
}

// RouteFor chooses the recovery channel for a normalised error and runtime
// snapshot.
func RouteFor(err BridgeError, snap RuntimeSnapshot) string {
	err = NormalizeBridgeErrorValue(err)
	if !snap.Writable {
		return ChannelHookNote
	}
	switch err.Category {
	case CategoryContextLength:
		return ChannelCompactContinue
	case CategoryAttachmentMissing, CategoryProcessRestart:
		return ChannelB2Prompt
	case CategoryTransientNetwork, CategoryProviderModel:
		if err.SideEffect == SideEffectUnknown || err.SideEffect == SideEffectPartial {
			return ChannelB2Prompt
		}
		if snap.Compacting || snap.PendingCompaction {
			return ChannelB2Prompt
		}
		return ChannelB1Continue
	default:
		return ChannelB2Prompt
	}
}

func b2DeliveryFor(snap RuntimeSnapshot, forceQueue bool) string {
	if forceQueue || snap.Busy || snap.Compacting || snap.PendingCompaction {
		return "queue"
	}
	return ""
}

// evaluateLocalGatesLocked checks the local gates while st.mu is held:
// disabled, intent, budget, dedupe, interval/inflight and error whitelist.
func (h *Healer) evaluateLocalGatesLocked(st *sessionState, req TriggerRequest, err BridgeError, sig string, nowMs int64) (bool, string, string) {
	if req.Source == SourceAuto && !h.isEnabledLocked(st) {
		return false, "disabled", "auto_recovery_disabled"
	}
	// Gate 1: intent.
	if st.userHalted && req.Source != SourceUserManual {
		return false, "user_halt", "user_halted"
	}
	// Gate 2: budget (auto only).
	if req.Source == SourceAuto && st.consecutiveAutoRecoveries >= h.cfg.MaxAutoRecoveries {
		return false, "budget", "AUTO_RECOVERY_FUSED"
	}
	// Gate 3: dedupe.
	if st.lastSignatures != nil {
		if ts, ok := st.lastSignatures[sig]; ok {
			if nowMs-ts < h.cfg.DedupeWindow.Milliseconds() {
				return false, "dedupe", "signature_within_dedupe_window"
			}
		}
	}
	// Gate 4: min interval + inflight reservation.
	if st.inflight {
		return false, "interval", "recovery_inflight"
	}
	if st.lastRecoveryAtMs > 0 && nowMs-st.lastRecoveryAtMs < h.cfg.MinInterval.Milliseconds() {
		return false, "interval", "min_interval_not_elapsed"
	}
	// Gate 6 (checked before the snapshot read so blacklisted errors never
	// trigger any upstream state call): error whitelist/blocklist.
	if blocked, reason := CheckErrorWhitelist(err); blocked {
		return false, "error_whitelist", reason
	}
	return true, "", ""
}

// ClaimRecoveryRecord performs the PK claim
// (INSERT ... ON CONFLICT (recovery_id) DO NOTHING) and returns true only if
// this caller inserted the row.
func ClaimRecoveryRecord(ctx context.Context, db *bun.DB, rec RecoveryRecord) (bool, error) {
	if db == nil {
		return true, nil
	}
	if strings.TrimSpace(rec.RecoveryID) == "" {
		return false, errors.New("autorecover: claim recovery record requires recovery_id")
	}
	if rec.AgentID == "" {
		rec.AgentID = "main"
	}
	var failedTurnID any
	if rec.FailedTurnID != "" {
		failedTurnID = rec.FailedTurnID
	}
	var upstreamPromptID any
	if rec.UpstreamPromptID != "" {
		upstreamPromptID = rec.UpstreamPromptID
	}
	res, err := db.ExecContext(ctx,
		`INSERT INTO recovery_records (recovery_id, session_id, agent_id, failed_turn_id,
			signature, channel, state, upstream_prompt_id, created_at_ms, updated_at_ms)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT (recovery_id) DO NOTHING`,
		rec.RecoveryID, rec.SessionID, rec.AgentID, failedTurnID,
		rec.Signature, rec.Channel, rec.State, upstreamPromptID,
		rec.CreatedAtMs, rec.UpdatedAtMs)
	if err != nil {
		return false, fmt.Errorf("autorecover: claim recovery record: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

// ClaimRecoveryRecord is the Healer method variant of ClaimRecoveryRecord.
func (h *Healer) ClaimRecoveryRecord(ctx context.Context, rec RecoveryRecord) (bool, error) {
	return ClaimRecoveryRecord(ctx, h.db, rec)
}

func (h *Healer) updateRecoveryRecord(ctx context.Context, recoveryID, channel, state, upstreamPromptID string) {
	if h.db == nil || recoveryID == "" {
		return
	}
	var upstream any
	if upstreamPromptID != "" {
		upstream = upstreamPromptID
	}
	nowMs := h.nowMs()
	if channel == "" {
		_, _ = h.db.ExecContext(ctx,
			`UPDATE recovery_records SET state = ?, upstream_prompt_id = COALESCE(?, upstream_prompt_id), updated_at_ms = ? WHERE recovery_id = ?`,
			state, upstream, nowMs, recoveryID)
		return
	}
	_, _ = h.db.ExecContext(ctx,
		`UPDATE recovery_records SET channel = ?, state = ?, upstream_prompt_id = COALESCE(?, upstream_prompt_id), updated_at_ms = ? WHERE recovery_id = ?`,
		channel, state, upstream, nowMs, recoveryID)
}

// GetRecoveryRecord fetches one recovery_records row by id.
func GetRecoveryRecord(ctx context.Context, db *bun.DB, recoveryID string) (*RecoveryRecord, error) {
	if db == nil {
		return nil, errors.New("autorecover: nil db")
	}
	var rec RecoveryRecord
	var failedTurn, upstream sqlNullString
	err := db.QueryRowContext(ctx,
		`SELECT recovery_id, session_id, agent_id, failed_turn_id, signature, channel, state,
			upstream_prompt_id, created_at_ms, updated_at_ms
		 FROM recovery_records WHERE recovery_id = ?`, recoveryID).Scan(
		&rec.RecoveryID, &rec.SessionID, &rec.AgentID, &failedTurn, &rec.Signature,
		&rec.Channel, &rec.State, &upstream, &rec.CreatedAtMs, &rec.UpdatedAtMs)
	if err != nil {
		return nil, err
	}
	if failedTurn.Valid {
		rec.FailedTurnID = failedTurn.String
	}
	if upstream.Valid {
		rec.UpstreamPromptID = upstream.String
	}
	return &rec, nil
}

// ListRecentRecoveries returns the latest recovery_records rows for a session.
func ListRecentRecoveries(ctx context.Context, db *bun.DB, sessionID string, limit int) ([]RecoveryRecord, error) {
	if db == nil {
		return nil, errors.New("autorecover: nil db")
	}
	if limit <= 0 {
		limit = 5
	}
	rows, err := db.QueryContext(ctx,
		`SELECT recovery_id, session_id, agent_id, failed_turn_id, signature, channel, state,
			upstream_prompt_id, created_at_ms, updated_at_ms
		 FROM recovery_records WHERE session_id = ?
		 ORDER BY created_at_ms DESC, recovery_id DESC LIMIT ?`, sessionID, limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []RecoveryRecord
	for rows.Next() {
		var rec RecoveryRecord
		var failedTurn, upstream sqlNullString
		if err := rows.Scan(&rec.RecoveryID, &rec.SessionID, &rec.AgentID, &failedTurn, &rec.Signature,
			&rec.Channel, &rec.State, &upstream, &rec.CreatedAtMs, &rec.UpdatedAtMs); err != nil {
			return nil, err
		}
		if failedTurn.Valid {
			rec.FailedTurnID = failedTurn.String
		}
		if upstream.Valid {
			rec.UpstreamPromptID = upstream.String
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

type sqlNullString struct {
	String string
	Valid  bool
}

func (s *sqlNullString) Scan(src any) error {
	if src == nil {
		s.String = ""
		s.Valid = false
		return nil
	}
	switch v := src.(type) {
	case string:
		s.String = v
		s.Valid = true
	case []byte:
		s.String = string(v)
		s.Valid = true
	default:
		return fmt.Errorf("autorecover: unsupported null string source %T", src)
	}
	return nil
}

func (h *Healer) emitEvent(req TriggerRequest, res TriggerResult) {
	if h == nil || h.cfg.OnRecoveryEvent == nil {
		return
	}
	outcome := res.State
	if outcome == "" {
		if res.Allowed {
			outcome = StateSucceeded
		} else {
			outcome = "blocked"
		}
	}
	ev := RecoveryEvent{
		SessionID:   req.SessionID,
		RecoveryID:  res.RecoveryID,
		Channel:     res.Channel,
		Outcome:     outcome,
		Reason:      res.Reason,
		Source:      req.Source,
		Gate:        res.Gate,
		Code:        res.Code,
		TimestampMs: h.nowMs(),
	}
	func() {
		defer func() { _ = recover() }()
		h.cfg.OnRecoveryEvent(ev)
	}()
}

// Trigger evaluates the six gates and executes the selected recovery channel.
func (h *Healer) Trigger(ctx context.Context, req TriggerRequest) (res TriggerResult, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(req.SessionID) == "" {
		return TriggerResult{State: StateFailed, Reason: "missing_session_id"}, errors.New("autorecover: trigger requires session_id")
	}
	if req.Source == "" {
		req.Source = SourceAuto
	}
	if req.Source != SourceAuto && req.Source != SourceUserManual {
		req.Source = SourceAuto
	}
	bErr := NormalizeBridgeErrorValue(req.Err)
	if strings.TrimSpace(req.AgentID) != "" {
		bErr.AgentID = req.AgentID
	}
	if strings.TrimSpace(req.FailedTurnID) != "" {
		bErr.FailedTurnID = req.FailedTurnID
	}
	sig := bErr.Signature()
	recoveryID := DeriveRecoveryID(req.SessionID, bErr.AgentID, bErr.FailedTurnID, sig)
	nowMs := h.nowMs()

	st := h.session(req.SessionID)
	reserved := false
	defer func() {
		if reserved {
			st.mu.Lock()
			st.inflight = false
			st.mu.Unlock()
		}
		h.emitEvent(req, res)
	}()

	// Local gates 1-4 + 6 under the per-session gate mutex.
	st.mu.Lock()
	allowed, gate, reason := h.evaluateLocalGatesLocked(st, req, bErr, sig, nowMs)
	if !allowed {
		consecutive := st.consecutiveAutoRecoveries
		st.mu.Unlock()
		res = TriggerResult{
			SessionID:  req.SessionID,
			RecoveryID: recoveryID,
			State:      "blocked",
			Allowed:    false,
			Gate:       gate,
			Reason:     reason,
		}
		if gate == "budget" && reason == "AUTO_RECOVERY_FUSED" {
			res.HTTPStatus = 409
			res.Code = CodeAutoRecoveryFused
			res.Message = reason
			return res, &AutoRecoveryFusedError{
				SessionID:   req.SessionID,
				Consecutive: consecutive,
				Max:         h.cfg.MaxAutoRecoveries,
			}
		}
		return res, nil
	}
	// Reserve inflight so concurrent triggers cannot also proceed while we
	// read the runtime snapshot (network call outside the lock).
	st.inflight = true
	reserved = true
	st.mu.Unlock()

	// Gate 5: runtime state snapshot (network call, not under any lock).
	snap := RuntimeSnapshot{}
	snapUnavailable := false
	if h.bridge == nil {
		snapUnavailable = true
	} else {
		s, snapErr := h.bridge.SessionRuntimeSnapshot(ctx, req.SessionID)
		if snapErr != nil {
			snapUnavailable = true
		} else {
			snap = s
		}
	}
	route := ChannelHookNote
	if !snapUnavailable {
		route = RouteFor(bErr, snap)
	}

	// Re-acquire the gate lock: re-check intent, claim the recovery_records PK
	// and reserve budget/dedupe/interval counters before releasing the lock for
	// upstream network I/O.
	st.mu.Lock()
	if req.Source != SourceUserManual && st.userHalted {
		st.mu.Unlock()
		res = TriggerResult{
			SessionID:  req.SessionID,
			RecoveryID: recoveryID,
			State:      "blocked",
			Allowed:    false,
			Gate:       "user_halt",
			Reason:     "user_halted",
		}
		return res, nil
	}
	rec := RecoveryRecord{
		RecoveryID:   recoveryID,
		SessionID:    req.SessionID,
		AgentID:      bErr.AgentID,
		FailedTurnID: bErr.FailedTurnID,
		Signature:    sig,
		Channel:      route,
		State:        StateClaimed,
		CreatedAtMs:  nowMs,
		UpdatedAtMs:  nowMs,
	}
	claimed, claimErr := ClaimRecoveryRecord(ctx, h.db, rec)
	if claimErr != nil {
		st.mu.Unlock()
		res = TriggerResult{
			SessionID:  req.SessionID,
			RecoveryID: recoveryID,
			State:      StateFailed,
			Allowed:    true,
			Reason:     "claim_recovery_record_failed",
			Message:    claimErr.Error(),
		}
		return res, claimErr
	}
	if !claimed {
		st.mu.Unlock()
		res = TriggerResult{
			SessionID:        req.SessionID,
			RecoveryID:       recoveryID,
			State:            "already_processed",
			Allowed:          false,
			AlreadyProcessed: true,
			Gate:             "already_processed",
			Reason:           "recovery_already_processed",
		}
		return res, nil
	}
	st.lastRecoveryAtMs = nowMs
	if st.lastSignatures == nil {
		st.lastSignatures = make(map[string]int64)
	}
	st.lastSignatures[sig] = nowMs
	if req.Source == SourceAuto {
		st.consecutiveAutoRecoveries++
	} else {
		st.manualOverride = true
	}
	st.mu.Unlock()

	res = TriggerResult{
		SessionID:  req.SessionID,
		RecoveryID: recoveryID,
		Channel:    route,
		State:      StateClaimed,
		Allowed:    true,
	}
	origin := req.Source
	meta := RecoveryMeta{
		SessionID:        req.SessionID,
		AgentID:          bErr.AgentID,
		RecoveryID:       recoveryID,
		Origin:           origin,
		GatewayVersion:   h.cfg.GatewayVersion,
		GatewaySignature: sig,
		Instruction:      req.Instruction,
		FailedTurnID:     bErr.FailedTurnID,
	}

	// Execute the selected channel outside the session lock.
	switch route {
	case ChannelB1Continue:
		h.executeB1Continue(ctx, req, bErr, meta, snap, recoveryID, &res)
	case ChannelB2Prompt:
		meta.Delivery = b2DeliveryFor(snap, snap.Compacting || snap.PendingCompaction)
		h.executeB2Prompt(ctx, req, bErr, meta, recoveryID, &res)
	case ChannelCompactContinue:
		h.executeCompactContinue(ctx, req, bErr, snap, recoveryID, &res)
	default:
		hookReason := "queued_hook_note"
		if snapUnavailable {
			hookReason = "snapshot_unavailable"
		} else if !snap.Writable {
			hookReason = "session_not_writable"
		}
		h.executeHookNote(ctx, req, bErr, meta, hookReason, recoveryID, &res)
	}
	return res, nil
}

func (h *Healer) executeB1Continue(ctx context.Context, req TriggerRequest, bErr BridgeError, meta RecoveryMeta, snap RuntimeSnapshot, recoveryID string, res *TriggerResult) {
	res.Channel = ChannelB1Continue
	if h.bridge == nil {
		h.updateRecoveryRecord(ctx, recoveryID, ChannelB1Continue, StateFailed, "")
		res.State = StateFailed
		res.Reason = "bridge_unavailable"
		return
	}
	statusCode, code, callErr := h.bridge.ContinueSession(ctx, req.SessionID)
	switch {
	case callErr != nil:
		h.updateRecoveryRecord(ctx, recoveryID, ChannelB1Continue, StateFailed, "")
		res.State = StateFailed
		res.Reason = "continue_failed"
		res.Message = callErr.Error()
		res.Code = code
		res.HTTPStatus = statusCode
	case code == CodeSessionBusyContinue:
		h.updateRecoveryRecord(ctx, recoveryID, ChannelB1Continue, StateSucceeded, "")
		res.State = StateSucceeded
		res.Reason = "session_busy_converged"
		res.Code = code
	case code == CodeTurnNotContinuable:
		// Downgrade to B-2 with the same recovery_id as upstream prompt id.
		meta.Delivery = b2DeliveryFor(snap, snap.Compacting || snap.PendingCompaction)
		bodyJSON, _, buildErr := BuildRecoveryPromptBody(bErr, meta)
		if buildErr != nil {
			h.updateRecoveryRecord(ctx, recoveryID, ChannelB2Prompt, StateFailed, recoveryID)
			res.State = StateFailed
			res.Reason = "downgrade_build_prompt_failed"
			res.Message = buildErr.Error()
			return
		}
		pStatus, pCode, pErr := h.bridge.PutPrompt(ctx, req.SessionID, recoveryID, bodyJSON)
		res.Channel = ChannelB2Prompt
		res.Delivery = meta.Delivery
		if pErr != nil || pCode != 0 || (pStatus != 0 && pStatus >= 400) {
			h.updateRecoveryRecord(ctx, recoveryID, ChannelB2Prompt, StateFailed, recoveryID)
			res.State = StateFailed
			res.Reason = "downgrade_put_prompt_failed"
			res.Code = pCode
			res.HTTPStatus = pStatus
			if pErr != nil {
				res.Message = pErr.Error()
			}
			return
		}
		h.updateRecoveryRecord(ctx, recoveryID, ChannelB2Prompt, StateSucceeded, recoveryID)
		res.State = StateSucceeded
		res.Reason = "downgraded_to_b2_prompt"
		res.Code = 0
	case code == 0 && (statusCode == 0 || (statusCode >= 200 && statusCode < 300)):
		h.updateRecoveryRecord(ctx, recoveryID, ChannelB1Continue, StateSucceeded, "")
		res.State = StateSucceeded
		res.Reason = "continued"
	default:
		h.updateRecoveryRecord(ctx, recoveryID, ChannelB1Continue, StateFailed, "")
		res.State = StateFailed
		res.Reason = "continue_rejected"
		res.Code = code
		res.HTTPStatus = statusCode
		res.Message = fmt.Sprintf("continue returned status=%d code=%d", statusCode, code)
	}
}

func (h *Healer) executeB2Prompt(ctx context.Context, req TriggerRequest, bErr BridgeError, meta RecoveryMeta, recoveryID string, res *TriggerResult) {
	res.Channel = ChannelB2Prompt
	bodyJSON, _, buildErr := BuildRecoveryPromptBody(bErr, meta)
	if buildErr != nil {
		h.updateRecoveryRecord(ctx, recoveryID, ChannelB2Prompt, StateFailed, recoveryID)
		res.State = StateFailed
		res.Reason = "build_prompt_failed"
		res.Message = buildErr.Error()
		return
	}
	if h.bridge == nil {
		h.updateRecoveryRecord(ctx, recoveryID, ChannelB2Prompt, StateFailed, recoveryID)
		res.State = StateFailed
		res.Reason = "bridge_unavailable"
		return
	}
	pStatus, pCode, pErr := h.bridge.PutPrompt(ctx, req.SessionID, recoveryID, bodyJSON)
	res.Delivery = meta.Delivery
	if pErr != nil || pCode != 0 || (pStatus != 0 && pStatus >= 400) {
		h.updateRecoveryRecord(ctx, recoveryID, ChannelB2Prompt, StateFailed, recoveryID)
		res.State = StateFailed
		res.Reason = "put_prompt_failed"
		res.Code = pCode
		res.HTTPStatus = pStatus
		if pErr != nil {
			res.Message = pErr.Error()
		}
		return
	}
	h.updateRecoveryRecord(ctx, recoveryID, ChannelB2Prompt, StateSucceeded, recoveryID)
	res.State = StateSucceeded
	res.Reason = "recovery_prompt_sent"
}

func (h *Healer) executeCompactContinue(ctx context.Context, req TriggerRequest, bErr BridgeError, snap RuntimeSnapshot, recoveryID string, res *TriggerResult) {
	res.Channel = ChannelCompactContinue
	if h.bridge == nil {
		h.updateRecoveryRecord(ctx, recoveryID, ChannelCompactContinue, StateFailed, recoveryID)
		res.State = StateFailed
		res.Reason = "bridge_unavailable"
		return
	}
	existingCompaction := snap.Compacting || snap.PendingCompaction
	if !existingCompaction {
		cStatus, cCode, ackPromptID, cErr := h.bridge.CompactSession(ctx, req.SessionID, recoveryID, CompactionInstruction)
		switch {
		case cErr != nil:
			h.updateRecoveryRecord(ctx, recoveryID, ChannelCompactContinue, StateFailed, recoveryID)
			res.State = StateFailed
			res.Reason = "compact_failed"
			res.Message = cErr.Error()
			return
		case cCode == CodeCompactionInProgress:
			// Reuse the in-flight compaction rather than submitting a duplicate.
			existingCompaction = true
		case cCode != 0 || (cStatus != 0 && cStatus >= 400):
			h.updateRecoveryRecord(ctx, recoveryID, ChannelCompactContinue, StateFailed, recoveryID)
			res.State = StateFailed
			res.Reason = "compact_rejected"
			res.Code = cCode
			res.HTTPStatus = cStatus
			res.Message = fmt.Sprintf("compact returned status=%d code=%d", cStatus, cCode)
			return
		default:
			if ackPromptID != "" {
				h.updateRecoveryRecord(ctx, recoveryID, ChannelCompactContinue, StateClaimed, ackPromptID)
			} else {
				h.updateRecoveryRecord(ctx, recoveryID, ChannelCompactContinue, StateClaimed, recoveryID)
			}
		}
	}
	_ = existingCompaction
	if h.cfg.WaitCompactionFn == nil {
		h.updateRecoveryRecord(ctx, recoveryID, ChannelCompactContinue, StateFailed, recoveryID)
		res.State = StateFailed
		res.Reason = "wait_compaction_fn_not_configured"
		return
	}
	waitCtx, cancel := context.WithTimeout(ctx, h.cfg.CompactionTimeout)
	success, errMsg := h.cfg.WaitCompactionFn(waitCtx, req.SessionID)
	cancel()
	if !success {
		msg := strings.TrimSpace(errMsg)
		if msg == "" {
			msg = "compaction failed or timed out"
		}
		h.updateRecoveryRecord(ctx, recoveryID, ChannelCompactContinue, StateFailed, recoveryID)
		res.State = StateFailed
		res.Reason = "compaction_failed"
		res.Message = msg
		return
	}
	// Only after compaction truly succeeded: call :continue exactly once.
	sStatus, sCode, sErr := h.bridge.ContinueSession(ctx, req.SessionID)
	switch {
	case sErr != nil:
		h.updateRecoveryRecord(ctx, recoveryID, ChannelCompactContinue, StateFailed, recoveryID)
		res.State = StateFailed
		res.Reason = "continue_after_compact_failed"
		res.Message = sErr.Error()
	case sCode == CodeSessionBusyContinue:
		h.updateRecoveryRecord(ctx, recoveryID, ChannelCompactContinue, StateSucceeded, recoveryID)
		res.State = StateSucceeded
		res.Reason = "session_busy_converged"
		res.Code = sCode
	case sCode == CodeTurnNotContinuable:
		h.updateRecoveryRecord(ctx, recoveryID, ChannelCompactContinue, StateFailed, recoveryID)
		res.State = StateFailed
		res.Reason = "turn_not_continuable"
		res.Code = sCode
		res.HTTPStatus = sStatus
		res.Message = "compaction completed but the session turn is not continuable; ask the user to continue manually"
	case sCode == 0 && (sStatus == 0 || (sStatus >= 200 && sStatus < 300)):
		h.updateRecoveryRecord(ctx, recoveryID, ChannelCompactContinue, StateSucceeded, recoveryID)
		res.State = StateSucceeded
		res.Reason = "compacted_and_continued"
	default:
		h.updateRecoveryRecord(ctx, recoveryID, ChannelCompactContinue, StateFailed, recoveryID)
		res.State = StateFailed
		res.Reason = "continue_rejected"
		res.Code = sCode
		res.HTTPStatus = sStatus
		res.Message = fmt.Sprintf("continue returned status=%d code=%d", sStatus, sCode)
	}
}

func (h *Healer) executeHookNote(ctx context.Context, req TriggerRequest, bErr BridgeError, meta RecoveryMeta, reason, recoveryID string, res *TriggerResult) {
	res.Channel = ChannelHookNote
	if h.notes == nil {
		h.updateRecoveryRecord(ctx, recoveryID, ChannelHookNote, StateFailed, "")
		res.State = StateFailed
		res.Reason = "notes_service_unavailable"
		return
	}
	noteBody := BuildRecoveryNoteBody(bErr, meta)
	agentID := bErr.AgentID
	if strings.TrimSpace(agentID) == "" {
		agentID = "*"
	}
	note, err := h.notes.EnqueueNote(ctx, InputNote{
		SessionID: req.SessionID,
		AgentID:   agentID,
		Body:      noteBody,
		Kind:      NoteKindBridgeError,
	})
	if err != nil {
		h.updateRecoveryRecord(ctx, recoveryID, ChannelHookNote, StateFailed, "")
		res.State = StateFailed
		res.Reason = "enqueue_note_failed"
		res.Message = err.Error()
		return
	}
	h.updateRecoveryRecord(ctx, recoveryID, ChannelHookNote, StateInjected, "")
	res.State = StateInjected
	res.Reason = reason
	res.NoteID = note.NoteID
}

// TriggerManual clears user_halted (the user explicitly clicked recovery) and
// triggers a single user_manual recovery. It does not consume the auto budget
// but still enforces dedupe/interval/state/error-whitelist gates.
func (h *Healer) TriggerManual(ctx context.Context, sessionID, instruction string, bridgeErr BridgeError) (TriggerResult, error) {
	h.ClearUserHaltedOnManualPrompt(sessionID)
	if bridgeErr.Category == "" && bridgeErr.Message == "" && bridgeErr.NumericCode == 0 && bridgeErr.Layer == "" {
		msg := strings.TrimSpace(instruction)
		if msg == "" {
			msg = "manual recovery requested by user"
		}
		bridgeErr = BridgeError{
			Layer:      "gateway",
			Category:   CategoryTransientNetwork,
			Message:    msg,
			SideEffect: SideEffectUnknown,
			Retryable:  true,
		}
	}
	return h.Trigger(ctx, TriggerRequest{
		SessionID:   sessionID,
		Err:         bridgeErr,
		Source:      SourceUserManual,
		Instruction: instruction,
	})
}

// RecoverContextOverflow triggers the compact -> wait -> continue orchestration
// for a context length overflow error.
func (h *Healer) RecoverContextOverflow(ctx context.Context, sessionID, agentID string, bridgeErr BridgeError) (TriggerResult, error) {
	bridgeErr.Category = CategoryContextLength
	if bridgeErr.SideEffect == "" {
		bridgeErr.SideEffect = SideEffectNone
	}
	return h.Trigger(ctx, TriggerRequest{
		SessionID: sessionID,
		AgentID:   agentID,
		Err:       bridgeErr,
		Source:    SourceAuto,
	})
}

// RecoveryMeta supplies metadata embedded into B-2 prompts and hook notes.
type RecoveryMeta struct {
	SessionID        string
	AgentID          string
	RecoveryID       string
	Origin           string
	GatewayVersion   string
	GatewaySignature string
	Delivery         string
	Instruction      string
	FailedTurnID     string
}

type promptContentBlock struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type recoveryPromptMetadata struct {
	GatewayEvent     string `json:"gateway_event"`
	RecoveryID       string `json:"recovery_id"`
	GatewaySignature string `json:"gateway_signature,omitempty"`
	GatewayOrigin    string `json:"gateway_origin"`
	GatewayVersion   string `json:"gateway_version,omitempty"`
}

type recoveryPromptBody struct {
	Content  []promptContentBlock   `json:"content"`
	Metadata recoveryPromptMetadata `json:"metadata"`
	Delivery string                 `json:"delivery,omitempty"`
}

func sideEffectGuidance(state SideEffectState) string {
	switch state {
	case SideEffectNone:
		return "No side effects were produced by the failed step. You may safely retry or adjust parameters."
	case SideEffectCommitted:
		return "The previous step's side effects were already committed. Do not re-run it; proceed to the next step."
	case SideEffectPartial:
		return "Some side effects may have partially completed. Use READ-ONLY checks first (read target files, check git status, inspect processes/ports) to verify the actual state, then continue only the steps confirmed incomplete. Do NOT blindly re-run non-idempotent commands (writes, pushes, installs, deletes)."
	case SideEffectUnknown:
		return "Side effects are UNKNOWN and may be partial. Use READ-ONLY checks first (read target files, check git status, inspect processes/ports) to verify the actual state, then continue only the steps confirmed incomplete. Do NOT blindly re-run non-idempotent commands (writes, pushes, installs, deletes)."
	default:
		return "Verify current state with read-only checks before retrying any non-idempotent action."
	}
}

func categoryGuidance(err BridgeError) string {
	switch err.Category {
	case CategoryProcessRestart:
		return "The local CLI host restarted and this session was restored. In-flight commands or file operations may have partially completed, and previously running non-detached child processes may no longer exist."
	case CategoryAttachmentMissing:
		return "An attachment referenced in recent context is NOT available. Do not claim to have seen or analyzed it and do not guess its contents; continue work that does not depend on it or ask the user to re-attach it."
	case CategoryContextLength:
		return "The previous turn exceeded the context length limit. Keep the next steps concise and avoid re-reading large files wholesale."
	case CategoryTransientNetwork, CategoryProviderModel:
		return "The model request failed after upstream retries were exhausted. No new user message was sent; continue the interrupted work from where it stopped."
	default:
		return "A runtime error interrupted the previous step. Continue from the last confirmed state."
	}
}

func buildRecoveryText(err BridgeError, meta RecoveryMeta) string {
	err = NormalizeBridgeErrorValue(err)
	versionStr := meta.GatewayVersion
	if versionStr == "" {
		versionStr = version.Version
	}
	codeStr := "0"
	if err.NumericCode != 0 {
		codeStr = fmt.Sprintf("%d", err.NumericCode)
	}
	detail := strings.TrimSpace(err.Message)
	if detail == "" {
		detail = "no detail provided"
	}
	detail = truncateRunes(detail, 300)
	var b strings.Builder
	b.WriteString("This is runtime feedback from the remote session gateway relay (not a message typed by the user).\n")
	fmt.Fprintf(&b, "- source_layer: kimimi-gateway (gateway_layer=%s; tools and commands execute locally on the host, remote messaging and session relay pass through the gateway)\n", err.Layer)
	fmt.Fprintf(&b, "- gateway_version: %s\n", versionStr)
	fmt.Fprintf(&b, "- upstream_or_bridge_code: %s (category: %s)\n", codeStr, err.Category)
	fmt.Fprintf(&b, "- outcome_state: %s\n", err.SideEffect)
	fmt.Fprintf(&b, "- detail: %s\n", detail)
	fmt.Fprintf(&b, "- guidance: %s %s\n", categoryGuidance(err), sideEffectGuidance(err.SideEffect))
	if strings.TrimSpace(meta.Instruction) != "" {
		fmt.Fprintf(&b, "- user_instruction: %s\n", truncateRunes(strings.TrimSpace(meta.Instruction), 300))
	}
	b.WriteString("- safety: Do not attempt to kill, signal, or restart the local CLI or gateway processes yourself, and do not try to bypass permission approvals.")
	return b.String()
}

// BuildRecoveryPromptBody builds the deterministic B-2 structured recovery
// prompt request body (content/metadata/delivery) aligned with upstream
// promptSubmissionSchema. It returns the fixed bodyJSON bytes and the rendered
// prompt text (inside the <system-reminder> wrapper).
func BuildRecoveryPromptBody(err BridgeError, meta RecoveryMeta) ([]byte, string, error) {
	if strings.TrimSpace(meta.RecoveryID) == "" {
		return nil, "", errors.New("autorecover: recovery meta requires recovery_id")
	}
	err = NormalizeBridgeErrorValue(err)
	origin := meta.Origin
	if origin == "" {
		origin = SourceAuto
	}
	versionStr := meta.GatewayVersion
	if versionStr == "" {
		versionStr = version.Version
	}
	text := buildRecoveryText(err, meta)
	wrapped := "<system-reminder>\n" + text + "\n</system-reminder>"
	body := recoveryPromptBody{
		Content: []promptContentBlock{{Type: "text", Text: wrapped}},
		Metadata: recoveryPromptMetadata{
			GatewayEvent:     "recovery_feedback",
			RecoveryID:       meta.RecoveryID,
			GatewaySignature: meta.GatewaySignature,
			GatewayOrigin:    origin,
			GatewayVersion:   versionStr,
		},
		Delivery: meta.Delivery,
	}
	raw, marshalErr := json.Marshal(body)
	if marshalErr != nil {
		return nil, "", fmt.Errorf("autorecover: marshal recovery prompt: %w", marshalErr)
	}
	return raw, wrapped, nil
}

func noteSideEffectGuidance(state SideEffectState) string {
	switch state {
	case SideEffectNone:
		return "No side effects were produced; retrying or adjusting parameters is safe."
	case SideEffectCommitted:
		return "Side effects were already committed; do not re-run this step, proceed to the next step."
	case SideEffectPartial:
		return "Side effects partially completed; verify actual state with READ-ONLY checks first and do NOT blindly re-run non-idempotent commands."
	case SideEffectUnknown:
		return "Side effects are UNKNOWN; verify actual state with READ-ONLY checks first and do NOT blindly re-run non-idempotent commands."
	default:
		return "Verify current state with READ-ONLY checks before any non-idempotent action."
	}
}

func noteCategoryGuidance(err BridgeError) string {
	switch err.Category {
	case CategoryProcessRestart:
		return "Host CLI restarted and session restored; in-flight commands may have partially completed."
	case CategoryAttachmentMissing:
		return "Attachment is NOT available; do not claim to have seen it or guess its contents."
	case CategoryContextLength:
		return "Context overflow; keep next steps concise and avoid re-reading large files."
	case CategoryTransientNetwork, CategoryProviderModel:
		return "Model request failed after upstream retries; continue the interrupted work."
	default:
		return "A runtime error interrupted the previous step; continue from the last confirmed state."
	}
}

// BuildRecoveryNoteBody builds a compact hook context-note body describing a
// gateway bridge error (delivered via the Hook additionalContext channel). The
// body stays within 760 runes so the claim-time relay_note_id anchor is never
// truncated.
func BuildRecoveryNoteBody(err BridgeError, meta RecoveryMeta) string {
	err = NormalizeBridgeErrorValue(err)
	versionStr := meta.GatewayVersion
	if versionStr == "" {
		versionStr = version.Version
	}
	const suffix = "\nIf you have already seen the same relay_note_id in your current context, ignore this duplicate reminder and do not repeat it."
	var head strings.Builder
	head.WriteString("Runtime feedback from the remote session gateway relay (not a message typed by the user).\n")
	fmt.Fprintf(&head, "source_layer: kimimi-gateway (gateway_layer=%s, version=%s, code=%d, category=%s)\n", err.Layer, versionStr, err.NumericCode, err.Category)
	fmt.Fprintf(&head, "outcome_state: %s\n", err.SideEffect)
	fmt.Fprintf(&head, "guidance: %s %s", noteCategoryGuidance(err), noteSideEffectGuidance(err.SideEffect))
	prefix := head.String()

	detailBudget := 760 - runeLen(prefix) - runeLen(suffix) - runeLen("\ndetail: ")
	if detailBudget < 0 {
		detailBudget = 0
	}
	if detailBudget > 200 {
		detailBudget = 200
	}
	detail := truncateRunes(strings.TrimSpace(err.Message), detailBudget)
	if detail == "" {
		detail = "no detail provided"
		// Ensure even the fallback fits in the budget.
		if runeLen(prefix)+runeLen("\ndetail: ")+runeLen(detail)+runeLen(suffix) > 760 {
			detail = "n/a"
		}
	}
	return prefix + "\ndetail: " + detail + suffix
}
