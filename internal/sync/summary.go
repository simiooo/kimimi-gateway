package sync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

type taskState struct {
	ID           string
	Kind         string
	Status       string
	ChildAgentID string
}

type sessionSummary struct {
	ID                   string
	Title                string
	WorkspaceID          string
	Activity             string
	Busy                 bool
	Compacting           bool
	PendingInteraction   string
	PendingApprovalCount int
	PendingQuestionCount int
	LastTurnOutcome      string
	Unread               bool
	UnreadCount          int
	RunningSubagentCount int
	SideChatCount        int
	UpdatedAtMs          int64

	// Internal aggregation state (not serialized).
	mainTurnActive      bool
	backgroundHint      bool
	pendingHint         string
	lastReadAtMs        int64
	pendingInteractions map[string]string
	activeSubagents     map[string]bool
	tasks               map[string]taskState
}

type sessionSummaryState struct {
	summary sessionSummary
	listRev int64
}

type listSub struct {
	ch   chan Frame
	once sync.Once
}

func (s *listSub) close() {
	s.once.Do(func() { close(s.ch) })
}

// SubscribeListSummary registers a broadcast stream of session_summary.updated
// and read_state frames for gatewayws Hub fan-out.
func (e *Engine) SubscribeListSummary(buffer int) (<-chan Frame, func()) {
	if buffer <= 0 {
		buffer = 64
	}
	sub := &listSub{ch: make(chan Frame, buffer)}
	e.listSubsMu.Lock()
	e.listSubSeq++
	id := e.listSubSeq
	e.listSubs[id] = sub
	e.listSubsMu.Unlock()

	var cancelOnce sync.Once
	cancel := func() {
		cancelOnce.Do(func() {
			e.listSubsMu.Lock()
			found := false
			if cur, ok := e.listSubs[id]; ok && cur == sub {
				delete(e.listSubs, id)
				found = true
			}
			e.listSubsMu.Unlock()
			if found {
				sub.close()
			}
		})
	}
	return sub.ch, cancel
}

func (e *Engine) broadcastListFrame(frame Frame) {
	e.listSubsMu.Lock()
	defer e.listSubsMu.Unlock()
	for _, sub := range e.listSubs {
		select {
		case sub.ch <- frame:
		default:
		}
	}
}

func newSummaryState(sid string) *sessionSummaryState {
	return &sessionSummaryState{
		summary: sessionSummary{
			ID:                  sid,
			Activity:            "idle",
			PendingInteraction:  "none",
			pendingInteractions: make(map[string]string),
			activeSubagents:     make(map[string]bool),
			tasks:               make(map[string]taskState),
		},
	}
}

func normalizeActivity(act string) string {
	switch strings.ToLower(strings.TrimSpace(act)) {
	case "turn", "busy", "running":
		return "turn"
	case "background":
		return "background"
	case "idle":
		return "idle"
	default:
		return ""
	}
}

func normalizeOutcome(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "":
		return ""
	case "completed", "complete", "success", "succeeded", "ok":
		return "completed"
	case "failed", "fail", "error":
		return "failed"
	case "interrupted", "cancelled", "canceled", "cancel", "aborted":
		return "interrupted"
	default:
		return ""
	}
}

func terminalTaskStatus(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "ended", "completed", "complete", "failed", "fail", "error",
		"cancelled", "canceled", "success", "succeeded", "done", "stopped", "terminated":
		return true
	}
	return false
}

func normalizePendingInteraction(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "approval":
		return "approval"
	case "question":
		return "question"
	case "none", "":
		return "none"
	default:
		return ""
	}
}

func recomputeActivity(s *sessionSummary) {
	subIDs := make(map[string]bool, len(s.activeSubagents))
	for id := range s.activeSubagents {
		subIDs[id] = true
	}
	runningTasks := 0
	for id, task := range s.tasks {
		if terminalTaskStatus(task.Status) {
			continue
		}
		runningTasks++
		if task.Kind == "subagent" || task.Kind == "agent" || task.ChildAgentID != "" {
			key := task.ChildAgentID
			if key == "" {
				key = id
			}
			subIDs[key] = true
		}
	}
	s.RunningSubagentCount = len(subIDs)
	switch {
	case s.mainTurnActive:
		s.Activity = "turn"
	case len(subIDs) > 0 || runningTasks > 0 || s.backgroundHint:
		s.Activity = "background"
	default:
		s.Activity = "idle"
	}
	s.Busy = s.Activity != "idle"
}

func recomputeInteractions(s *sessionSummary) {
	approvals := 0
	questions := 0
	for _, kind := range s.pendingInteractions {
		switch kind {
		case "approval":
			approvals++
		case "question":
			questions++
		}
	}
	s.PendingApprovalCount = approvals
	s.PendingQuestionCount = questions
	switch {
	case approvals > 0:
		s.PendingInteraction = "approval"
	case questions > 0:
		s.PendingInteraction = "question"
	case s.pendingHint != "":
		s.PendingInteraction = s.pendingHint
	default:
		s.PendingInteraction = "none"
	}
}

func summaryEqual(a, b sessionSummary) bool {
	return a.Title == b.Title &&
		a.WorkspaceID == b.WorkspaceID &&
		a.Activity == b.Activity &&
		a.Busy == b.Busy &&
		a.Compacting == b.Compacting &&
		a.PendingInteraction == b.PendingInteraction &&
		a.PendingApprovalCount == b.PendingApprovalCount &&
		a.PendingQuestionCount == b.PendingQuestionCount &&
		a.LastTurnOutcome == b.LastTurnOutcome &&
		a.Unread == b.Unread &&
		a.UnreadCount == b.UnreadCount &&
		a.RunningSubagentCount == b.RunningSubagentCount &&
		a.SideChatCount == b.SideChatCount
}

func summaryMap(s sessionSummary) map[string]any {
	m := map[string]any{
		"id":                     s.ID,
		"title":                  s.Title,
		"workspace_id":           s.WorkspaceID,
		"activity":               s.Activity,
		"busy":                   s.Busy,
		"compacting":             s.Compacting,
		"pending_interaction":    s.PendingInteraction,
		"pending_approval_count": s.PendingApprovalCount,
		"pending_question_count": s.PendingQuestionCount,
		"unread":                 s.Unread,
		"unread_count":           s.UnreadCount,
		"running_subagent_count": s.RunningSubagentCount,
		"side_chat_count":        s.SideChatCount,
		"updated_at_ms":          s.UpdatedAtMs,
	}
	if s.LastTurnOutcome != "" {
		m["last_turn_outcome"] = s.LastTurnOutcome
	}
	return m
}

func touchSummaryUpdate(s *sessionSummary, nowMs int64, incrementUnread bool) {
	s.UpdatedAtMs = nowMs
	if nowMs > s.lastReadAtMs {
		s.Unread = true
		if incrementUnread {
			s.UnreadCount++
		} else if s.UnreadCount == 0 {
			s.UnreadCount = 1
		}
	}
}

func (e *Engine) applyFrameSummary(ctx context.Context, sid, aid, typ string, frame map[string]any, nowMs int64) error {
	if typ == "session" {
		if strings.ToLower(stringVal(frame["change"])) == "deleted" {
			return e.RemoveSessionSummary(ctx, sid)
		}
	}
	switch typ {
	case "session", "agent", "turn.started", "turn.ended", "turn.failed",
		"turn.cancelled", "turns.failed", "turn", "interaction",
		"task.list", "task", "side_chat.added":
	default:
		return nil
	}

	e.summariesMu.Lock()
	st := e.summaries[sid]
	if st == nil {
		st = newSummaryState(sid)
		e.summaries[sid] = st
	}
	s := &st.summary
	before := *s

	switch typ {
	case "session":
		applySessionFrame(s, frame, nowMs)
	case "agent":
		applyAgentFrame(s, aid, frame, nowMs)
	case "turn.started":
		s.mainTurnActive = true
		s.backgroundHint = false
		recomputeActivity(s)
		touchSummaryUpdate(s, nowMs, false)
	case "turn.ended", "turn.failed", "turn.cancelled", "turns.failed", "turn":
		if typ == "turn" {
			status := strings.ToLower(stringVal(frame["status"]))
			if status == "running" || status == "started" || status == "in_progress" {
				s.mainTurnActive = true
				s.backgroundHint = false
				recomputeActivity(s)
				touchSummaryUpdate(s, nowMs, false)
				break
			}
		}
		s.mainTurnActive = false
		s.backgroundHint = false
		outcome := ""
		if raw := stringVal(frame["outcome"]); raw != "" {
			outcome = normalizeOutcome(raw)
		}
		if outcome == "" {
			if raw := stringVal(frame["reason"]); raw != "" {
				outcome = normalizeOutcome(raw)
			}
		}
		if outcome == "" {
			switch typ {
			case "turn.failed", "turns.failed":
				outcome = "failed"
			case "turn.cancelled":
				outcome = "interrupted"
			default:
				outcome = "completed"
			}
		}
		s.LastTurnOutcome = outcome
		recomputeActivity(s)
		touchSummaryUpdate(s, nowMs, typ != "turn")
	case "interaction":
		applyInteractionFrame(s, frame, nowMs)
	case "task.list":
		s.tasks = make(map[string]taskState)
		tasks := mapSliceVal(frame["tasks"])
		for i, raw := range tasks {
			t := taskFromMap(raw, i)
			if t.ID != "" {
				s.tasks[t.ID] = t
			}
		}
		recomputeActivity(s)
		touchSummaryUpdate(s, nowMs, false)
	case "task":
		t := taskFromMap(frame, 0)
		if t.ID != "" {
			if s.tasks == nil {
				s.tasks = make(map[string]taskState)
			}
			s.tasks[t.ID] = t
			recomputeActivity(s)
			touchSummaryUpdate(s, nowMs, false)
		}
	case "side_chat.added":
		s.SideChatCount++
		touchSummaryUpdate(s, nowMs, false)
	}

	after := *s
	e.summariesMu.Unlock()

	if summaryEqual(before, after) {
		return nil
	}
	return e.persistSummary(ctx, sid, after)
}

func applySessionFrame(s *sessionSummary, frame map[string]any, nowMs int64) {
	src := frame
	if nested := mapVal(frame["session"]); nested != nil {
		src = nested
	}
	lookup := func(key string) (any, bool) {
		if v, ok := src[key]; ok {
			return v, true
		}
		v, ok := frame[key]
		return v, ok
	}
	if v, ok := lookup("title"); ok {
		s.Title = stringVal(v)
	}
	if v, ok := lookup("workspace_id"); ok {
		if ws := stringVal(v); ws != "" {
			s.WorkspaceID = ws
		}
	}
	if v, ok := lookup("activity"); ok {
		if act := normalizeActivity(stringVal(v)); act != "" {
			s.mainTurnActive = act == "turn"
			s.backgroundHint = act == "background"
			recomputeActivity(s)
			if act == "background" {
				s.Busy = true
			}
		}
	}
	if v, ok := lookup("pending_interaction"); ok {
		if hint := normalizePendingInteraction(stringVal(v)); hint != "" {
			s.pendingHint = hint
			recomputeInteractions(s)
		}
	}
	if v, ok := lookup("last_turn_outcome"); ok {
		if outcome := normalizeOutcome(stringVal(v)); outcome != "" {
			s.LastTurnOutcome = outcome
		}
	}
	if strings.ToLower(stringVal(frame["change"])) == "archived" {
		s.mainTurnActive = false
		s.backgroundHint = false
		recomputeActivity(s)
	}
	touchSummaryUpdate(s, nowMs, false)
}

func applyAgentFrame(s *sessionSummary, aid string, frame map[string]any, nowMs int64) {
	status := strings.ToLower(strings.TrimSpace(stringVal(frame["status"])))
	if aid == "" || aid == "main" || aid == "MAIN" {
		running := status == "running" || status == "busy"
		if status == "" {
			if busy, ok := boolVal(frame["busy"]); ok {
				running = busy
			}
		}
		if status == "idle" || status == "ended" {
			running = false
		}
		s.mainTurnActive = running
		if !running {
			s.backgroundHint = false
		}
		if compacting, ok := boolVal(frame["compacting"]); ok {
			s.Compacting = compacting
		}
		recomputeActivity(s)
		touchSummaryUpdate(s, nowMs, false)
		return
	}
	running := status == "running" || status == "busy"
	if status == "" {
		if busy, ok := boolVal(frame["busy"]); ok {
			running = busy
		}
	}
	if s.activeSubagents == nil {
		s.activeSubagents = make(map[string]bool)
	}
	if running {
		s.activeSubagents[aid] = true
	} else {
		delete(s.activeSubagents, aid)
	}
	recomputeActivity(s)
	touchSummaryUpdate(s, nowMs, false)
}

func applyInteractionFrame(s *sessionSummary, frame map[string]any, nowMs int64) {
	kind := strings.ToLower(strings.TrimSpace(stringVal(frame["kind"])))
	if kind != "approval" && kind != "question" {
		return
	}
	id := stringVal(frame["interaction_id"])
	if id == "" {
		if toolID := stringVal(frame["tool_call_id"]); toolID != "" {
			id = kind + ":" + toolID
		} else {
			id = fmt.Sprintf("%s:%d", kind, nowMs)
		}
	}
	status := strings.ToLower(strings.TrimSpace(stringVal(frame["status"])))
	ended := status == "ended" || status == "resolved" || status == "end"
	if _, hasOutcome := frame["outcome"]; hasOutcome && status != "pending" && status != "" {
		ended = true
	}
	if s.pendingInteractions == nil {
		s.pendingInteractions = make(map[string]string)
	}
	if ended {
		delete(s.pendingInteractions, id)
	} else {
		s.pendingInteractions[id] = kind
	}
	s.pendingHint = ""
	recomputeInteractions(s)
	touchSummaryUpdate(s, nowMs, false)
}

func taskFromMap(raw map[string]any, index int) taskState {
	id := stringVal(raw["task_id"])
	if id == "" {
		id = stringVal(raw["id"])
	}
	if id == "" && index >= 0 {
		id = fmt.Sprintf("task-%d", index)
	}
	return taskState{
		ID:           id,
		Kind:         strings.ToLower(stringVal(raw["kind"])),
		Status:       strings.ToLower(stringVal(raw["status"])),
		ChildAgentID: stringVal(raw["child_agent_id"]),
	}
}

func (e *Engine) persistSummary(ctx context.Context, sid string, s sessionSummary) error {
	m := summaryMap(s)
	dataJSON, err := json.Marshal(m)
	if err != nil {
		return err
	}
	rev, err := e.journal.AppendListChange(ctx, "session", "upsert", sid, s.WorkspaceID, dataJSON, false, e.nowMs())
	if err != nil {
		return err
	}
	e.summariesMu.Lock()
	if st := e.summaries[sid]; st != nil {
		st.listRev = rev
	}
	e.summariesMu.Unlock()
	e.broadcastListFrame(newFrame("session_summary.updated", map[string]any{
		"session_id": sid,
		"summary":    m,
	}))
	return nil
}

// MarkSessionRead records the user's read watermark in session_read_states
// (0005), clears unread state, bumps list_rev and emits both
// session_summary.updated and read_state frames.
func (e *Engine) MarkSessionRead(ctx context.Context, userID, sessionID string, lastReadAtMs int64) error {
	userID = strings.TrimSpace(userID)
	sessionID = strings.TrimSpace(sessionID)
	if userID == "" || sessionID == "" {
		return errors.New("sync: user_id and session_id are required")
	}
	nowMs := e.nowMs()
	if lastReadAtMs <= 0 {
		lastReadAtMs = nowMs
	}
	if err := e.journal.UpsertReadState(ctx, userID, sessionID, 0, lastReadAtMs, nowMs); err != nil {
		return err
	}

	e.summariesMu.Lock()
	st := e.summaries[sessionID]
	if st == nil {
		st = newSummaryState(sessionID)
		st.summary.UpdatedAtMs = nowMs
		e.summaries[sessionID] = st
	}
	s := &st.summary
	if lastReadAtMs > s.lastReadAtMs {
		s.lastReadAtMs = lastReadAtMs
	}
	s.Unread = false
	s.UnreadCount = 0
	snapshot := *s
	e.summariesMu.Unlock()

	if err := e.persistSummary(ctx, sessionID, snapshot); err != nil {
		return err
	}
	e.broadcastListFrame(newFrame("read_state", map[string]any{
		"session_id":      sessionID,
		"last_read_at_ms": lastReadAtMs,
		"unread":          false,
	}))
	return nil
}

// UpsertSessionSummary lets other modules publish a session summary change
// (allocating list_rev and broadcasting session_summary.updated).
func (e *Engine) UpsertSessionSummary(ctx context.Context, summary map[string]any) error {
	if len(summary) == 0 {
		return errors.New("sync: summary is required")
	}
	sid := strings.TrimSpace(stringVal(summary["id"]))
	if sid == "" {
		sid = strings.TrimSpace(stringVal(summary["session_id"]))
	}
	if sid == "" {
		return errors.New("sync: summary.id is required")
	}
	nowMs := e.nowMs()

	e.summariesMu.Lock()
	st := e.summaries[sid]
	if st == nil {
		st = newSummaryState(sid)
		e.summaries[sid] = st
	}
	s := &st.summary
	s.ID = sid
	if v, ok := summary["title"]; ok {
		s.Title = stringVal(v)
	}
	if v, ok := summary["workspace_id"]; ok {
		s.WorkspaceID = stringVal(v)
	}
	activitySet := false
	if v, ok := summary["activity"]; ok {
		if act := normalizeActivity(stringVal(v)); act != "" {
			s.Activity = act
			s.mainTurnActive = act == "turn"
			s.backgroundHint = act == "background"
			s.Busy = act != "idle"
			activitySet = true
		}
	}
	if v, ok := summary["busy"]; ok {
		if busy, ok := boolVal(v); ok && !activitySet {
			if busy && s.Activity == "idle" {
				s.Activity = "turn"
				s.mainTurnActive = true
			} else if !busy {
				s.Activity = "idle"
				s.mainTurnActive = false
				s.backgroundHint = false
			}
			s.Busy = s.Activity != "idle"
		}
	}
	if v, ok := summary["compacting"]; ok {
		if b, ok := boolVal(v); ok {
			s.Compacting = b
		}
	}
	if v, ok := summary["pending_interaction"]; ok {
		if hint := normalizePendingInteraction(stringVal(v)); hint != "" {
			s.pendingHint = hint
		}
	}
	if v, ok := summary["pending_approval_count"]; ok {
		if n, ok := intVal(v); ok && n >= 0 {
			s.PendingApprovalCount = int(n)
		}
	}
	if v, ok := summary["pending_question_count"]; ok {
		if n, ok := intVal(v); ok && n >= 0 {
			s.PendingQuestionCount = int(n)
		}
	}
	if v, ok := summary["last_turn_outcome"]; ok {
		s.LastTurnOutcome = normalizeOutcome(stringVal(v))
	}
	if v, ok := summary["unread"]; ok {
		if b, ok := boolVal(v); ok {
			s.Unread = b
		}
	}
	if v, ok := summary["unread_count"]; ok {
		if n, ok := intVal(v); ok && n >= 0 {
			s.UnreadCount = int(n)
		}
	}
	if v, ok := summary["running_subagent_count"]; ok {
		if n, ok := intVal(v); ok && n >= 0 {
			s.RunningSubagentCount = int(n)
		}
	}
	if v, ok := summary["side_chat_count"]; ok {
		if n, ok := intVal(v); ok && n >= 0 {
			s.SideChatCount = int(n)
		}
	}
	if v, ok := summary["updated_at_ms"]; ok {
		if n, ok := intVal(v); ok && n > 0 {
			s.UpdatedAtMs = n
		}
	}
	if s.UpdatedAtMs == 0 {
		s.UpdatedAtMs = nowMs
	}
	if s.Activity == "" {
		s.Activity = "idle"
	}
	switch {
	case s.PendingApprovalCount > 0:
		s.PendingInteraction = "approval"
	case s.PendingQuestionCount > 0:
		s.PendingInteraction = "question"
	case s.pendingHint != "":
		s.PendingInteraction = s.pendingHint
	case s.PendingInteraction == "":
		s.PendingInteraction = "none"
	}
	snapshot := *s
	e.summariesMu.Unlock()
	return e.persistSummary(ctx, sid, snapshot)
}

// RemoveSessionSummary deletes a session summary from the projection and
// writes a tombstone delete list change.
func (e *Engine) RemoveSessionSummary(ctx context.Context, sessionID string) error {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return errors.New("sync: session_id is required")
	}
	e.summariesMu.Lock()
	ws := ""
	if st := e.summaries[sessionID]; st != nil {
		ws = st.summary.WorkspaceID
		delete(e.summaries, sessionID)
	}
	e.summariesMu.Unlock()
	_, err := e.journal.AppendListChange(ctx, "session", "delete", sessionID, ws, []byte("{}"), true, e.nowMs())
	return err
}

// SyncList serves GET /api/v1/sync/list (since_rev semantics: 0 = full
// visible projection, >0 = incremental changes or reset_required).
func (e *Engine) SyncList(ctx context.Context, p tenancy.Principal, sinceRev int64) (*SyncListResult, error) {
	currentRev, minValidSince, err := e.journal.ListRev(ctx)
	if err != nil {
		return nil, err
	}
	if sinceRev <= 0 {
		return e.fullListProjection(ctx, p, currentRev)
	}
	if sinceRev > currentRev || sinceRev < minValidSince {
		return &SyncListResult{Changes: []ListChange{}, NextRev: currentRev, ResetRequired: true}, nil
	}
	rows, err := e.journal.ListChangesAfter(ctx, sinceRev, currentRev)
	if err != nil {
		return nil, err
	}
	vis := make(map[string]bool)
	out := make([]ListChange, 0, len(rows))
	for _, row := range rows {
		if !e.canReadChangeCached(ctx, p, row.Entity, row.EntityID, row.WorkspaceID, vis) {
			continue
		}
		var data map[string]any
		if row.DataJSON != "" {
			_ = json.Unmarshal([]byte(row.DataJSON), &data)
		}
		out = append(out, ListChange{
			Entity:      row.Entity,
			Op:          row.Op,
			Rev:         row.Rev,
			ID:          row.EntityID,
			WorkspaceID: row.WorkspaceID,
			Data:        data,
			Tombstone:   row.Tombstone || row.Op == "delete",
		})
	}
	return &SyncListResult{Changes: out, NextRev: currentRev, ResetRequired: false}, nil
}

func (e *Engine) fullListProjection(ctx context.Context, p tenancy.Principal, currentRev int64) (*SyncListResult, error) {
	var source []map[string]any
	if e.cfg.ListSnapshotProvider != nil {
		rows, err := e.cfg.ListSnapshotProvider(ctx, p)
		if err != nil {
			return nil, err
		}
		source = rows
	} else {
		e.summariesMu.RLock()
		ids := make([]string, 0, len(e.summaries))
		for sid := range e.summaries {
			ids = append(ids, sid)
		}
		sort.Strings(ids)
		source = make([]map[string]any, 0, len(ids))
		for _, sid := range ids {
			source = append(source, summaryMap(e.summaries[sid].summary))
		}
		e.summariesMu.RUnlock()
	}

	readStates := map[string]int64{}
	if strings.TrimSpace(p.UserID) != "" {
		if rs, err := e.journal.ReadStatesForUser(ctx, p.UserID); err == nil {
			readStates = rs
		}
	}

	vis := make(map[string]bool)
	changes := make([]ListChange, 0, len(source))
	for _, raw := range source {
		if raw == nil {
			continue
		}
		item := make(map[string]any, len(raw)+2)
		for k, v := range raw {
			item[k] = v
		}
		id := strings.TrimSpace(stringVal(item["id"]))
		if id == "" {
			id = strings.TrimSpace(stringVal(item["session_id"]))
		}
		if id == "" {
			continue
		}
		item["id"] = id
		ws := stringVal(item["workspace_id"])
		item["workspace_id"] = ws
		if _, ok := item["title"]; !ok {
			item["title"] = ""
		}
		if !p.IsAdmin() {
			if !e.canReadCached(ctx, p, tenancy.ResourceRef{WorkspaceID: ws, SessionID: id}, vis) {
				continue
			}
		}
		if at, ok := readStates[id]; ok {
			updated := summaryUpdatedMs(item)
			unread := updated > at
			item["last_read_at_ms"] = at
			item["unread"] = unread
			if unread {
				item["unread_count"] = 1
			} else {
				item["unread_count"] = 0
			}
		}
		changes = append(changes, ListChange{
			Entity:      "session",
			Op:          "upsert",
			Rev:         currentRev,
			ID:          id,
			WorkspaceID: ws,
			Data:        item,
			Tombstone:   false,
		})
	}
	sort.SliceStable(changes, func(i, j int) bool { return changes[i].ID < changes[j].ID })
	return &SyncListResult{Changes: changes, NextRev: currentRev, ResetRequired: false}, nil
}

func summaryUpdatedMs(item map[string]any) int64 {
	if n, ok := intVal(item["updated_at_ms"]); ok {
		return n
	}
	if raw := stringVal(item["updated_at"]); raw != "" {
		if ts, err := time.Parse(time.RFC3339, raw); err == nil {
			return ts.UnixMilli()
		}
	}
	return 0
}

func (e *Engine) canReadCached(ctx context.Context, p tenancy.Principal, ref tenancy.ResourceRef, cache map[string]bool) bool {
	if p.IsAdmin() {
		return true
	}
	key := ref.WorkspaceID + "\x00" + ref.SessionID
	if v, ok := cache[key]; ok {
		return v
	}
	decision, err := e.cfg.ACLResolver.Resolve(ctx, p, ref)
	ok := err == nil && decision.CanRead
	cache[key] = ok
	return ok
}

func (e *Engine) canReadChangeCached(ctx context.Context, p tenancy.Principal, entity, entityID, workspaceID string, cache map[string]bool) bool {
	if p.IsAdmin() {
		return true
	}
	var ref tenancy.ResourceRef
	switch entity {
	case "session":
		ref = tenancy.ResourceRef{WorkspaceID: workspaceID, SessionID: entityID}
	case "project", "member", "acl", "draft":
		if workspaceID == "" {
			return false
		}
		ref = tenancy.ResourceRef{WorkspaceID: workspaceID}
	default:
		if workspaceID == "" {
			return false
		}
		ref = tenancy.ResourceRef{WorkspaceID: workspaceID}
	}
	return e.canReadCached(ctx, p, ref, cache)
}
