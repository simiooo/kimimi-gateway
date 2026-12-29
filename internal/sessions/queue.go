package sessions

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/simiooo/kimimi-gateway/internal/locks"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/protocol"
)

// LCSLength returns the length of the longest common subsequence of a and b.
func LCSLength(a, b []string) int {
	n, m := len(a), len(b)
	prev := make([]int, m+1)
	cur := make([]int, m+1)
	for i := 0; i < n; i++ {
		for j := 0; j < m; j++ {
			if a[i] == b[j] {
				cur[j+1] = prev[j] + 1
			} else if prev[j+1] >= cur[j] {
				cur[j+1] = prev[j+1]
			} else {
				cur[j+1] = cur[j]
			}
		}
		prev, cur = cur, prev
		for j := range cur {
			cur[j] = 0
		}
	}
	return prev[m]
}

// QueueMovesForReorder computes the minimal move sequence (n - |LCS| moves)
// that transforms current into target. Moves are returned in execution order;
// each move's BeforePromptID is empty when the prompt moves to the tail.
func QueueMovesForReorder(current, target []string) []QueueMoveOp {
	if len(target) == 0 {
		return nil
	}
	n, m := len(current), len(target)
	dp := make([][]int, n+1)
	for i := range dp {
		dp[i] = make([]int, m+1)
	}
	for i := n - 1; i >= 0; i-- {
		for j := m - 1; j >= 0; j-- {
			if current[i] == target[j] {
				dp[i][j] = dp[i+1][j+1] + 1
			} else if dp[i+1][j] >= dp[i][j+1] {
				dp[i][j] = dp[i+1][j]
			} else {
				dp[i][j] = dp[i][j+1]
			}
		}
	}
	keep := make(map[string]bool, dp[0][0])
	i, j := 0, 0
	for i < n && j < m {
		if current[i] == target[j] {
			keep[current[i]] = true
			i++
			j++
		} else if dp[i+1][j] >= dp[i][j+1] {
			i++
		} else {
			j++
		}
	}
	var moves []QueueMoveOp
	anchor := ""
	for idx := m - 1; idx >= 0; idx-- {
		id := target[idx]
		if keep[id] {
			anchor = id
			continue
		}
		moves = append(moves, QueueMoveOp{PromptID: id, BeforePromptID: anchor})
		anchor = id
	}
	return moves
}

type promptQueue struct {
	items []map[string]any
	ids   []string
}

func (s *Service) fetchPromptQueue(ctx context.Context, sessionID, agentID string) (*promptQueue, error) {
	if agentID == "" {
		agentID = "main"
	}
	path := "/sessions/" + url.PathEscape(sessionID) + "/prompts"
	if agentID != "main" {
		path += "?agent_id=" + url.QueryEscape(agentID)
	}
	resp, err := s.doUpstream(ctx, http.MethodGet, path, nil, nil)
	if err != nil {
		return nil, err
	}
	var payload struct {
		Active map[string]any   `json:"active"`
		Queued []map[string]any `json:"queued"`
	}
	if err := decodeUpstreamData(resp, &payload); err != nil {
		return nil, err
	}
	out := &promptQueue{items: make([]map[string]any, 0, len(payload.Queued)), ids: make([]string, 0, len(payload.Queued))}
	for _, q := range payload.Queued {
		pid := stringField(q, "prompt_id")
		if pid == "" {
			continue
		}
		input := cloneMap(q)
		if md := mapField(q, "metadata"); md != nil {
			if _, ok := input["client_metadata"]; !ok {
				input["client_metadata"] = md
			}
		}
		if _, ok := input["prompt_id"]; !ok {
			input["prompt_id"] = pid
		}
		out.items = append(out.items, input)
		out.ids = append(out.ids, pid)
	}
	return out, nil
}

func (s *Service) makeQueueSnapshot(sessionID, agentID string, q *promptQueue, rev uint64, userID string) AgentQueueSnapshot {
	inputs := []map[string]any{}
	if q != nil {
		inputs = q.items
		if inputs == nil {
			inputs = []map[string]any{}
		}
	}
	snap := AgentQueueSnapshot{
		SessionID: sessionID,
		AgentID:   agentID,
		Inputs:    inputs,
		QueueRev:  int64(rev),
	}
	if userID != "" {
		snap.ReorderedBy = map[string]any{"user_id": userID}
	}
	return snap
}

func (s *Service) acquireSingleFlightWait(ctx context.Context, key string, ttl time.Duration) (func(), error) {
	for {
		if rel, ok := s.locks.TryAcquireSingleFlight(key, ttl); ok {
			return rel, nil
		}
		timer := time.NewTimer(s.pollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

func (s *Service) executeQueueMoves(ctx context.Context, sessionID, agentID string, moves []QueueMoveOp) ([]QueueMoveOp, bool, error) {
	executed := make([]QueueMoveOp, 0, len(moves))
	for _, mv := range moves {
		body := map[string]any{}
		if mv.BeforePromptID != "" {
			body["before_prompt_id"] = mv.BeforePromptID
		}
		path := "/sessions/" + url.PathEscape(sessionID) + "/agents/" + url.PathEscape(agentID) +
			"/queue/" + url.PathEscape(mv.PromptID) + ":move"
		if _, err := s.doUpstream(ctx, http.MethodPost, path, body, nil); err != nil {
			if isUpstreamCode(err, protocol.CodePromptNotFound) {
				return executed, true, nil
			}
			return executed, false, err
		}
		executed = append(executed, mv)
	}
	return executed, false, nil
}

// QueueOrder implements POST /sessions/{sid}/agents/{aid}/queue:order.
func (s *Service) QueueOrder(ctx context.Context, p tenancy.Principal, sessionID, agentID string, req QueueOrderRequest) (*QueueOrderData, error) {
	if sessionID == "" || agentID == "" {
		return nil, invalidInputf("session_id and agent_id are required")
	}
	mode := strings.TrimSpace(req.Mode)
	if mode != "relative" && mode != "reorder" {
		return nil, invalidInputf("mode must be relative or reorder")
	}
	if mode == "relative" && strings.TrimSpace(req.PromptID) == "" {
		return nil, invalidInputf("prompt_id is required for relative mode")
	}
	if _, err := s.authorizeSession(ctx, p, sessionID, allowedWrite); err != nil {
		return nil, err
	}
	rel, err := s.acquireSingleFlightWait(ctx, "queue_order:"+sessionID, 10*time.Second)
	if err != nil {
		return nil, err
	}
	defer rel()

	q, err := s.fetchPromptQueue(ctx, sessionID, agentID)
	if err != nil {
		return nil, err
	}
	curRev, match := s.locks.CompareQueueRev(sessionID, agentID, uint64(req.BaseQueueRev))
	if !match && req.BaseQueueRev > int64(curRev) {
		snap := s.makeQueueSnapshot(sessionID, agentID, q, curRev, p.UserID)
		return nil, &ConflictDetailError{
			Code:   protocol.CodeQueueVersionConflict,
			Status: http.StatusConflict,
			Reason: "QUEUE_VERSION_CONFLICT",
			Msg:    "queue version conflict",
			Details: map[string]any{
				"reason":       "QUEUE_VERSION_CONFLICT",
				"latest_queue": snap,
			},
		}
	}
	mergedWithConcurrent := !match && req.BaseQueueRev < int64(curRev)

	currentSet := make(map[string]bool, len(q.ids))
	for _, id := range q.ids {
		currentSet[id] = true
	}

	var target []string
	var skipped []string
	var plannedMoves []QueueMoveOp
	applied := true
	reason := ""

	if mode == "relative" {
		promptID := req.PromptID
		before := req.BeforePromptID
		if !currentSet[promptID] {
			applied = false
			reason = "prompt_started_or_gone"
			skipped = append(skipped, promptID)
		} else if before != "" && before != promptID && !currentSet[before] {
			applied = false
			reason = "prompt_started_or_gone"
			skipped = append(skipped, before)
		} else {
			// Build target order and check whether a move is needed.
			rest := make([]string, 0, len(q.ids)-1)
			for _, id := range q.ids {
				if id != promptID {
					rest = append(rest, id)
				}
			}
			if before == "" || before == promptID {
				target = append(rest, promptID)
				if len(q.ids) == 0 || q.ids[len(q.ids)-1] != promptID {
					plannedMoves = []QueueMoveOp{{PromptID: promptID, BeforePromptID: ""}}
				}
			} else {
				idx := -1
				for i, id := range rest {
					if id == before {
						idx = i
						break
					}
				}
				if idx < 0 {
					applied = false
					reason = "prompt_started_or_gone"
					skipped = append(skipped, before)
				} else {
					target = append(append(append([]string{}, rest[:idx]...), promptID), rest[idx:]...)
					curIdx := indexOf(q.ids, promptID)
					alreadyBefore := curIdx >= 0 && curIdx+1 < len(q.ids) && q.ids[curIdx+1] == before
					if !alreadyBefore {
						plannedMoves = []QueueMoveOp{{PromptID: promptID, BeforePromptID: before}}
					}
				}
			}
		}
	} else {
		ordered := req.OrderedPromptIDs
		seen := map[string]bool{}
		for _, id := range ordered {
			if !currentSet[id] {
				skipped = append(skipped, id)
				continue
			}
			if seen[id] {
				continue
			}
			seen[id] = true
			target = append(target, id)
		}
		if len(ordered) > 0 && len(target) == 0 {
			applied = false
			reason = "prompt_started_or_gone"
		} else {
			for _, id := range q.ids {
				if !seen[id] {
					target = append(target, id)
				}
			}
			plannedMoves = QueueMovesForReorder(q.ids, target)
		}
	}

	var executed []QueueMoveOp
	gone := false
	if applied && len(plannedMoves) > 0 {
		executed, gone, err = s.executeQueueMoves(ctx, sessionID, agentID, plannedMoves)
		if err != nil {
			return nil, err
		}
		if gone {
			applied = false
			reason = "prompt_started_or_gone"
		}
	}

	latest, lerr := s.fetchPromptQueue(ctx, sessionID, agentID)
	if lerr != nil {
		latest = q
	}
	if len(latest.ids) != len(target) && applied {
		mergedWithConcurrent = true
	}
	newRev := s.locks.BumpQueueRev(sessionID, agentID)
	snap := s.makeQueueSnapshot(sessionID, agentID, latest, newRev, p.UserID)

	out := &QueueOrderData{
		Applied:              applied,
		Reason:               reason,
		MovedCount:           len(executed),
		MergedWithConcurrent: mergedWithConcurrent,
		Queue:                snap,
	}
	if len(executed) > 0 {
		out.Moves = executed
	}
	if len(skipped) > 0 {
		out.SkippedPromptIDs = skipped
	}
	return out, nil
}

func indexOf(list []string, target string) int {
	for i, v := range list {
		if v == target {
			return i
		}
	}
	return -1
}

// QueueMove implements POST /sessions/{sid}/agents/{aid}/queue/{prompt_id}:move.
func (s *Service) QueueMove(ctx context.Context, p tenancy.Principal, sessionID, agentID, promptID string, req QueueMoveRequest) (*QueueOrderData, error) {
	if sessionID == "" || agentID == "" || promptID == "" {
		return nil, invalidInputf("session_id, agent_id and prompt_id are required")
	}
	if _, err := s.authorizeSession(ctx, p, sessionID, allowedWrite); err != nil {
		return nil, err
	}
	rel, err := s.acquireSingleFlightWait(ctx, "queue_order:"+sessionID, 10*time.Second)
	if err != nil {
		return nil, err
	}
	defer rel()
	body := map[string]any{}
	if strings.TrimSpace(req.BeforePromptID) != "" {
		if req.BeforePromptID == promptID {
			return nil, invalidInputf("before_prompt_id must differ from prompt_id")
		}
		body["before_prompt_id"] = req.BeforePromptID
	}
	path := "/sessions/" + url.PathEscape(sessionID) + "/agents/" + url.PathEscape(agentID) +
		"/queue/" + url.PathEscape(promptID) + ":move"
	if _, err := s.doUpstream(ctx, http.MethodPost, path, body, nil); err != nil {
		return nil, err
	}
	latest, lerr := s.fetchPromptQueue(ctx, sessionID, agentID)
	if lerr != nil {
		latest = &promptQueue{}
	}
	newRev := s.locks.BumpQueueRev(sessionID, agentID)
	snap := s.makeQueueSnapshot(sessionID, agentID, latest, newRev, p.UserID)
	mv := QueueMoveOp{PromptID: promptID, BeforePromptID: req.BeforePromptID}
	return &QueueOrderData{
		Applied:    true,
		MovedCount: 1,
		Moves:      []QueueMoveOp{mv},
		Queue:      snap,
	}, nil
}

// QueueAbort implements POST /sessions/{sid}/agents/{aid}/queue/{prompt_id}:abort.
func (s *Service) QueueAbort(ctx context.Context, p tenancy.Principal, sessionID, agentID, promptID string) (*QueueAbortData, error) {
	if sessionID == "" || agentID == "" || promptID == "" {
		return nil, invalidInputf("session_id, agent_id and prompt_id are required")
	}
	if _, err := s.authorizeSession(ctx, p, sessionID, allowedWrite); err != nil {
		return nil, err
	}
	path := "/sessions/" + url.PathEscape(sessionID) + "/agents/" + url.PathEscape(agentID) +
		"/queue/" + url.PathEscape(promptID) + ":abort"
	resp, err := s.doUpstream(ctx, http.MethodPost, path, map[string]any{}, nil)
	if err != nil {
		return nil, err
	}
	aborted := true
	var up struct {
		Aborted *bool `json:"aborted"`
	}
	if derr := decodeUpstreamData(resp, &up); derr == nil && up.Aborted != nil {
		aborted = *up.Aborted
	}
	out := &QueueAbortData{PromptID: promptID, Aborted: aborted}
	if latest, lerr := s.fetchPromptQueue(ctx, sessionID, agentID); lerr == nil {
		newRev := s.locks.BumpQueueRev(sessionID, agentID)
		snap := s.makeQueueSnapshot(sessionID, agentID, latest, newRev, p.UserID)
		out.Queue = &snap
	}
	return out, nil
}

var gatewayPrivateSteerFields = []string{"mode", "base_queue_rev", "payload_source"}

func sanitizeSteerBody(in map[string]any) map[string]any {
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = v
	}
	for _, k := range gatewayPrivateSteerFields {
		delete(out, k)
	}
	return out
}

func steerAgentIDFromBody(body map[string]any) string {
	if body != nil {
		if v, ok := body["agent_id"].(string); ok && strings.TrimSpace(v) != "" {
			return v
		}
	}
	return "main"
}

// Steer proxies a steer request upstream behind a per-(session,agent)
// single-flight lock. direct=false targets /prompts::steer (prompt_ids);
// direct=true targets /steer (direct steer message).
func (s *Service) Steer(ctx context.Context, p tenancy.Principal, sessionID string, body map[string]any, direct bool) (json.RawMessage, error) {
	if sessionID == "" {
		return nil, invalidInputf("session_id is required")
	}
	if _, err := s.authorizeSession(ctx, p, sessionID, allowedWrite); err != nil {
		return nil, err
	}
	agentID := steerAgentIDFromBody(body)
	rel, ok := s.locks.TryAcquireSingleFlight("steer:"+sessionID+":"+agentID, locks.DefaultSingleFlightTTL)
	if !ok {
		return nil, &ConflictDetailError{
			Code:   protocol.CodeMutationLocked,
			Status: http.StatusConflict,
			Reason: "MUTATION_LOCKED",
			Msg:    "steer already in progress",
			Details: map[string]any{
				"reason": "STEER_IN_PROGRESS",
				"action": "steer",
			},
		}
	}
	defer rel()
	clean := sanitizeSteerBody(body)
	path := "/sessions/" + url.PathEscape(sessionID) + "/prompts::steer"
	if direct {
		path = "/sessions/" + url.PathEscape(sessionID) + "/steer"
	}
	resp, err := s.doUpstream(ctx, http.MethodPost, path, clean, nil)
	if err != nil {
		return nil, err
	}
	if len(resp.Data) == 0 {
		return json.RawMessage(`{}`), nil
	}
	return resp.Data, nil
}
