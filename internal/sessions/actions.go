package sessions

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/oklog/ulid/v2"

	"github.com/simiooo/kimimi-gateway/internal/locks"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/protocol"
)

// DeleteSessionRequest is the optional body for POST /sessions/{sid}:delete.
type DeleteSessionRequest struct {
	RemoveWorktree *bool `json:"remove_worktree,omitempty"`
	DeleteBranch   *bool `json:"delete_branch,omitempty"`
}

func (s *Service) acquireLease(ctx context.Context, p tenancy.Principal, scope, kind, action string) (*locks.LeaseHandle, error) {
	h, conflict, err := s.locks.AcquireLease(ctx, locks.LeaseRequest{
		Scope:        scope,
		Kind:         kind,
		HolderUserID: p.UserID,
		HolderName:   p.UserID,
		Action:       action,
		TTL:          locks.DefaultLeaseTTL,
	})
	if err != nil {
		return nil, err
	}
	if conflict != nil {
		return nil, &ConflictDetailError{
			Code:   protocol.CodeMutationLocked,
			Status: http.StatusConflict,
			Reason: "MUTATION_LOCKED",
			Msg:    "session is locked by another operation",
			Details: map[string]any{
				"reason":         "MUTATION_LOCKED",
				"scope":          conflict.Scope,
				"kind":           conflict.Kind,
				"holder_user_id": conflict.HolderUserID,
				"holder_name":    conflict.HolderName,
				"action":         conflict.Action,
				"expires_at_ms":  conflict.ExpiresAtMs,
			},
		}
	}
	return h, nil
}

// SessionAction implements POST /sessions/{sid}:archive,:restore,:delete.
func (s *Service) SessionAction(ctx context.Context, p tenancy.Principal, sessionID, action string, deleteReq *DeleteSessionRequest) (*SessionActionData, error) {
	if sessionID == "" {
		return nil, invalidInputf("session_id is required")
	}
	switch action {
	case "archive", "restore", "delete":
	default:
		return nil, invalidInputf("unsupported session action %q", action)
	}
	if _, err := s.authorizeSession(ctx, p, sessionID, allowedWrite); err != nil {
		return nil, err
	}
	lease, err := s.acquireLease(ctx, p, "lifecycle:"+sessionID, locks.SubLifecycle, action)
	if err != nil {
		return nil, err
	}
	defer lease.Release()

	body := map[string]any{}
	if action == "delete" && deleteReq != nil {
		if deleteReq.RemoveWorktree != nil {
			body["remove_worktree"] = *deleteReq.RemoveWorktree
		}
		if deleteReq.DeleteBranch != nil {
			body["delete_branch"] = *deleteReq.DeleteBranch
		}
	}
	path := "/sessions/" + url.PathEscape(sessionID) + ":" + action
	if _, err := s.doUpstream(ctx, http.MethodPost, path, body, nil); err != nil {
		return nil, err
	}
	nowMs := s.nowMs()
	out := &SessionActionData{SessionID: sessionID, Action: action}
	switch action {
	case "archive":
		if err := s.setArchivedByGateway(ctx, sessionID, true, nowMs); err != nil {
			return nil, err
		}
		_ = s.setUpstreamArchived(ctx, sessionID, true, nowMs)
		t := true
		out.Archived = &t
	case "restore":
		if err := s.setArchivedByGateway(ctx, sessionID, false, nowMs); err != nil {
			return nil, err
		}
		_ = s.setUpstreamArchived(ctx, sessionID, false, nowMs)
		f := false
		out.Archived = &f
	case "delete":
		if err := s.deleteSessionLocal(ctx, sessionID); err != nil {
			return nil, err
		}
		t := true
		out.Deleted = &t
		s.locks.ForgetForSession(sessionID)
		if s.hooks.OnAccessChanged != nil {
			s.hooks.OnAccessChanged(sessionID)
		}
		if s.hooks.OnSessionRemoved != nil {
			s.hooks.OnSessionRemoved(sessionID)
		}
	}
	return out, nil
}

// runActionIdempotent executes fn under the session_action_idempotency table
// when idemKey is non-empty, replaying stored responses on retries.
func (s *Service) runActionIdempotent(ctx context.Context, p tenancy.Principal, idemKey, endpoint, requestHash string, fn func(ctx context.Context) ([]byte, error)) ([]byte, error) {
	idemKey = strings.TrimSpace(idemKey)
	if idemKey == "" {
		return fn(ctx)
	}
	owner := newID("act_")
	nowMs := s.nowMs()
	row := actionIdemRow{
		UserID:      p.UserID,
		IdemKey:     idemKey,
		Endpoint:    endpoint,
		RequestHash: requestHash,
		State:       "in_flight",
		OwnerToken:  owner,
		UpdatedAtMs: nowMs,
	}
	inserted, err := s.insertActionRowWithCreated(ctx, row, nowMs)
	if err != nil {
		return nil, err
	}
	if inserted {
		payload, runErr := fn(ctx)
		if runErr != nil {
			_ = s.deleteActionRow(context.Background(), p.UserID, idemKey, owner)
			return nil, runErr
		}
		if err := s.completeActionRow(context.Background(), p.UserID, idemKey, owner, string(payload), s.nowMs()); err != nil {
			return payload, nil
		}
		return payload, nil
	}
	// Existing row: replay done, or wait for the in-flight owner.
	var (
		replayJSON string
		replay     bool
		waitErr    error
	)
	waitErr = s.poll(ctx, s.idempotencyWait, func() (bool, error) {
		cur, ok, gerr := s.getActionRow(ctx, p.UserID, idemKey)
		if gerr != nil {
			return false, gerr
		}
		if !ok {
			return true, errActionRowVanished
		}
		if cur.Endpoint != endpoint || cur.RequestHash != requestHash {
			return true, ErrIdempotencyKeyReused
		}
		if cur.State == "done" {
			replayJSON = cur.ResponseJSON
			replay = true
			return true, nil
		}
		return false, nil
	})
	if errors.Is(waitErr, errActionRowVanished) {
		// Prior owner failed and released the row; retry once by re-entering.
		return s.runActionIdempotent(ctx, p, idemKey, endpoint, requestHash, fn)
	}
	if errors.Is(waitErr, errPollTimeout) {
		return nil, ErrIdempotencyInProgress
	}
	if waitErr != nil {
		return nil, waitErr
	}
	if replay {
		return []byte(replayJSON), nil
	}
	return nil, ErrIdempotencyInProgress
}

var errActionRowVanished = errors.New("sessions: action idempotency row vanished")

func (s *Service) insertActionRowWithCreated(ctx context.Context, r actionIdemRow, nowMs int64) (bool, error) {
	res, err := s.db.ExecContext(ctx,
		`INSERT INTO session_action_idempotency
		     (user_id, idem_key, endpoint, request_hash, state, owner_token, response_json, error_code, error_msg, created_at_ms, updated_at_ms)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT (user_id, idem_key) DO NOTHING`,
		r.UserID, r.IdemKey, r.Endpoint, r.RequestHash, r.State, nullIfEmpty(r.OwnerToken),
		nullIfEmpty(r.ResponseJSON), nullIfZero(r.ErrorCode), nullIfEmpty(r.ErrorMessage), nowMs, nowMs)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

func validPromptID(id string) bool {
	if id == "" || len(id) > 128 {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-' {
			continue
		}
		return false
	}
	return true
}

// Compact implements POST /sessions/{sid}:compact.
func (s *Service) Compact(ctx context.Context, p tenancy.Principal, sessionID string, req CompactRequest, idemKey string) (*CompactData, error) {
	if sessionID == "" {
		return nil, invalidInputf("session_id is required")
	}
	if _, err := s.authorizeSession(ctx, p, sessionID, allowedWrite); err != nil {
		return nil, err
	}
	reqHash := hashJSON(map[string]any{
		"session_id": sessionID, "prompt_id": req.PromptID, "instruction": req.Instruction,
	})
	endpoint := "compact:" + sessionID
	payload, err := s.runActionIdempotent(ctx, p, idemKey, endpoint, reqHash, func(execCtx context.Context) ([]byte, error) {
		lease, lerr := s.acquireLease(execCtx, p, "compact:"+sessionID, locks.SubCompact, "compact")
		if lerr != nil {
			return nil, lerr
		}
		defer lease.Release()
		promptID := strings.TrimSpace(req.PromptID)
		if promptID == "" {
			promptID = ulid.Make().String()
		} else if !validPromptID(promptID) {
			return nil, invalidInputf("invalid prompt_id")
		}
		body := map[string]any{"prompt_id": promptID}
		if strings.TrimSpace(req.Instruction) != "" {
			body["instruction"] = req.Instruction
		}
		resp, uerr := s.doUpstream(execCtx, http.MethodPost, "/sessions/"+url.PathEscape(sessionID)+":compact", body, nil)
		if uerr != nil {
			return nil, uerr
		}
		var up struct {
			AcceptedAs string `json:"accepted_as"`
			PromptID   string `json:"prompt_id"`
		}
		if derr := decodeUpstreamData(resp, &up); derr != nil {
			return nil, derr
		}
		if up.AcceptedAs == "" {
			up.AcceptedAs = "compact"
		}
		if up.PromptID == "" {
			up.PromptID = promptID
		}
		return json.Marshal(CompactData{AcceptedAs: up.AcceptedAs, PromptID: up.PromptID})
	})
	if err != nil {
		return nil, err
	}
	var out CompactData
	if err := json.Unmarshal(payload, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Undo implements POST /sessions/{sid}:undo.
func (s *Service) Undo(ctx context.Context, p tenancy.Principal, sessionID string, req UndoRequest, idemKey string) (*UndoData, error) {
	if sessionID == "" {
		return nil, invalidInputf("session_id is required")
	}
	if strings.TrimSpace(req.TurnID) == "" {
		return nil, invalidInputf("turn_id is required")
	}
	if _, err := s.authorizeSession(ctx, p, sessionID, allowedWrite); err != nil {
		return nil, err
	}
	reqHash := hashJSON(map[string]any{
		"session_id": sessionID, "turn_id": req.TurnID, "expected_turn_ids": req.ExpectedTurnIDs,
	})
	endpoint := "undo:" + sessionID
	keyed := strings.TrimSpace(idemKey) != ""
	payload, err := s.runActionIdempotent(ctx, p, idemKey, endpoint, reqHash, func(execCtx context.Context) ([]byte, error) {
		lease, lerr := s.acquireLease(execCtx, p, "history:"+sessionID, locks.SubHistory, "undo")
		if lerr != nil {
			return nil, lerr
		}
		defer lease.Release()
		if req.ExpectedTurnIDs != nil {
			turns, terr := s.fetchTurnsAll(execCtx, sessionID, "main")
			if terr != nil {
				return nil, terr
			}
			latest := make([]string, 0, len(turns))
			for _, t := range turns {
				latest = append(latest, stringField(t, "turn_id"))
			}
			if !stringSlicesEqual(req.ExpectedTurnIDs, latest) {
				return nil, &TurnConflictError{
					ExpectedTurnIDs: req.ExpectedTurnIDs,
					LatestTurnIDs:   latest,
					Turns:           turns,
				}
			}
		}
		resp, uerr := s.doUpstream(execCtx, http.MethodPost, "/sessions/"+url.PathEscape(sessionID)+":undo",
			map[string]any{"turn_id": req.TurnID}, nil)
		if uerr != nil {
			if isUpstreamCode(uerr, protocol.CodeTurnNotFound) && keyed {
				// Idempotent replay convergence: the turn is already gone.
				return json.Marshal(UndoData{RemovedTurnIDs: []string{}, Trimmed: false})
			}
			return nil, uerr
		}
		var up struct {
			RemovedTurnIDs []string `json:"removed_turn_ids"`
		}
		if derr := decodeUpstreamData(resp, &up); derr != nil {
			return nil, derr
		}
		if up.RemovedTurnIDs == nil {
			up.RemovedTurnIDs = []string{}
		}
		return json.Marshal(UndoData{RemovedTurnIDs: up.RemovedTurnIDs, Trimmed: len(up.RemovedTurnIDs) > 0})
	})
	if err != nil {
		return nil, err
	}
	var out UndoData
	if err := json.Unmarshal(payload, &out); err != nil {
		return nil, err
	}
	if out.RemovedTurnIDs == nil {
		out.RemovedTurnIDs = []string{}
	}
	return &out, nil
}

func stringSlicesEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// Takeover implements POST /sessions/{sid}:takeover.
func (s *Service) Takeover(ctx context.Context, p tenancy.Principal, sessionID string, req TakeoverRequest) (*TakeoverData, error) {
	if sessionID == "" {
		return nil, invalidInputf("session_id is required")
	}
	mode := strings.TrimSpace(req.Mode)
	if mode == "" {
		mode = "graceful"
	}
	switch mode {
	case "graceful", "kill_background", "cancel":
	default:
		return nil, invalidInputf("invalid takeover mode")
	}
	if _, err := s.authorizeSession(ctx, p, sessionID, allowedWrite); err != nil {
		return nil, err
	}
	lease, err := s.acquireLease(ctx, p, "lifecycle:"+sessionID, locks.SubLifecycle, "takeover")
	if err != nil {
		return nil, err
	}
	defer lease.Release()
	body := map[string]any{"mode": mode}
	if strings.TrimSpace(req.RequestID) != "" {
		body["request_id"] = req.RequestID
	}
	resp, err := s.doUpstream(ctx, http.MethodPost, "/sessions/"+url.PathEscape(sessionID)+":takeover", body, nil)
	if err != nil {
		return nil, err
	}
	var up struct {
		TakenOver bool   `json:"taken_over"`
		Status    string `json:"status"`
	}
	if derr := decodeUpstreamData(resp, &up); derr != nil {
		return nil, derr
	}
	status := up.Status
	if status == "" {
		if up.TakenOver {
			status = "accepted"
		} else {
			status = "declined"
		}
	}
	return &TakeoverData{SessionID: sessionID, Status: status, RequestID: req.RequestID}, nil
}

// Btw implements POST /sessions/{sid}:btw with idempotent side-chat bindings.
func (s *Service) Btw(ctx context.Context, p tenancy.Principal, sessionID string, req BtwRequest, idemKey string) (*BtwData, error) {
	if sessionID == "" {
		return nil, invalidInputf("session_id is required")
	}
	if _, err := s.authorizeSession(ctx, p, sessionID, allowedWrite); err != nil {
		return nil, err
	}
	clientReqID := strings.TrimSpace(req.ClientRequestID)
	if clientReqID == "" && strings.TrimSpace(idemKey) != "" {
		clientReqID = "idem:" + strings.TrimSpace(idemKey)
	}
	if clientReqID == "" {
		clientReqID = newID("btw_")
	}
	userID := p.UserID
	isLeader := false
	nowMs := s.nowMs()
	for attempt := 0; attempt < 8; attempt++ {
		cur, found, err := s.getSideChat(ctx, userID, sessionID, clientReqID)
		if err != nil {
			return nil, err
		}
		if found {
			switch cur.State {
			case "ready":
				var data BtwData
				if cur.ResponseJSON != "" {
					if derr := json.Unmarshal([]byte(cur.ResponseJSON), &data); derr != nil {
						return nil, derr
					}
				}
				if data.AgentID == "" {
					data.AgentID = cur.AgentID
				}
				if data.SessionID == "" {
					data.SessionID = sessionID
				}
				return &data, nil
			case "failed":
				won, werr := s.casSideChatRetry(ctx, userID, sessionID, clientReqID, nowMs)
				if werr != nil {
					return nil, werr
				}
				if won {
					isLeader = true
				} else {
					continue
				}
			default:
				isLeader = false
			}
			if isLeader {
				break
			}
			break
		}
		inserted, ierr := s.insertSideChat(ctx, sideChatRow{
			UserID:          userID,
			SessionID:       sessionID,
			ClientRequestID: clientReqID,
			State:           "creating",
			Title:           req.Title,
		}, nowMs)
		if ierr != nil {
			return nil, ierr
		}
		if inserted {
			isLeader = true
			break
		}
	}
	if isLeader {
		title := req.Title
		started := s.goBackground(func() {
			s.runBtwBinding(userID, sessionID, clientReqID, title, p)
		})
		if !started {
			return nil, errors.New("sessions: service closed")
		}
	}
	var out *BtwData
	var waitErr error
	waitErr = s.poll(ctx, s.createSyncWait, func() (bool, error) {
		cur, ok, gerr := s.getSideChat(ctx, userID, sessionID, clientReqID)
		if gerr != nil {
			return false, gerr
		}
		if !ok {
			return false, nil
		}
		switch cur.State {
		case "ready":
			var data BtwData
			if cur.ResponseJSON != "" {
				if derr := json.Unmarshal([]byte(cur.ResponseJSON), &data); derr != nil {
					return false, derr
				}
			}
			if data.AgentID == "" {
				data.AgentID = cur.AgentID
			}
			if data.SessionID == "" {
				data.SessionID = sessionID
			}
			out = &data
			return true, nil
		case "failed":
			return true, &UpstreamError{Code: cur.ErrorCode, Msg: cur.ErrorMessage}
		default:
			return false, nil
		}
	})
	if errors.Is(waitErr, errPollTimeout) {
		return nil, ErrIdempotencyInProgress
	}
	if waitErr != nil {
		return nil, waitErr
	}
	if out == nil {
		return nil, ErrIdempotencyInProgress
	}
	return out, nil
}

func (s *Service) runBtwBinding(userID, sessionID, clientReqID, title string, p tenancy.Principal) {
	ctx, cancel := context.WithTimeout(s.bgCtx, 2*time.Minute)
	defer cancel()
	fail := func(err error) {
		if s.bgCtx.Err() != nil {
			return
		}
		code := upstreamCodeOf(err)
		_ = s.markSideChatFailed(context.Background(), userID, sessionID, clientReqID, code, err.Error(), s.nowMs())
	}
	resp, err := s.doUpstream(ctx, http.MethodPost, "/sessions/"+url.PathEscape(sessionID)+":btw", map[string]any{}, nil)
	if err != nil {
		fail(err)
		return
	}
	var up struct {
		AgentID string `json:"agent_id"`
	}
	if err := decodeUpstreamData(resp, &up); err != nil || strings.TrimSpace(up.AgentID) == "" {
		if err == nil {
			err = errors.New("sessions: upstream btw returned no agent_id")
		}
		fail(err)
		return
	}
	data := BtwData{AgentID: up.AgentID, SessionID: sessionID}
	raw, merr := json.Marshal(data)
	if merr != nil {
		fail(merr)
		return
	}
	if s.hooks.OnSideChatAdded != nil {
		s.hooks.OnSideChatAdded(sessionID, up.AgentID, title, p.UserID)
	}
	_ = s.markSideChatReady(context.Background(), userID, sessionID, clientReqID, up.AgentID, string(raw), s.nowMs())
}

// CloseAgent implements POST /sessions/{sid}/agents/{aid}:close.
func (s *Service) CloseAgent(ctx context.Context, p tenancy.Principal, sessionID, agentID string) error {
	if sessionID == "" {
		return invalidInputf("session_id is required")
	}
	if strings.TrimSpace(agentID) == "" {
		return invalidInputf("agent_id is required")
	}
	if _, err := s.authorizeSession(ctx, p, sessionID, allowedWrite); err != nil {
		return err
	}
	path := "/sessions/" + url.PathEscape(sessionID) + "/agents/" + url.PathEscape(agentID) + ":close"
	_, err := s.doUpstream(ctx, http.MethodPost, path, map[string]any{}, nil)
	return err
}
