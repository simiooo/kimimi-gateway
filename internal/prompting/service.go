package prompting

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"database/sql"

	"github.com/riverqueue/river"
	"github.com/simiooo/kimimi-gateway/internal/collab"
	"github.com/simiooo/kimimi-gateway/internal/delivery"
	"github.com/simiooo/kimimi-gateway/internal/jobs"
	"github.com/simiooo/kimimi-gateway/internal/locks"
	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/internal/upstream"
	"github.com/simiooo/kimimi-gateway/protocol"
	"github.com/uptrace/bun"
)

type DoerFunc func(ctx context.Context, method, path string, body []byte, extraHeaders map[string]string) (*upstream.UpstreamResponse, error)

type SessionACLResolver interface {
	Resolve(ctx context.Context, p tenancy.Principal, ref tenancy.ResourceRef) (tenancy.Decision, error)
}

type RoomCommitter interface {
	CommitSend(ctx context.Context, input collab.CommitInput) (*collab.CommitResult, error)
}

// Canceler matches *delivery.Orchestrator RequestCancel + SweepExpiredIntents.
type Canceler interface {
	RequestCancel(ctx context.Context, promptID string) (delivery.CancelResult, error)
	SweepExpiredIntents(ctx context.Context, batchLimit int) (int, error)
}

type Config struct {
	DB              *bun.DB
	River           *river.Client[*sql.Tx] // optional for lane advance on withdraw
	Rooms           RoomCommitter
	Locks           *locks.Manager
	Doer            DoerFunc
	Resolver        SessionACLResolver
	Canceler        Canceler
	Compensator     delivery.DraftCompensator // fallback compensation for non-Orchestrator paths
	FastPathTimeout time.Duration             // default 6s
	IntentTTLMs     int64                     // default 30m
	PollInterval    time.Duration             // default 40ms
	// CanSendExtra optional extra gate (e.g. sessions preparing_fork / archived check).
	CanSendExtra func(ctx context.Context, p tenancy.Principal, sessionID string) (bool, string, error)
	// ExecuteBuiltinAction optional override for non-compact builtin actions.
	ExecuteBuiltinAction func(ctx context.Context, sessionID, agentID, action, arg, promptID string) (map[string]any, error)
	// AttachmentResolver for consume_room attachment file_id resolution (attachments.Service).
	AttachmentResolver collab.AttachmentResolver
	// RoomKeyOverride optional custom room key derivation (validated for personal ownership).
	RoomKeyFor func(userID, scopeKey, mode string) string
	// Event hooks for WS broadcast / auto-recovery bookkeeping (called non-blockingly by caller goroutine).
	OnUserPrompt         func(sessionID string)
	OnUserHalted         func(sessionID string)
	OnDeliveryNotice     func(sessionID string, payload map[string]any) // prompt_delivery / stop.completed / draft.expired_restored / gateway.notice
	OnLanesRecover       func(ctx context.Context) error
	SweepInterval        time.Duration // default 20s
	WithdrawStuckAfterMs int64         // default 15000ms
}

// Service orchestrates Gateway prompt commit, unified stop, outbox withdraw and sweeper.
type Service struct {
	cfg Config
}

func NewService(cfg Config) (*Service, error) {
	if cfg.DB == nil {
		return nil, errors.New("prompting: DB is required")
	}
	if cfg.Rooms == nil {
		return nil, errors.New("prompting: Rooms is required")
	}
	if cfg.Doer == nil {
		return nil, errors.New("prompting: Doer is required")
	}
	if cfg.Resolver == nil {
		return nil, errors.New("prompting: Resolver is required")
	}
	if cfg.FastPathTimeout <= 0 {
		cfg.FastPathTimeout = 6 * time.Second
	}
	if cfg.IntentTTLMs <= 0 {
		cfg.IntentTTLMs = collab.DefaultIntentTTLMs
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 40 * time.Millisecond
	}
	if cfg.SweepInterval <= 0 {
		cfg.SweepInterval = 20 * time.Second
	}
	if cfg.WithdrawStuckAfterMs <= 0 {
		cfg.WithdrawStuckAfterMs = 15000
	}
	return &Service{cfg: cfg}, nil
}

type ServiceError struct {
	HTTPStatus int
	Code       int
	Msg        string
	Details    map[string]any
}

func (e *ServiceError) Error() string { return e.Msg }

var promptIDRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

type CommitRequest struct {
	PromptID        string             `json:"prompt_id"`
	PayloadSource   string             `json:"payload_source"`
	AgentID         string             `json:"agent_id"`
	ClientYJSUpdate string             `json:"client_yjs_update"`
	Content         []map[string]any   `json:"content"`
	Skills          []collab.SkillItem `json:"skills"`
	Delivery        string             `json:"delivery"`
	Metadata        map[string]any     `json:"metadata"`
	RoomMode        string             `json:"room_mode"` // optional "personal" (default) | "shared"
	RoomKey         string             `json:"room_key"`  // optional explicit room key (ownership-checked)
	ScopeKey        string             `json:"scope_key"` // optional override for new-session draft scope n:...
	IntentTTLMs     int64              `json:"intent_ttl_ms"`
}

func scopeKeyForSession(sessionID, agentID string) string {
	return fmt.Sprintf("s:%s:a:%s", sessionID, agentID)
}

func defaultRoomKey(userID, scopeKey, mode string) string {
	if mode == "shared" {
		return "shared:" + scopeKey
	}
	return fmt.Sprintf("personal:%s:%s", userID, scopeKey)
}

func (s *Service) checkWrite(ctx context.Context, p tenancy.Principal, sessionID string) error {
	if sessionID == "" {
		return &ServiceError{HTTPStatus: 400, Code: protocol.CodeValidationFailed, Msg: "session_id is required"}
	}
	d, err := s.cfg.Resolver.Resolve(ctx, p, tenancy.ResourceRef{SessionID: sessionID})
	if err != nil {
		return err
	}
	if !d.CanWrite {
		return &ServiceError{HTTPStatus: 403, Code: protocol.CodeTenantForbidden, Msg: "session write permission required", Details: map[string]any{"reason": "TENANT_FORBIDDEN"}}
	}
	if s.cfg.CanSendExtra != nil {
		ok, reason, err := s.cfg.CanSendExtra(ctx, p, sessionID)
		if err != nil {
			return err
		}
		if !ok {
			return &ServiceError{HTTPStatus: 409, Code: protocol.CodeSessionBusy, Msg: "session cannot accept prompts right now: " + reason, Details: map[string]any{"reason": reason}}
		}
	}
	return nil
}

func (s *Service) resolveRoomKey(userID, sessionID, agentID, scopeOverride, mode, explicitKey string) (string, string, error) {
	scopeKey := strings.TrimSpace(scopeOverride)
	if scopeKey == "" {
		scopeKey = scopeKeyForSession(sessionID, agentID)
	}
	if explicitKey != "" {
		personalPrefix := "personal:" + userID + ":"
		if strings.HasPrefix(explicitKey, "personal:") {
			if !strings.HasPrefix(explicitKey, personalPrefix) {
				return "", "", &ServiceError{HTTPStatus: 403, Code: protocol.CodeTenantForbidden, Msg: "cannot target another user's personal draft room", Details: map[string]any{"reason": "ROOM_KEY_FORBIDDEN"}}
			}
			return explicitKey, strings.TrimPrefix(explicitKey, personalPrefix), nil
		}
		if strings.HasPrefix(explicitKey, "shared:") {
			return explicitKey, strings.TrimPrefix(explicitKey, "shared:"), nil
		}
		return "", "", &ServiceError{HTTPStatus: 400, Code: protocol.CodeValidationFailed, Msg: "invalid room_key namespace"}
	}
	rkFn := s.cfg.RoomKeyFor
	if rkFn == nil {
		rkFn = defaultRoomKey
	}
	return rkFn(userID, scopeKey, mode), scopeKey, nil
}

// CommitPrompt handles POST /api/v1/sessions/{sid}/prompts:commit.
// Returns (httpStatus, dataMap, *ServiceError).
func (s *Service) CommitPrompt(ctx context.Context, p tenancy.Principal, sessionID string, rawBody []byte) (int, map[string]any, error) {
	var req CommitRequest
	if err := json.Unmarshal(rawBody, &req); err != nil {
		return 0, nil, &ServiceError{HTTPStatus: 400, Code: protocol.CodeValidationFailed, Msg: "invalid JSON body"}
	}
	req.PromptID = strings.TrimSpace(req.PromptID)
	if !promptIDRe.MatchString(req.PromptID) {
		return 0, nil, &ServiceError{HTTPStatus: 400, Code: protocol.CodeValidationFailed, Msg: "prompt_id must match ^[A-Za-z0-9_-]{1,128}$"}
	}
	if req.AgentID == "" {
		req.AgentID = collab.DefaultAgentID
	}
	if req.PayloadSource == "" {
		req.PayloadSource = collab.PayloadSourceConsumeRoom
	}
	if req.PayloadSource != collab.PayloadSourceConsumeRoom && req.PayloadSource != collab.PayloadSourceFixedPayload {
		return 0, nil, &ServiceError{HTTPStatus: 400, Code: protocol.CodeValidationFailed, Msg: "payload_source must be consume_room or fixed_payload"}
	}
	if req.Delivery != "" && req.Delivery != "queue" && req.Delivery != "steer" {
		return 0, nil, &ServiceError{HTTPStatus: 400, Code: protocol.CodeValidationFailed, Msg: "delivery must be queue or steer"}
	}
	if err := s.checkWrite(ctx, p, sessionID); err != nil {
		return 0, nil, err
	}
	roomKey, _, err := s.resolveRoomKey(p.UserID, sessionID, req.AgentID, req.ScopeKey, req.RoomMode, req.RoomKey)
	if err != nil {
		return 0, nil, err
	}
	var clientUpdate []byte
	if req.ClientYJSUpdate != "" {
		clientUpdate, err = base64.StdEncoding.DecodeString(req.ClientYJSUpdate)
		if err != nil {
			// Also accept unpadded RawStdEncoding for robustness.
			clientUpdate, err = base64.RawStdEncoding.DecodeString(req.ClientYJSUpdate)
		}
		if err != nil {
			return 0, nil, &ServiceError{HTTPStatus: 400, Code: protocol.CodeValidationFailed, Msg: "client_yjs_update must be valid base64"}
		}
	}

	res, err := s.cfg.Rooms.CommitSend(ctx, collab.CommitInput{
		RoomKey:            roomKey,
		PromptID:           req.PromptID,
		UserID:             p.UserID,
		SessionID:          sessionID,
		AgentID:            req.AgentID,
		PayloadSource:      req.PayloadSource,
		ClientYjsUpdate:    clientUpdate,
		FixedContent:       req.Content,
		FixedSkills:        req.Skills,
		Delivery:           req.Delivery,
		IntentTTLMs:        req.IntentTTLMs,
		AttachmentResolver: s.cfg.AttachmentResolver,
	})
	if err != nil {
		return 0, nil, mapCommitError(err)
	}

	updatedDoc := ""
	if len(res.FullDocState) > 0 {
		updatedDoc = base64.StdEncoding.EncodeToString(res.FullDocState)
	}

	if res.Kind == collab.PromptKindBuiltinAction {
		actionRes, berr := s.executeBuiltin(ctx, sessionID, req.AgentID, res.Action, res.ActionArg, req.PromptID)
		if berr != nil {
			return 0, nil, berr
		}
		if !res.Idempotent && s.cfg.OnUserPrompt != nil {
			safeCall(func() { s.cfg.OnUserPrompt(sessionID) })
		}
		out := map[string]any{
			"state":             "submitted",
			"prompt_id":         req.PromptID,
			"kind":              res.Kind,
			"action":            res.Action,
			"action_result":     actionRes,
			"updated_doc_state": updatedDoc,
		}
		if res.Action == "compact" {
			out["accepted_as"] = "compact"
		}
		return http.StatusOK, out, nil
	}

	if !res.Idempotent && s.cfg.OnUserPrompt != nil {
		safeCall(func() { s.cfg.OnUserPrompt(sessionID) })
	}

	// Fast-path wait up to FastPathTimeout for terminal outbox state.
	deadline := time.Now().Add(s.cfg.FastPathTimeout)
	for {
		row, gerr := store.GetOutbox(ctx, s.cfg.DB, req.PromptID)
		if gerr != nil {
			if errors.Is(gerr, store.ErrOutboxNotFound) {
				return http.StatusAccepted, map[string]any{
					"state": "dispatching", "prompt_id": req.PromptID, "job_id": jobIDFor(ctx, s, sessionID, req.AgentID),
					"delivery_state": "pending", "body_rev": 1, "updated_doc_state": updatedDoc,
				}, nil
			}
			return 0, nil, &ServiceError{HTTPStatus: 500, Code: 50001, Msg: "failed to read outbox state"}
		}
		switch row.DeliveryState {
		case store.OutboxStateSubmitted:
			acceptedAs := "turn"
			if row.AcceptedAs != nil && *row.AcceptedAs != "" {
				acceptedAs = *row.AcceptedAs
			}
			data := map[string]any{
				"state":             "submitted",
				"prompt_id":         row.PromptID,
				"accepted_as":       acceptedAs,
				"delivery_state":    "submitted",
				"body_rev":          row.BodyRev,
				"job_id":            jobIDFor(ctx, s, sessionID, row.AgentID),
				"updated_doc_state": updatedDoc,
			}
			return http.StatusOK, data, nil
		case store.OutboxStateFailed:
			code := protocol.CodeSessionBusy
			msg := "prompt delivery failed"
			if row.LastErrorCode != nil {
				code = *row.LastErrorCode
			}
			return http.StatusOK, map[string]any{
				"state":             "dispatching",
				"prompt_id":         row.PromptID,
				"job_id":            jobIDFor(ctx, s, sessionID, row.AgentID),
				"delivery_state":    "dispatching",
				"body_rev":          row.BodyRev,
				"updated_doc_state": updatedDoc,
			}, &ServiceError{HTTPStatus: 502, Code: nonZeroInt(code, 50201), Msg: msg, Details: map[string]any{"delivery_state": "failed", "prompt_id": row.PromptID, "upstream_code": code}}
		case store.OutboxStateWithdrawn, store.OutboxStateExpiredToDraft:
			return 0, nil, &ServiceError{
				HTTPStatus: 409, Code: protocol.CodeInteractionEnded, Msg: "prompt delivery cancelled or expired: " + row.DeliveryState,
				Details: map[string]any{"delivery_state": row.DeliveryState, "prompt_id": row.PromptID, "body_rev": row.BodyRev},
			}
		}
		if time.Now().After(deadline) {
			ds := row.DeliveryState
			if ds != "pending" && ds != "dispatching" {
				ds = "dispatching"
			}
			return http.StatusAccepted, map[string]any{
				"state":             "dispatching",
				"prompt_id":         row.PromptID,
				"job_id":            jobIDFor(ctx, s, sessionID, row.AgentID),
				"delivery_state":    ds,
				"body_rev":          row.BodyRev,
				"updated_doc_state": updatedDoc,
			}, nil
		}
		select {
		case <-ctx.Done():
			// Client disconnected while waiting: outbox & River job are already durable.
			ds := "dispatching"
			return http.StatusAccepted, map[string]any{
				"state": "dispatching", "prompt_id": req.PromptID, "job_id": jobIDFor(context.Background(), s, sessionID, req.AgentID),
				"delivery_state": ds, "body_rev": 1, "updated_doc_state": updatedDoc,
			}, nil
		case <-time.After(s.cfg.PollInterval):
		}
	}
}

func jobIDFor(ctx context.Context, s *Service, sessionID, agentID string) string {
	if s.cfg.DB != nil {
		var id *int64
		err := s.cfg.DB.QueryRowContext(ctx, `SELECT active_river_job_id FROM delivery_lanes WHERE session_id = ? AND agent_id = ?`, sessionID, agentID).Scan(&id)
		if err == nil && id != nil && *id != 0 {
			return fmt.Sprint(*id)
		}
	}
	return ""
}

func (s *Service) executeBuiltin(ctx context.Context, sessionID, agentID, action, arg, promptID string) (map[string]any, error) {
	if action == "compact" {
		body := map[string]any{"prompt_id": promptID}
		if strings.TrimSpace(arg) != "" {
			body["instruction"] = arg
		}
		raw, _ := json.Marshal(body)
		resp, err := s.cfg.Doer(ctx, http.MethodPost, "/sessions/"+url.PathEscape(sessionID)+":compact", raw, nil)
		if err != nil {
			return nil, &ServiceError{HTTPStatus: 502, Code: 50201, Msg: "compact upstream unreachable"}
		}
		if resp.Code != 0 {
			return nil, &ServiceError{HTTPStatus: mapHTTPStatus(resp.HTTPStatus), Code: resp.Code, Msg: resp.Msg}
		}
		var m map[string]any
		_ = json.Unmarshal(resp.Data, &m)
		if m == nil {
			m = map[string]any{}
		}
		m["action"] = "compact"
		return m, nil
	}
	if s.cfg.ExecuteBuiltinAction != nil {
		m, err := s.cfg.ExecuteBuiltinAction(ctx, sessionID, agentID, action, arg, promptID)
		if err != nil {
			var se *ServiceError
			if errors.As(err, &se) {
				return nil, se
			}
			return nil, &ServiceError{HTTPStatus: 502, Code: 50201, Msg: "builtin action failed: " + err.Error()}
		}
		return m, nil
	}
	return nil, &ServiceError{HTTPStatus: 400, Code: protocol.CodeValidationFailed, Msg: "unsupported builtin action: " + action}
}

func mapCommitError(err error) error {
	switch {
	case errors.Is(err, collab.ErrNothingToSend):
		return &ServiceError{HTTPStatus: 400, Code: protocol.CodeValidationFailed, Msg: "nothing to send"}
	case errors.Is(err, collab.ErrAttachmentPending):
		return &ServiceError{HTTPStatus: 409, Code: protocol.CodeAttachmentMissing, Msg: "attachment is still transferring; retry shortly", Details: map[string]any{"reason": "ATTACHMENT_PENDING"}}
	case errors.Is(err, collab.ErrUpdateTooLarge), errors.Is(err, collab.ErrInvalidClientUpdate), errors.Is(err, collab.ErrInvalidPayloadSource), errors.Is(err, collab.ErrInvalidDelivery), errors.Is(err, collab.ErrInvalidCommandState), errors.Is(err, collab.ErrInvalidAttachmentMeta), errors.Is(err, collab.ErrInvalidBuiltinAction):
		return &ServiceError{HTTPStatus: 400, Code: protocol.CodeValidationFailed, Msg: err.Error()}
	default:
		return &ServiceError{HTTPStatus: 500, Code: 50001, Msg: "commit failed: " + err.Error()}
	}
}

func mapHTTPStatus(s int) int {
	if s >= 400 && s <= 599 {
		return s
	}
	return http.StatusBadGateway
}

func nonZeroInt(v, def int) int {
	if v != 0 {
		return v
	}
	return def
}

func safeCall(fn func()) {
	defer func() { _ = recover() }()
	fn()
}

// StopSession implements POST /api/v1/sessions/{sid}:stop.
func (s *Service) StopSession(ctx context.Context, p tenancy.Principal, sessionID string, rawBody []byte) (map[string]any, error) {
	var req struct {
		Scope                string `json:"scope"`
		IncludeBackground    bool   `json:"include_background"`
		IncludeGatewayOutbox bool   `json:"include_gateway_outbox"`
	}
	if err := json.Unmarshal(rawBody, &req); err != nil {
		return nil, &ServiceError{HTTPStatus: 400, Code: protocol.CodeValidationFailed, Msg: "invalid JSON body"}
	}
	if req.Scope != "active" && req.Scope != "all_pending" {
		return nil, &ServiceError{HTTPStatus: 400, Code: protocol.CodeValidationFailed, Msg: "scope must be active or all_pending"}
	}
	if err := s.checkWrite(ctx, p, sessionID); err != nil {
		return nil, err
	}

	// Acquire queue_stop lease via L1 lifecycle kind on dedicated scope.
	leaseHandle, conflict, lerr := s.acquireQueueStopLease(ctx, sessionID, p.UserID)
	if lerr != nil {
		return nil, lerr
	}
	if conflict != nil {
		return nil, &ServiceError{
			HTTPStatus: 409, Code: protocol.CodeMutationLocked, Msg: "session stop already in progress by another member",
			Details: map[string]any{"reason": "MUTATION_LOCKED", "holder": conflict.HolderName, "expires_at_ms": conflict.ExpiresAtMs},
		}
	}
	if leaseHandle != nil {
		defer leaseHandle.Release()
	}

	// 1. If include_gateway_outbox: withdraw Gateway unsent outbox rows first inside lease.
	var gwWithdrawn []string
	gwPendingCount := 0
	if req.IncludeGatewayOutbox {
		res, werr := s.withdrawOutboxRows(ctx, p, sessionID, nil, true)
		if werr != nil {
			return nil, werr
		}
		gwWithdrawn = res.WithdrawnIDs
	}

	// 2. If scope == all_pending: snapshot upstream queue and abort each queued prompt (bounded 6 concurrent).
	var upstreamWithdrawn []string
	if req.Scope == "all_pending" {
		ids, qerr := s.listUpstreamQueuedPromptIDs(ctx, sessionID)
		if qerr != nil {
			return nil, qerr
		}
		upstreamWithdrawn = s.abortQueuedPrompts(ctx, sessionID, ids)
	}

	// 3. Cancel current turn upstream.
	cancelBody, _ := json.Marshal(map[string]any{"include_background": req.IncludeBackground})
	creqCtx, ccancel := context.WithTimeout(ctx, 10*time.Second)
	resp, cerr := s.cfg.Doer(creqCtx, http.MethodPost, "/sessions/"+url.PathEscape(sessionID)+":cancel", cancelBody, nil)
	ccancel()
	if cerr != nil {
		return nil, &ServiceError{HTTPStatus: 502, Code: 50201, Msg: "upstream cancel unreachable"}
	}
	if resp.Code != 0 {
		return nil, &ServiceError{HTTPStatus: mapHTTPStatus(resp.HTTPStatus), Code: resp.Code, Msg: resp.Msg}
	}
	cancelled := true
	if len(resp.Data) > 0 {
		var d struct {
			Cancelled bool `json:"cancelled"`
		}
		if json.Unmarshal(resp.Data, &d) == nil {
			cancelled = d.Cancelled
		}
	}

	if s.cfg.OnUserHalted != nil {
		safeCall(func() { s.cfg.OnUserHalted(sessionID) })
	}
	gwPendingCount = s.countActiveOutbox(ctx, sessionID)

	withdrawnSet := map[string]bool{}
	for _, id := range upstreamWithdrawn {
		withdrawnSet[id] = true
	}
	allWithdrawn := make([]string, 0, len(withdrawnSet))
	for id := range withdrawnSet {
		allWithdrawn = append(allWithdrawn, id)
	}
	sort.Strings(allWithdrawn)
	if gwWithdrawn == nil {
		gwWithdrawn = []string{}
	}
	out := map[string]any{
		"session_id":                          sessionID,
		"scope":                               req.Scope,
		"cancelled":                           cancelled,
		"withdrawn_count":                     len(allWithdrawn),
		"withdrawn_prompt_ids":                allWithdrawn,
		"gateway_outbox_pending_count":        gwPendingCount,
		"gateway_outbox_withdrawn_count":      len(gwWithdrawn),
		"gateway_outbox_withdrawn_prompt_ids": gwWithdrawn,
	}
	if s.cfg.OnDeliveryNotice != nil {
		notice := map[string]any{
			"session_id": sessionID, "scope": req.Scope,
			"withdrawn_count": len(allWithdrawn), "withdrawn_prompt_ids": allWithdrawn,
			"gateway_outbox_pending_count": gwPendingCount,
		}
		safeCall(func() {
			s.cfg.OnDeliveryNotice(sessionID, map[string]any{"_type": "stop.completed", "payload": notice})
		})
	}
	return out, nil
}

func (s *Service) acquireQueueStopLease(ctx context.Context, sessionID, userID string) (*locks.LeaseHandle, *locks.LockConflictError, error) {
	if s.cfg.Locks == nil {
		return nil, nil, nil
	}
	h, conflict, err := s.cfg.Locks.AcquireLease(ctx, locks.LeaseRequest{
		Scope: "queue_stop:" + sessionID, Kind: locks.SubLifecycle, HolderUserID: userID, HolderName: userID, Action: "stop_session", TTL: 20 * time.Second,
	})
	if err != nil {
		return nil, nil, err
	}
	return h, conflict, nil
}

func (s *Service) listUpstreamQueuedPromptIDs(ctx context.Context, sessionID string) ([]string, error) {
	qctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	resp, err := s.cfg.Doer(qctx, http.MethodGet, "/sessions/"+url.PathEscape(sessionID)+"/prompts", nil, nil)
	if err != nil {
		return nil, &ServiceError{HTTPStatus: 502, Code: 50201, Msg: "failed to list upstream queue"}
	}
	if resp.Code != 0 {
		return nil, &ServiceError{HTTPStatus: mapHTTPStatus(resp.HTTPStatus), Code: resp.Code, Msg: resp.Msg}
	}
	var data struct {
		Queued []struct {
			PromptID string `json:"prompt_id"`
		} `json:"queued"`
	}
	if len(resp.Data) > 0 {
		if err := json.Unmarshal(resp.Data, &data); err != nil {
			return nil, &ServiceError{HTTPStatus: 502, Code: 50201, Msg: "invalid queue response from upstream"}
		}
	}
	ids := make([]string, 0, len(data.Queued))
	for _, q := range data.Queued {
		if q.PromptID != "" {
			ids = append(ids, q.PromptID)
		}
	}
	return ids, nil
}

func (s *Service) abortQueuedPrompts(ctx context.Context, sessionID string, ids []string) []string {
	if len(ids) == 0 {
		return nil
	}
	var mu sync.Mutex
	withdrawnSet := map[string]bool{}
	sem := make(chan struct{}, 6)
	var wg sync.WaitGroup
	for _, pid := range ids {
		wg.Add(1)
		go func(pid string) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				return
			}
			actx, cancel := context.WithTimeout(ctx, 8*time.Second)
			resp, err := s.cfg.Doer(actx, http.MethodPost, "/sessions/"+url.PathEscape(sessionID)+"/prompts/"+url.PathEscape(pid)+":abort", nil, nil)
			cancel()
			if err == nil && resp != nil {
				// 0 success or 40402 already gone counts as withdrawn from queue.
				if resp.Code == 0 || resp.Code == protocol.CodePromptNotFound {
					mu.Lock()
					withdrawnSet[pid] = true
					mu.Unlock()
				}
			}
		}(pid)
	}
	wg.Wait()
	out := make([]string, 0, len(withdrawnSet))
	for id := range withdrawnSet {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

type withdrawBuckets struct {
	WithdrawnIDs         []string
	WithdrawRequestedIDs []string
	AlreadyTerminalIDs   []string
}

func (s *Service) countActiveOutbox(ctx context.Context, sessionID string) int {
	var n int
	_ = s.cfg.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM outbox_prompts WHERE session_id = ? AND delivery_state IN ('pending','dispatching')`, sessionID).Scan(&n)
	return n
}

func (s *Service) withdrawOutboxRows(ctx context.Context, p tenancy.Principal, sessionID string, promptIDs []string, allPending bool) (*withdrawBuckets, error) {
	var targetIDs []string
	if allPending {
		rows, err := s.cfg.DB.QueryContext(ctx, `SELECT prompt_id FROM outbox_prompts WHERE session_id = ? AND delivery_state IN ('pending','dispatching','withdraw_requested') ORDER BY delivery_seq ASC`, sessionID)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var id string
			if rows.Scan(&id) == nil {
				targetIDs = append(targetIDs, id)
			}
		}
		rows.Close()
	} else {
		for _, id := range promptIDs {
			var sid string
			err := s.cfg.DB.QueryRowContext(ctx, `SELECT session_id FROM outbox_prompts WHERE prompt_id = ?`, id).Scan(&sid)
			if err == nil && sid == sessionID {
				targetIDs = append(targetIDs, id)
			}
		}
	}
	b := &withdrawBuckets{WithdrawnIDs: []string{}, WithdrawRequestedIDs: []string{}, AlreadyTerminalIDs: []string{}}
	for _, id := range targetIDs {
		st := ""
		if s.cfg.Canceler != nil {
			cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
			res, err := s.cfg.Canceler.RequestCancel(cctx, id)
			cancel()
			if err == nil {
				st = res.State
			}
		}
		if st == "" {
			// Fallback direct CAS when no Canceler configured.
			row, err := store.GetOutbox(ctx, s.cfg.DB, id)
			if err != nil {
				continue
			}
			st = row.DeliveryState
		}
		switch st {
		case store.OutboxStateWithdrawn:
			b.WithdrawnIDs = append(b.WithdrawnIDs, id)
		case store.OutboxStateWithdrawRequested:
			b.WithdrawRequestedIDs = append(b.WithdrawRequestedIDs, id)
		default:
			b.AlreadyTerminalIDs = append(b.AlreadyTerminalIDs, id)
		}
	}
	return b, nil
}

// WithdrawOutbox implements POST /api/v1/sessions/{sid}/outbox:withdraw.
func (s *Service) WithdrawOutbox(ctx context.Context, p tenancy.Principal, sessionID string, rawBody []byte) (map[string]any, error) {
	if err := s.checkWrite(ctx, p, sessionID); err != nil {
		return nil, err
	}
	var req struct {
		PromptIDs  []string `json:"prompt_ids"`
		AllPending *bool    `json:"all_pending"`
	}
	if len(rawBody) > 0 {
		if err := json.Unmarshal(rawBody, &req); err != nil {
			return nil, &ServiceError{HTTPStatus: 400, Code: protocol.CodeValidationFailed, Msg: "invalid JSON body"}
		}
	}
	allPending := true
	if req.AllPending != nil {
		allPending = *req.AllPending
	}
	if !allPending && len(req.PromptIDs) == 0 {
		return nil, &ServiceError{HTTPStatus: 400, Code: protocol.CodeValidationFailed, Msg: "prompt_ids required when all_pending=false"}
	}
	b, err := s.withdrawOutboxRows(ctx, p, sessionID, req.PromptIDs, allPending)
	if err != nil {
		return nil, &ServiceError{HTTPStatus: 500, Code: 50001, Msg: "withdraw failed: " + err.Error()}
	}
	return map[string]any{
		"session_id":                    sessionID,
		"withdrawn_prompt_ids":          b.WithdrawnIDs,
		"withdraw_requested_prompt_ids": b.WithdrawRequestedIDs,
		"already_terminal_prompt_ids":   b.AlreadyTerminalIDs,
		"gateway_outbox_pending_count":  s.countActiveOutbox(ctx, sessionID),
	}, nil
}

// CancelDelivery handles WS composer.cancel_delivery for one prompt_id.
func (s *Service) CancelDelivery(ctx context.Context, p tenancy.Principal, sessionID, promptID string) (map[string]any, error) {
	return s.WithdrawOutbox(ctx, p, sessionID, mustJSON(map[string]any{"prompt_ids": []string{promptID}, "all_pending": false}))
}

func mustJSON(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}

// ListDrafts implements GET /api/v1/drafts using RoomManager text state + ACL checks.
func (s *Service) ListDrafts(ctx context.Context, p tenancy.Principal, scopeTypeFilter, sessionFilter string) (map[string]any, error) {
	type draftRoomRow struct {
		RoomKey     string `bun:"room_key"`
		UpdatedAtMs int64  `bun:"updated_at_ms"`
	}
	var rkeys []draftRoomRow
	err := s.cfg.DB.NewRaw(`SELECT room_key, updated_at_ms FROM draft_docs ORDER BY updated_at_ms DESC LIMIT 500`).Scan(ctx, &rkeys)
	if err != nil {
		return nil, err
	}
	// Also rooms that only have draft_updates rows.
	var ukeys []draftRoomRow
	_ = s.cfg.DB.NewRaw(`SELECT room_key, MAX(created_at_ms) AS updated_at_ms FROM draft_updates GROUP BY room_key ORDER BY updated_at_ms DESC LIMIT 500`).Scan(ctx, &ukeys)
	seen := map[string]int64{}
	for _, r := range rkeys {
		seen[r.RoomKey] = r.UpdatedAtMs
	}
	for _, r := range ukeys {
		if _, ok := seen[r.RoomKey]; !ok {
			seen[r.RoomKey] = r.UpdatedAtMs
		}
	}
	keys := make([]string, 0, len(seen))
	for k := range seen {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return seen[keys[i]] > seen[keys[j]] })

	drafts := make([]map[string]any, 0)
	for _, rk := range keys {
		var scopeKey string
		var shared bool
		switch {
		case strings.HasPrefix(rk, "personal:"+p.UserID+":"):
			scopeKey = strings.TrimPrefix(rk, "personal:"+p.UserID+":")
		case strings.HasPrefix(rk, "shared:"):
			scopeKey = strings.TrimPrefix(rk, "shared:")
			shared = true
		default:
			continue
		}
		var stType, sid, aid, wsID, dULID string
		if strings.HasPrefix(scopeKey, "s:") {
			stType = "session"
			rest := strings.TrimPrefix(scopeKey, "s:")
			parts := strings.SplitN(rest, ":a:", 2)
			sid = parts[0]
			aid = "main"
			if len(parts) == 2 && parts[1] != "" {
				aid = parts[1]
			}
			if sessionFilter != "" && sid != sessionFilter {
				continue
			}
			// Verify ACL for shared session drafts (and inherited personal drafts).
			if s.cfg.Resolver != nil {
				d, derr := s.cfg.Resolver.Resolve(ctx, p, tenancy.ResourceRef{SessionID: sid})
				if derr != nil || !d.CanRead {
					continue
				}
			}
		} else if strings.HasPrefix(scopeKey, "n:") {
			stType = "new_session"
			rest := strings.TrimPrefix(scopeKey, "n:")
			parts := strings.SplitN(rest, ":", 2)
			wsID = parts[0]
			if len(parts) == 2 {
				dULID = parts[1]
			}
		} else {
			continue
		}
		if scopeTypeFilter != "" && stType != scopeTypeFilter {
			continue
		}
		drafts = append(drafts, map[string]any{
			"draft_key":     rk,
			"scope_key":     scopeKey,
			"scope_type":    stType,
			"session_id":    sid,
			"agent_id":      aid,
			"workspace_id":  wsID,
			"draft_ulid":    dULID,
			"shared":        shared,
			"owner_user_id": p.UserID,
			"updated_at_ms": seen[rk],
		})
	}
	return map[string]any{"drafts": drafts}, nil
}

// SweepOnce runs the 20s staleness sweep: expire due intents (with CRDT compensation
// via Orchestrator), converge stuck withdraw_requested rows via RequestCancel, and
// heal orphaned delivery lanes.
func (s *Service) SweepOnce(ctx context.Context) (int, error) {
	total := 0
	if s.cfg.Canceler != nil {
		n, err := s.cfg.Canceler.SweepExpiredIntents(ctx, 100)
		if err != nil {
			return total, err
		}
		total += n
	}
	// Stuck withdraw_requested rows older than threshold.
	cutoff := time.Now().Add(-time.Duration(s.cfg.WithdrawStuckAfterMs) * time.Millisecond).UnixMilli()
	var ids []string
	rows, err := s.cfg.DB.QueryContext(ctx, `SELECT prompt_id FROM outbox_prompts WHERE delivery_state = 'withdraw_requested' AND updated_at_ms <= ? ORDER BY updated_at_ms ASC LIMIT 100`, cutoff)
	if err == nil {
		for rows.Next() {
			var id string
			if rows.Scan(&id) == nil {
				ids = append(ids, id)
			}
		}
		rows.Close()
	}
	for _, id := range ids {
		if s.cfg.Canceler != nil {
			cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
			res, err := s.cfg.Canceler.RequestCancel(cctx, id)
			cancel()
			if err == nil && res.State == store.OutboxStateWithdrawn {
				total++
			}
		}
	}
	if s.cfg.River != nil && s.cfg.DB != nil {
		// Recover orphaned lanes (non-fatal if fails; next tick retries).
		_ = jobs.RecoverAllLanes(ctx, s.cfg.DB, s.cfg.River)
	}
	if s.cfg.OnLanesRecover != nil {
		_ = s.cfg.OnLanesRecover(ctx)
	}
	return total, nil
}

// RunSweeper runs SweepOnce on cfg.SweepInterval until ctx is cancelled.
func (s *Service) RunSweeper(ctx context.Context) {
	t := time.NewTicker(s.cfg.SweepInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			sctx, cancel := context.WithTimeout(ctx, 30*time.Second)
			_, _ = s.SweepOnce(sctx)
			cancel()
		}
	}
}
