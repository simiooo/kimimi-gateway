package interactions

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/simiooo/kimimi-gateway/internal/locks"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/protocol"
)

type HTTPDoerFunc func(ctx context.Context, method, path string, body []byte, extraHeaders map[string]string) (*HTTPUpstreamResult, error)

type HTTPUpstreamResult struct {
	HTTPStatus int
	Code       int
	Msg        string
	Data       json.RawMessage
}

func (f HTTPDoerFunc) Do(ctx context.Context, method, path string, body []byte, extraHeaders map[string]string) (*HTTPUpstreamResult, error) {
	return f(ctx, method, path, body, extraHeaders)
}

type ACLResolver interface {
	Resolve(ctx context.Context, p tenancy.Principal, ref tenancy.ResourceRef) (tenancy.Decision, error)
}

type Config struct {
	Locks        *locks.Manager
	Doer         HTTPDoerFunc
	Resolver     ACLResolver
	UserNameFunc func(ctx context.Context, userID string) string
}

type Service struct {
	locks        *locks.Manager
	doer         HTTPDoerFunc
	resolver     ACLResolver
	userNameFunc func(ctx context.Context, userID string) string
}

func NewService(cfg Config) (*Service, error) {
	if cfg.Locks == nil {
		return nil, errors.New("interactions: Locks is required")
	}
	if cfg.Doer == nil {
		return nil, errors.New("interactions: Doer is required")
	}
	if cfg.Resolver == nil {
		return nil, errors.New("interactions: Resolver is required")
	}
	s := &Service{
		locks:        cfg.Locks,
		doer:         cfg.Doer,
		resolver:     cfg.Resolver,
		userNameFunc: cfg.UserNameFunc,
	}
	cfg.Locks.SetInteractionVerifyFn(s.verifyUpstream)
	return s, nil
}

type ctxKey int

const verifyKey ctxKey = 1

type verifyContext struct {
	SessionID     string
	InteractionID string
}

// verifyUpstream checks authoritative upstream pending interaction list after an
// ambiguous failure. It never approves/rejects on its own.
func (s *Service) verifyUpstream(ctx context.Context) (bool, string, error) {
	info, ok := ctx.Value(verifyKey).(verifyContext)
	if !ok || info.SessionID == "" || info.InteractionID == "" {
		return false, "", errors.New("interactions: missing verify context")
	}
	callCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()

	resp, err := s.doer.Do(callCtx, http.MethodGet, "/sessions/"+url.PathEscape(info.SessionID)+"/interactions", nil, nil)
	if err != nil {
		return false, "", err
	}
	if resp == nil {
		return false, "", errors.New("interactions: nil upstream response")
	}
	if resp.HTTPStatus < 200 || resp.HTTPStatus >= 300 || resp.Code != 0 {
		if resp.Code == protocol.CodeSessionNotFound || resp.Code == protocol.CodeInteractionNotFound || resp.Code == protocol.CodeInteractionEnded {
			return true, "", nil
		}
		return false, "", fmt.Errorf("interactions: verify list failed code=%d http=%d", resp.Code, resp.HTTPStatus)
	}
	var list struct {
		Items []struct {
			InteractionID string `json:"interaction_id"`
			ID            string `json:"id"`
			Status        string `json:"status"`
			Outcome       string `json:"outcome"`
		} `json:"items"`
	}
	if len(resp.Data) > 0 {
		if err := json.Unmarshal(resp.Data, &list); err != nil {
			return false, "", err
		}
	}
	for _, it := range list.Items {
		id := it.InteractionID
		if id == "" {
			id = it.ID
		}
		if id == info.InteractionID {
			if it.Status == "ended" || it.Status == "resolved" {
				return true, it.Outcome, nil
			}
			return false, "", nil
		}
	}
	// Not in pending list: upstream already consumed/ended it.
	return true, "", nil
}

type RespondInput struct {
	Kind          string         `json:"kind"`
	Decision      string         `json:"decision,omitempty"`
	Scope         string         `json:"scope,omitempty"`
	Feedback      string         `json:"feedback,omitempty"`
	SelectedLabel string         `json:"selected_label,omitempty"`
	Answers       map[string]any `json:"answers,omitempty"`
	Dismissed     bool           `json:"dismissed,omitempty"`
	Method        string         `json:"method,omitempty"`
}

type RespondResult struct {
	InteractionID string `json:"interaction_id"`
	SessionID     string `json:"session_id"`
	Outcome       string `json:"outcome"`
	EndedAt       string `json:"ended_at,omitempty"`
	DecidedBy     string `json:"decided_by,omitempty"`
	DecidedAtMs   int64  `json:"decided_at_ms,omitempty"`
}

// ServiceError carries an HTTP status + Gateway envelope code + details.
type ServiceError struct {
	HTTPStatus int
	Code       int
	Msg        string
	Details    map[string]any
}

func (e *ServiceError) Error() string { return e.Msg }

func (s *Service) checkPerm(ctx context.Context, p tenancy.Principal, sessionID string, write bool) error {
	if sessionID == "" {
		return &ServiceError{HTTPStatus: http.StatusBadRequest, Code: protocol.CodeValidationFailed, Msg: "session_id is required"}
	}
	d, err := s.resolver.Resolve(ctx, p, tenancy.ResourceRef{SessionID: sessionID})
	if err != nil {
		return err
	}
	if write {
		if !d.CanWrite {
			return &ServiceError{HTTPStatus: http.StatusForbidden, Code: protocol.CodeTenantForbidden, Msg: "session write permission required", Details: map[string]any{"reason": "TENANT_FORBIDDEN"}}
		}
	} else if !d.CanRead {
		return &ServiceError{HTTPStatus: http.StatusForbidden, Code: protocol.CodeTenantForbidden, Msg: "session read permission required", Details: map[string]any{"reason": "TENANT_FORBIDDEN"}}
	}
	return nil
}

func outcomeFor(input RespondInput) (string, error) {
	switch input.Kind {
	case "approval":
		switch input.Decision {
		case "approved", "rejected", "cancelled":
			return input.Decision, nil
		default:
			return "", &ServiceError{HTTPStatus: http.StatusBadRequest, Code: protocol.CodeValidationFailed, Msg: "decision must be approved, rejected or cancelled for approval kind"}
		}
	case "question":
		if input.Dismissed {
			if len(input.Answers) > 0 {
				return "", &ServiceError{HTTPStatus: http.StatusBadRequest, Code: protocol.CodeValidationFailed, Msg: "provide exactly one of answers or dismissed"}
			}
			return "dismissed", nil
		}
		if input.Answers == nil {
			return "", &ServiceError{HTTPStatus: http.StatusBadRequest, Code: protocol.CodeValidationFailed, Msg: "provide exactly one of answers or dismissed"}
		}
		return "answered", nil
	default:
		return "", &ServiceError{HTTPStatus: http.StatusBadRequest, Code: protocol.CodeValidationFailed, Msg: "kind must be approval or question"}
	}
}

func (s *Service) Respond(ctx context.Context, p tenancy.Principal, sessionID, interactionID string, rawBody []byte) (*RespondResult, error) {
	if err := s.checkPerm(ctx, p, sessionID, true); err != nil {
		return nil, err
	}
	if strings.TrimSpace(interactionID) == "" {
		return nil, &ServiceError{HTTPStatus: http.StatusBadRequest, Code: protocol.CodeValidationFailed, Msg: "interaction_id is required"}
	}
	var in RespondInput
	if err := json.Unmarshal(rawBody, &in); err != nil {
		return nil, &ServiceError{HTTPStatus: http.StatusBadRequest, Code: protocol.CodeValidationFailed, Msg: "invalid JSON body"}
	}
	expectedOutcome, err := outcomeFor(in)
	if err != nil {
		return nil, err
	}
	// Re-marshal only known upstream keys so Gateway-private fields never leak upstream.
	upBody := buildUpstreamBody(in, rawBody)

	userName := p.UserID
	if s.userNameFunc != nil {
		if n := s.userNameFunc(ctx, p.UserID); n != "" {
			userName = n
		}
	}

	ctxWithVerify := context.WithValue(ctx, verifyKey, verifyContext{SessionID: sessionID, InteractionID: interactionID})

	res, decErr := s.locks.DecideInteraction(ctxWithVerify, sessionID, interactionID, expectedOutcome, p.UserID, userName,
		func(callCtx context.Context) (locks.InteractionUpstreamResult, error) {
			resp, err := s.doer.Do(callCtx, http.MethodPost,
				"/sessions/"+url.PathEscape(sessionID)+"/interactions/"+url.PathEscape(interactionID),
				upBody, nil)
			if err != nil {
				return locks.InteractionUpstreamResult{}, err
			}
			if resp == nil {
				return locks.InteractionUpstreamResult{}, errors.New("interactions: nil upstream response")
			}
			if (resp.HTTPStatus >= 200 && resp.HTTPStatus < 300) && resp.Code == 0 {
				var d struct {
					Outcome string `json:"outcome"`
				}
				_ = json.Unmarshal(resp.Data, &d)
				out := d.Outcome
				if out == "" {
					out = expectedOutcome
				}
				return locks.InteractionUpstreamResult{Outcome: out}, nil
			}
			return locks.InteractionUpstreamResult{UpstreamCode: resp.Code, Msg: resp.Msg}, nil
		})

	if decErr != nil {
		return nil, mapDecisionError(decErr, sessionID, interactionID)
	}

	switch res.Status {
	case locks.DecisionApplied, locks.DecisionAlreadySame:
		out := res.Outcome
		if out == "" {
			out = expectedOutcome
		}
		atMs := res.DecidedAtMs
		if atMs == 0 {
			atMs = time.Now().UnixMilli()
		}
		return &RespondResult{
			InteractionID: interactionID,
			SessionID:     sessionID,
			Outcome:       out,
			EndedAt:       time.UnixMilli(atMs).UTC().Format(time.RFC3339),
			DecidedBy:     res.DecidedByName,
			DecidedAtMs:   atMs,
		}, nil
	default:
		return nil, mapDecisionError(&locks.UpstreamError{Code: nonZero(res.UpstreamCode, 40902), Msg: res.Msg}, sessionID, interactionID)
	}
}

func nonZero(v, def int) int {
	if v != 0 {
		return v
	}
	return def
}

func buildUpstreamBody(in RespondInput, raw []byte) []byte {
	// Preserve upstream expected shape: for question answers forward raw values
	// verbatim from raw body so both plain string and {kind,...} objects pass.
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		b, _ := json.Marshal(in)
		return b
	}
	allowed := []string{"kind", "decision", "scope", "feedback", "selected_label", "answers", "dismissed", "method"}
	out := map[string]json.RawMessage{}
	for _, k := range allowed {
		if v, ok := m[k]; ok {
			out[k] = v
		}
	}
	b, err := json.Marshal(out)
	if err != nil {
		return raw
	}
	return b
}

func mapDecisionError(err error, sessionID, interactionID string) error {
	var se *ServiceError
	if errors.As(err, &se) {
		return se
	}
	var already *locks.InteractionAlreadyDecidedError
	if errors.As(err, &already) {
		return &ServiceError{
			HTTPStatus: http.StatusConflict,
			Code:       protocol.CodeInteractionAlreadyDecided,
			Msg:        "interaction already decided by another member",
			Details: map[string]any{
				"reason":         "INTERACTION_ALREADY_DECIDED",
				"session_id":     sessionID,
				"interaction_id": interactionID,
				"decided_by":     already.DecidedByName,
				"outcome":        already.ExistingOutcome,
				"decided_at_ms":  already.DecidedAtMs,
			},
		}
	}
	var pending *locks.InteractionPendingVerificationError
	if errors.As(err, &pending) {
		return &ServiceError{
			HTTPStatus: http.StatusConflict,
			Code:       protocol.CodeInteractionAlreadyDecided,
			Msg:        "previous decision outcome is being verified; re-query pending interactions before retrying",
			Details: map[string]any{
				"reason":               "INTERACTION_VERIFICATION_PENDING",
				"session_id":           sessionID,
				"interaction_id":       interactionID,
				"last_attempt_outcome": pending.LastAttemptOutcome,
			},
		}
	}
	var ue *locks.UpstreamError
	if errors.As(err, &ue) {
		return &ServiceError{HTTPStatus: ue.HTTPStatus(), Code: ue.GatewayCode(), Msg: ue.Msg, Details: map[string]any{"reason": ue.Reason(), "session_id": sessionID, "interaction_id": interactionID}}
	}
	var ce locks.CodedError
	if errors.As(err, &ce) {
		return &ServiceError{HTTPStatus: ce.HTTPStatus(), Code: ce.GatewayCode(), Msg: ce.Error(), Details: map[string]any{"reason": ce.Reason()}}
	}
	if errors.Is(err, locks.ErrInteractionOutcomeUnknown) {
		return &ServiceError{HTTPStatus: http.StatusServiceUnavailable, Code: 50301, Msg: "interaction outcome unknown; re-query interactions before retrying", Details: map[string]any{"reason": "OUTCOME_UNKNOWN", "session_id": sessionID, "interaction_id": interactionID}}
	}
	return &ServiceError{HTTPStatus: http.StatusBadGateway, Code: 50201, Msg: "interaction upstream unavailable", Details: map[string]any{"reason": "UPSTREAM_UNREACHABLE", "session_id": sessionID, "interaction_id": interactionID}}
}

// ListPending returns upstream pending interactions after CanRead check.
func (s *Service) ListPending(ctx context.Context, p tenancy.Principal, sessionID string) (json.RawMessage, error) {
	if err := s.checkPerm(ctx, p, sessionID, false); err != nil {
		return nil, err
	}
	resp, err := s.doer.Do(ctx, http.MethodGet, "/sessions/"+url.PathEscape(sessionID)+"/interactions", nil, nil)
	if err != nil {
		return nil, &ServiceError{HTTPStatus: http.StatusBadGateway, Code: 50201, Msg: "upstream unavailable"}
	}
	if resp.HTTPStatus < 200 || resp.HTTPStatus >= 300 || resp.Code != 0 {
		return nil, &ServiceError{HTTPStatus: mapUpstreamHTTP(resp.HTTPStatus), Code: resp.Code, Msg: resp.Msg}
	}
	if len(resp.Data) == 0 {
		return json.RawMessage(`{"items":[]}`), nil
	}
	return resp.Data, nil
}

func mapUpstreamHTTP(status int) int {
	if status >= 400 && status <= 599 {
		return status
	}
	return http.StatusBadGateway
}
