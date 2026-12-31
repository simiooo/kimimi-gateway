package sessions

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/go-chi/chi/v5"
	"github.com/oklog/ulid/v2"

	"github.com/simiooo/kimimi-gateway/internal/auth"
	"github.com/simiooo/kimimi-gateway/internal/locks"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/protocol"
)

const (
	maxRequestBodyBytes = 4 << 20
	maxRequestIDLen     = 128
)

type responseEnvelope struct {
	Code      int            `json:"code"`
	Msg       string         `json:"msg"`
	Data      any            `json:"data,omitempty"`
	RequestID string         `json:"request_id"`
	Details   map[string]any `json:"details,omitempty"`
}

// HandlerOption configures NewHandler.
type HandlerOption func(*Handler)

// Option is an alias for HandlerOption.
type Option = HandlerOption

// WithUserFromRequest injects a principal extractor (for package tests or
// custom middleware). Defaults to auth.UserFromContext(r.Context()).
func WithUserFromReq(fn func(r *http.Request) (tenancy.Principal, bool)) HandlerOption {
	return WithUserFromRequest(fn)
}

// WithUserFromRequest injects a principal extractor.
func WithUserFromRequest(fn func(r *http.Request) (tenancy.Principal, bool)) HandlerOption {
	return func(h *Handler) {
		if fn != nil {
			h.userFromReq = fn
		}
	}
}

// Handler serves the sessions HTTP API.
type Handler struct {
	svc         *Service
	userFromReq func(r *http.Request) (tenancy.Principal, bool)
}

// NewHandler builds a chi router registering every Gateway sessions route
// under /api/v1.
func NewHandler(svc *Service, opts ...HandlerOption) http.Handler {
	h := &Handler{
		svc: svc,
		userFromReq: func(r *http.Request) (tenancy.Principal, bool) {
			return auth.UserFromContext(r.Context())
		},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(h)
		}
	}
	r := chi.NewRouter()
	r.Use(h.requestIDMiddleware)
	r.NotFound(func(w http.ResponseWriter, req *http.Request) {
		writeEnvelope(w, req, http.StatusNotFound, 40400, "route not found", nil, map[string]any{"reason": "ROUTE_NOT_FOUND"})
	})
	r.MethodNotAllowed(func(w http.ResponseWriter, req *http.Request) {
		writeEnvelope(w, req, http.StatusMethodNotAllowed, 40500, "method not allowed", nil, map[string]any{"reason": "METHOD_NOT_ALLOWED"})
	})
	h.RegisterRoutes(r)
	return r
}

// RegisterRoutes registers the /api/v1/sessions routes onto r.
func (h *Handler) RegisterRoutes(r chi.Router) {
	r.Route("/api/v1", func(r chi.Router) {
		h.register(r)
	})
}

func (h *Handler) register(r chi.Router) {
	r.Get("/sessions", h.handleListSessions)
	r.Post("/sessions", h.handleCreateSession)
	r.Get("/sessions/{session_id}", h.handleGetSession)
	r.Post("/sessions/{session_id}/profile", h.handleUpdateProfile)

	r.Get("/sessions/{sid}/acl", h.handleGetAcl)
	r.Put("/sessions/{sid}/acl", h.handlePutAcl)
	r.Post("/sessions/{sid}:markRead", h.handleMarkRead)
	r.Post("/sessions/{sid}:archive", h.handleArchive)
	r.Post("/sessions/{sid}:restore", h.handleRestore)
	r.Post("/sessions/{sid}:delete", h.handleDelete)
	r.Post("/sessions/{sid}:compact", h.handleCompact)
	r.Post("/sessions/{sid}:undo", h.handleUndo)
	r.Post("/sessions/{sid}:takeover", h.handleTakeover)
	r.Post("/sessions/{sid}:btw", h.handleBtw)
	r.Post("/sessions/{sid}:fork", h.handleFork)
	r.Post("/sessions/{sid}/agents/{aid}:close", h.handleCloseAgent)

	r.Post("/sessions/{sid}/agents/{aid}/queue:order", h.handleQueueOrder)
	r.Post("/sessions/{sid}/agents/{aid}/queue/{prompt_id}:abort", h.handleQueueAbort)
	r.Post("/sessions/{sid}/agents/{aid}/queue/{prompt_id}:move", h.handleQueueMove)

	r.Post("/sessions/{sid}/prompts:steer", h.handleSteerPrompts)
	r.Post("/sessions/{sid}/steer", h.handleSteerDirect)

	r.Get("/sessions/{session_id}/prompts", h.handleListPrompts)
	r.Get("/sessions/{session_id}/context/summary", h.handleContextSummary)
	r.Get("/sessions/{session_id}/context/items", h.handleContextItems)
	r.Get("/sessions/{session_id}/context/items/{item_id}", h.handleContextItem)
	r.Get("/sessions/{sid}/media/{file_id}", h.handleGetSessionMedia)
	r.Head("/sessions/{sid}/media/{file_id}", h.handleGetSessionMedia)
	r.Get("/sessions/{sid}/agents/{aid}/turns", h.handleListAgentTurns)
	r.Get("/sessions/{session_id}/file-history/changes", h.handleFileHistoryChanges)
	r.Get("/sessions/{session_id}/file-history/content", h.handleFileHistoryContent)
	r.Get("/sessions/{session_id}/skills", h.handleSessionSkills)
	r.Get("/skills", h.handleListSkills)
	r.Get("/models", h.handleListModels)
	r.Get("/sessions/{session_id}/export", h.handleExportSession)
}

type requestIDContextKey struct{}

func sanitizeRequestID(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" || len(raw) > maxRequestIDLen {
		return ""
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] < 0x21 || raw[i] > 0x7e {
			return ""
		}
	}
	return raw
}

func requestIDFor(r *http.Request) string {
	if r != nil {
		if id, ok := r.Context().Value(requestIDContextKey{}).(string); ok && id != "" {
			return id
		}
		if id := sanitizeRequestID(r.Header.Get("X-Request-ID")); id != "" {
			return id
		}
	}
	return ulid.Make().String()
}

func (h *Handler) requestIDMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rid := sanitizeRequestID(r.Header.Get("X-Request-ID"))
		if rid == "" {
			rid = ulid.Make().String()
		}
		w.Header().Set("X-Request-ID", rid)
		ctx := context.WithValue(r.Context(), requestIDContextKey{}, rid)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func writeEnvelope(w http.ResponseWriter, r *http.Request, status, code int, msg string, data any, details map[string]any) {
	rid := requestIDFor(r)
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Request-ID", rid)
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(responseEnvelope{
		Code:      code,
		Msg:       msg,
		Data:      data,
		RequestID: rid,
		Details:   details,
	})
}

func writeOK(w http.ResponseWriter, r *http.Request, data any) {
	writeEnvelope(w, r, http.StatusOK, protocol.CodeSuccess, "ok", data, nil)
}

func writeAccepted(w http.ResponseWriter, r *http.Request, data any) {
	writeEnvelope(w, r, http.StatusAccepted, protocol.CodeSuccess, "ok", data, nil)
}

func (h *Handler) requirePrincipal(w http.ResponseWriter, r *http.Request) (tenancy.Principal, bool) {
	if h.userFromReq == nil {
		writeEnvelope(w, r, http.StatusUnauthorized, 40101, "unauthorized", nil, nil)
		return tenancy.Principal{}, false
	}
	p, ok := h.userFromReq(r)
	if !ok || strings.TrimSpace(p.UserID) == "" {
		writeEnvelope(w, r, http.StatusUnauthorized, 40101, "unauthorized", nil, nil)
		return tenancy.Principal{}, false
	}
	return p, true
}

func decodeBody(w http.ResponseWriter, r *http.Request, dst any, optional bool) error {
	if r.Body == nil {
		if optional {
			return nil
		}
		return invalidInputf("request body is required")
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
	dec := json.NewDecoder(r.Body)
	err := dec.Decode(dst)
	if errors.Is(err, io.EOF) {
		if optional {
			return nil
		}
		return invalidInputf("request body is required")
	}
	if err != nil {
		return invalidInputf("invalid JSON body")
	}
	return nil
}

func idempotencyHeader(r *http.Request) string {
	return strings.TrimSpace(r.Header.Get("Idempotency-Key"))
}

func statusFromUpstreamCode(code int) int {
	if code <= 0 {
		return http.StatusBadGateway
	}
	status := code / 100
	if status >= 400 && status <= 599 {
		return status
	}
	return http.StatusBadGateway
}

func writeError(w http.ResponseWriter, r *http.Request, err error) {
	if err == nil {
		writeEnvelope(w, r, http.StatusInternalServerError, protocol.CodeInternalError, "internal error", nil, nil)
		return
	}
	var pfe *tenancy.PathForbiddenError
	if errors.As(err, &pfe) {
		writeEnvelope(w, r, http.StatusForbidden, pfe.GatewayCode(), "path forbidden by policy", nil, map[string]any{"reason": pfe.Reason})
		return
	}
	var cde *ConflictDetailError
	if errors.As(err, &cde) {
		status := cde.Status
		if status == 0 {
			status = protocol.HTTPStatusForGatewayCode(cde.Code)
		}
		msg := cde.Msg
		if msg == "" {
			msg = "conflict"
		}
		writeEnvelope(w, r, status, cde.Code, msg, nil, cde.Details)
		return
	}
	var fce *locks.FieldConflictError
	if errors.As(err, &fce) {
		writeEnvelope(w, r, http.StatusConflict, protocol.CodeFieldConflict, "field conflict", nil, map[string]any{
			"reason":             "FIELD_CONFLICT",
			"field":              fce.Field,
			"expected_field_rev": fce.ExpectedRev,
			"current_field_rev":  fce.CurrentRev,
			"current_value":      fce.CurrentValue,
			"last_writer_id":     fce.LastWriterID,
			"updated_at_ms":      fce.UpdatedAtMs,
		})
		return
	}
	var mce *locks.MetadataConflictError
	if errors.As(err, &mce) {
		writeEnvelope(w, r, http.StatusConflict, mce.GatewayCode(), "metadata conflict", nil, map[string]any{
			"reason":        "METADATA_CONFLICT",
			"expected_rev":  mce.ExpectedVersion,
			"current_rev":   mce.CurrentVersion,
			"entity_kind":   mce.EntityKind,
			"entity_id":     mce.EntityID,
			"field":         mce.Field,
			"current_value": mce.CurrentValue,
		})
		return
	}
	var lce *locks.LockConflictError
	if errors.As(err, &lce) {
		writeEnvelope(w, r, http.StatusConflict, protocol.CodeMutationLocked, "session is locked", nil, map[string]any{
			"reason":         "MUTATION_LOCKED",
			"scope":          lce.Scope,
			"holder_user_id": lce.HolderUserID,
			"holder_name":    lce.HolderName,
			"action":         lce.Action,
			"expires_at_ms":  lce.ExpiresAtMs,
		})
		return
	}
	var tce *TurnConflictError
	if errors.As(err, &tce) {
		writeEnvelope(w, r, http.StatusConflict, protocol.CodeFieldConflict, "expected turn ids do not match latest turns", nil, map[string]any{
			"reason":            "EXPECTED_TURN_IDS_MISMATCH",
			"expected_turn_ids": tce.ExpectedTurnIDs,
			"latest_turn_ids":   tce.LatestTurnIDs,
			"latest_turns":      tce.Turns,
		})
		return
	}
	var ue *UpstreamError
	if errors.As(err, &ue) {
		status := ue.HTTPStatus
		if status < 400 || status > 599 {
			status = statusFromUpstreamCode(ue.Code)
		}
		code := ue.Code
		if code == 0 {
			code = protocol.CodeInternalError
		}
		msg := ue.Msg
		if msg == "" {
			msg = "upstream error"
		}
		writeEnvelope(w, r, status, code, msg, nil, nil)
		return
	}
	switch {
	case errors.Is(err, ErrInvalidInput), errors.Is(err, ErrIdempotencyKeyRequired):
		writeEnvelope(w, r, http.StatusBadRequest, protocol.CodeValidationFailed, "invalid input", nil, map[string]any{"reason": "VALIDATION_FAILED"})
	case errors.Is(err, ErrSessionNotFound):
		writeEnvelope(w, r, http.StatusNotFound, protocol.CodeSessionNotFound, "session not found", nil, map[string]any{"reason": "SESSION_NOT_FOUND"})
	case errors.Is(err, ErrTenantForbidden):
		writeEnvelope(w, r, http.StatusForbidden, protocol.CodeTenantForbidden, "forbidden", nil, map[string]any{"reason": "TENANT_FORBIDDEN"})
	case errors.Is(err, ErrIdempotencyKeyReused):
		writeEnvelope(w, r, http.StatusConflict, protocol.CodeIdempotencyKeyReused, "idempotency key reused with different request", nil, map[string]any{"reason": "IDEMPOTENCY_KEY_REUSED"})
	case errors.Is(err, ErrIdempotencyInProgress):
		w.Header().Set("Retry-After", "2")
		writeEnvelope(w, r, http.StatusConflict, protocol.CodeIdempotencyKeyReused, "idempotent request still in progress", nil, map[string]any{"reason": "IN_PROGRESS"})
	case errors.Is(err, ErrPreparingFork):
		writeEnvelope(w, r, http.StatusConflict, protocol.CodeMutationLocked, "session is preparing fork", nil, map[string]any{"reason": "SESSION_PREPARING_FORK"})
	case errors.Is(err, ErrExpectedTurnsMismatch):
		writeEnvelope(w, r, http.StatusConflict, protocol.CodeFieldConflict, "expected turn ids do not match latest turns", nil, map[string]any{"reason": "EXPECTED_TURN_IDS_MISMATCH"})
	default:
		writeEnvelope(w, r, http.StatusInternalServerError, protocol.CodeInternalError, "internal error", nil, nil)
	}
}

// trimSuffixParam returns the chi URL param with a defensive trailing
// ":action" suffix stripped if a router left it attached.
func trimSuffixParam(r *http.Request, name string, suffixes ...string) string {
	v := chi.URLParam(r, name)
	for _, suf := range suffixes {
		if strings.HasSuffix(v, suf) && len(v) > len(suf) {
			return strings.TrimSuffix(v, suf)
		}
	}
	return v
}

var sidActionSuffixes = []string{":markRead", ":archive", ":restore", ":delete", ":compact", ":undo", ":takeover", ":btw", ":fork"}

func sidParam(r *http.Request) string { return trimSuffixParam(r, "sid", sidActionSuffixes...) }
func aidParam(r *http.Request) string { return trimSuffixParam(r, "aid", ":close") }
func promptParam(r *http.Request) string {
	return trimSuffixParam(r, "prompt_id", ":abort", ":move")
}

func (h *Handler) handleListSessions(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	opts := ListOptions{
		WorkspaceID:    q.Get("workspace_id"),
		Archived:       q.Get("archived"),
		ArchivedOnly:   q.Get("archived_only"),
		IncludeArchive: q.Get("include_archive"),
		HasPrompt:      q.Get("has_prompt"),
		Busy:           q.Get("busy"),
		Activity:       q["activity"],
		UpdatedAfter:   q.Get("updated_after"),
		UpdatedBefore:  q.Get("updated_before"),
		Query:          q.Get("query"),
		Sort:           q.Get("sort"),
		View:           q.Get("view"),
		PageToken:      q.Get("page_token"),
		BeforeID:       q.Get("before_id"),
		AfterID:        q.Get("after_id"),
		PageSize:       q.Get("page_size"),
	}
	list, err := h.svc.ListSessions(r.Context(), p, opts)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, list)
}

func (h *Handler) handleCreateSession(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	var req CreateSessionRequest
	if err := decodeBody(w, r, &req, false); err != nil {
		writeError(w, r, err)
		return
	}
	res, err := h.svc.CreateSession(r.Context(), p, req, idempotencyHeader(r))
	if err != nil {
		writeError(w, r, err)
		return
	}
	if res.Accepted {
		writeAccepted(w, r, res.Data)
		return
	}
	writeOK(w, r, res.Data)
}

func (h *Handler) handleGetSession(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	sid := chi.URLParam(r, "session_id")
	sess, err := h.svc.GetSession(r.Context(), p, sid)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, sess)
}

func (h *Handler) handleUpdateProfile(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	sid := chi.URLParam(r, "session_id")
	var req ProfileUpdateRequest
	if err := decodeBody(w, r, &req, false); err != nil {
		writeError(w, r, err)
		return
	}
	res, err := h.svc.UpdateProfile(r.Context(), p, sid, req)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, res)
}

func (h *Handler) handleGetAcl(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	res, err := h.svc.GetSessionAcl(r.Context(), p, sidParam(r))
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, res)
}

func (h *Handler) handlePutAcl(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	var req SessionAclUpdateRequest
	if err := decodeBody(w, r, &req, false); err != nil {
		writeError(w, r, err)
		return
	}
	res, err := h.svc.PutSessionAcl(r.Context(), p, sidParam(r), req)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, res)
}

func (h *Handler) handleMarkRead(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	var req MarkReadRequest
	if err := decodeBody(w, r, &req, true); err != nil {
		writeError(w, r, err)
		return
	}
	res, err := h.svc.MarkRead(r.Context(), p, sidParam(r), req)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, res)
}

func (h *Handler) handleArchive(w http.ResponseWriter, r *http.Request) {
	h.handleLifecycle(w, r, "archive")
}

func (h *Handler) handleRestore(w http.ResponseWriter, r *http.Request) {
	h.handleLifecycle(w, r, "restore")
}

func (h *Handler) handleDelete(w http.ResponseWriter, r *http.Request) {
	h.handleLifecycle(w, r, "delete")
}

func (h *Handler) handleLifecycle(w http.ResponseWriter, r *http.Request, action string) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	var del *DeleteSessionRequest
	if action == "delete" {
		var body DeleteSessionRequest
		if err := decodeBody(w, r, &body, true); err != nil {
			writeError(w, r, err)
			return
		}
		if body.RemoveWorktree != nil || body.DeleteBranch != nil {
			del = &body
		}
	}
	res, err := h.svc.SessionAction(r.Context(), p, sidParam(r), action, del)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, res)
}

func (h *Handler) handleCompact(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	var req CompactRequest
	if err := decodeBody(w, r, &req, true); err != nil {
		writeError(w, r, err)
		return
	}
	res, err := h.svc.Compact(r.Context(), p, sidParam(r), req, idempotencyHeader(r))
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, res)
}

func (h *Handler) handleUndo(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	var req UndoRequest
	if err := decodeBody(w, r, &req, false); err != nil {
		writeError(w, r, err)
		return
	}
	res, err := h.svc.Undo(r.Context(), p, sidParam(r), req, idempotencyHeader(r))
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, res)
}

func (h *Handler) handleTakeover(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	var req TakeoverRequest
	if err := decodeBody(w, r, &req, true); err != nil {
		writeError(w, r, err)
		return
	}
	res, err := h.svc.Takeover(r.Context(), p, sidParam(r), req)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, res)
}

func (h *Handler) handleBtw(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	var req BtwRequest
	if err := decodeBody(w, r, &req, true); err != nil {
		writeError(w, r, err)
		return
	}
	res, err := h.svc.Btw(r.Context(), p, sidParam(r), req, idempotencyHeader(r))
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, res)
}

func (h *Handler) handleFork(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	var req ForkSessionRequest
	if err := decodeBody(w, r, &req, false); err != nil {
		writeError(w, r, err)
		return
	}
	res, err := h.svc.ForkSession(r.Context(), p, sidParam(r), req, idempotencyHeader(r))
	if err != nil {
		writeError(w, r, err)
		return
	}
	if res.Accepted {
		writeAccepted(w, r, res.Data)
		return
	}
	writeOK(w, r, res.Data)
}

func (h *Handler) handleCloseAgent(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	if err := h.svc.CloseAgent(r.Context(), p, chi.URLParam(r, "sid"), aidParam(r)); err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, map[string]any{"ok": true})
}

func (h *Handler) handleQueueOrder(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	var req QueueOrderRequest
	if err := decodeBody(w, r, &req, false); err != nil {
		writeError(w, r, err)
		return
	}
	res, err := h.svc.QueueOrder(r.Context(), p, chi.URLParam(r, "sid"), aidParam2(r, ":order"), req)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, res)
}

func aidParam2(r *http.Request, suffix string) string {
	return trimSuffixParam(r, "aid", suffix, ":close")
}

func (h *Handler) handleQueueAbort(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	res, err := h.svc.QueueAbort(r.Context(), p, chi.URLParam(r, "sid"), aidParam(r), promptParam(r))
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, res)
}

func (h *Handler) handleQueueMove(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	var req QueueMoveRequest
	if err := decodeBody(w, r, &req, true); err != nil {
		writeError(w, r, err)
		return
	}
	res, err := h.svc.QueueMove(r.Context(), p, chi.URLParam(r, "sid"), aidParam(r), promptParam(r), req)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, res)
}

func (h *Handler) handleSteerPrompts(w http.ResponseWriter, r *http.Request) {
	h.handleSteer(w, r, false)
}

func (h *Handler) handleSteerDirect(w http.ResponseWriter, r *http.Request) {
	h.handleSteer(w, r, true)
}

func (h *Handler) handleSteer(w http.ResponseWriter, r *http.Request, direct bool) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	body := map[string]any{}
	if err := decodeBody(w, r, &body, true); err != nil {
		writeError(w, r, err)
		return
	}
	data, err := h.svc.Steer(r.Context(), p, chi.URLParam(r, "sid"), body, direct)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, data)
}

func filterQuery(in url.Values, allowed ...string) url.Values {
	out := url.Values{}
	for _, k := range allowed {
		if vals, ok := in[k]; ok {
			for _, v := range vals {
				if v != "" {
					out.Add(k, v)
				}
			}
		}
	}
	return out
}

func (h *Handler) handleListPrompts(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	data, err := h.svc.ListPrompts(r.Context(), p, chi.URLParam(r, "session_id"))
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, data)
}

func (h *Handler) handleContextSummary(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	data, err := h.svc.GetContextSummary(r.Context(), p, chi.URLParam(r, "session_id"), r.URL.Query().Get("agent_id"))
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, data)
}

func (h *Handler) handleContextItems(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	q := filterQuery(r.URL.Query(), "agent_id", "role", "offset", "limit")
	data, err := h.svc.GetContextItems(r.Context(), p, chi.URLParam(r, "session_id"), q)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, data)
}

func (h *Handler) handleListAgentTurns(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	aid := strings.TrimSpace(chi.URLParam(r, "aid"))
	if aid == "" {
		writeError(w, r, invalidInputf("agent_id is required"))
		return
	}
	q := filterQuery(r.URL.Query(), "before_ordinal", "page_size")
	data, err := h.svc.GetAgentTurns(r.Context(), p, chi.URLParam(r, "sid"), aid, q)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, data)
}

func parseTurnNumber(raw string) (int, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, invalidInputf("turn_number is required")
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, invalidInputf("turn_number must be a non-negative integer")
		}
	}
	n, err := strconv.Atoi(s)
	if err != nil {
		return 0, invalidInputf("turn_number must be a non-negative integer")
	}
	return n, nil
}

func (h *Handler) handleFileHistoryChanges(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	turn, err := parseTurnNumber(r.URL.Query().Get("turn_number"))
	if err != nil {
		writeError(w, r, err)
		return
	}
	q := url.Values{}
	q.Set("turn_number", strconv.Itoa(turn))
	data, err := h.svc.GetFileHistoryChanges(r.Context(), p, chi.URLParam(r, "session_id"), q)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, data)
}

func (h *Handler) handleFileHistoryContent(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	in := r.URL.Query()
	turn, err := parseTurnNumber(in.Get("turn_number"))
	if err != nil {
		writeError(w, r, err)
		return
	}
	path := in.Get("path")
	if strings.TrimSpace(path) == "" {
		writeError(w, r, invalidInputf("path is required"))
		return
	}
	q := url.Values{}
	q.Set("turn_number", strconv.Itoa(turn))
	q.Set("path", path)
	if phase := strings.TrimSpace(in.Get("phase")); phase != "" {
		if phase != "start" && phase != "end" {
			writeError(w, r, invalidInputf("phase must be start or end"))
			return
		}
		q.Set("phase", phase)
	}
	data, err := h.svc.GetFileHistoryContent(r.Context(), p, chi.URLParam(r, "session_id"), q)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, data)
}

func (h *Handler) handleContextItem(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	q := filterQuery(r.URL.Query(), "agent_id")
	data, err := h.svc.GetContextItem(r.Context(), p, chi.URLParam(r, "session_id"), chi.URLParam(r, "item_id"), q)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, data)
}

func (h *Handler) handleSessionSkills(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	data, err := h.svc.ListSessionSkills(r.Context(), p, chi.URLParam(r, "session_id"))
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, data)
}

func (h *Handler) handleListSkills(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	q := filterQuery(r.URL.Query(), "source", "scope", "project_id")
	data, err := h.svc.ListSkills(r.Context(), p, q)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, data)
}

func (h *Handler) handleListModels(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	data, err := h.svc.ListModels(r.Context(), p)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, data)
}

func (h *Handler) handleGetSessionMedia(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	stream, err := h.svc.GetSessionMedia(
		r.Context(),
		p,
		chi.URLParam(r, "sid"),
		chi.URLParam(r, "file_id"),
		r.Header.Get("Range"),
		r.Header.Get("If-None-Match"),
	)
	if err != nil {
		writeError(w, r, err)
		return
	}
	defer stream.Body.Close()
	for _, k := range []string{
		"Content-Type", "Content-Disposition", "Content-Length",
		"Cache-Control", "ETag", "Accept-Ranges", "Content-Range", "Last-Modified",
	} {
		if v := stream.Header.Get(k); v != "" {
			w.Header().Set(k, v)
		}
	}
	if stream.StatusCode != http.StatusNotModified && w.Header().Get("Content-Type") == "" {
		w.Header().Set("Content-Type", "application/octet-stream")
	}
	if w.Header().Get("X-Request-ID") == "" {
		w.Header().Set("X-Request-ID", requestIDFor(r))
	}
	w.WriteHeader(stream.StatusCode)
	if r.Method != http.MethodHead && stream.StatusCode != http.StatusNotModified {
		_, _ = io.Copy(w, stream.Body)
	}
}

func (h *Handler) handleExportSession(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	stream, err := h.svc.ExportSession(r.Context(), p, chi.URLParam(r, "session_id"))
	if err != nil {
		writeError(w, r, err)
		return
	}
	defer stream.Body.Close()
	for _, k := range []string{"Content-Type", "Content-Disposition", "Content-Length", "Cache-Control"} {
		if v := stream.Header.Get(k); v != "" {
			w.Header().Set(k, v)
		}
	}
	if w.Header().Get("Content-Type") == "" {
		w.Header().Set("Content-Type", "application/zip")
	}
	if w.Header().Get("X-Request-ID") == "" {
		w.Header().Set("X-Request-ID", requestIDFor(r))
	}
	w.WriteHeader(stream.StatusCode)
	_, _ = io.Copy(w, stream.Body)
}
