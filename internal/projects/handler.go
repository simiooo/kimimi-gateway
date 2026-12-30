package projects

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/go-chi/chi/v5"
	"github.com/oklog/ulid/v2"

	"github.com/simiooo/kimimi-gateway/internal/locks"
	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/protocol"
)

const (
	maxRequestBodyBytes = 1 << 20
	maxRequestIDLen     = 128
)

// Handler serves the project/tenant workspace HTTP API under /api/v1.
type Handler struct {
	svc         *Service
	userFromReq func(r *http.Request) (tenancy.Principal, bool)
}

type responseEnvelope struct {
	Code      int            `json:"code"`
	Msg       string         `json:"msg"`
	Data      any            `json:"data,omitempty"`
	RequestID string         `json:"request_id"`
	Details   map[string]any `json:"details,omitempty"`
}

// NewHandler builds a chi.Router registering every Gateway project route under
// /api/v1. userFromReq extracts the authenticated principal from the request
// (in production pass auth.UserFromContext on r.Context()).
func NewHandler(svc *Service, userFromReq func(r *http.Request) (tenancy.Principal, bool)) http.Handler {
	h := &Handler{svc: svc, userFromReq: userFromReq}
	r := chi.NewRouter()
	r.Route("/api/v1", func(r chi.Router) {
		h.registerProjects(r)
		h.registerUI(r)
	})
	return r
}

// NewUIPreferencesHandler exposes only the ACL-filtered /api/v1/ui-preferences
// proxy so it can be mounted independently if the integrator prefers.
func NewUIPreferencesHandler(svc *Service, userFromReq func(r *http.Request) (tenancy.Principal, bool)) http.Handler {
	h := &Handler{svc: svc, userFromReq: userFromReq}
	r := chi.NewRouter()
	r.Route("/api/v1", func(r chi.Router) {
		h.registerUI(r)
	})
	return r
}

func (h *Handler) registerProjects(r chi.Router) {
	// Contract routes (protocol/openapi.yaml).
	r.Get("/projects", h.handleListProjects)
	r.Get("/projects/{workspace_id}/members", h.handleListMembers)
	r.Put("/projects/{workspace_id}/members/{user_id}", h.handlePutMember)
	r.Delete("/projects/{workspace_id}/members/{user_id}", h.handleDeleteMember)
	r.Get("/projects/{workspace_id}/join-requests", h.handleListJoinRequests)
	r.Post("/projects/{workspace_id}/join-requests", h.handleCreateJoinRequest)
	r.Post("/join-requests/{req_id}:approve", h.handleApproveJoinRequest)
	r.Post("/join-requests/{req_id}:reject", h.handleRejectJoinRequest)
	r.Post("/projects/{workspace_id}:archive", h.handleArchiveProject)
	r.Post("/projects/{workspace_id}:restore", h.handleRestoreProject)
	// RESTful project routes pending OpenAPI addition (see handoff report).
	r.Post("/projects", h.handleCreateProject)
	r.Get("/projects/{workspace_id}", h.handleGetProject)
	r.Patch("/projects/{workspace_id}", h.handleUpdateProject)
	r.Post("/projects/{workspace_id}:primary", h.handleSetPrimaryDir)
	r.Post("/projects/{workspace_id}:claim", h.handleClaimWorkspace)
	r.Get("/join-requests/mine", h.handleListMyJoinRequests)
	// Filesystem proxy routes matching the upstream kap-server names.
	r.Get("/fs:browse", h.handleBrowseFS)
	r.Get("/fs:home", h.handleHomeFS)
	r.Post("/fs:mkdir", h.handleMkdirFS)
	r.Post("/fs:suggest", h.handleSuggestFS)
	r.Get("/fs::browse", h.handleBrowseFS)
	r.Get("/fs::home", h.handleHomeFS)
	r.Post("/fs::mkdir", h.handleMkdirFS)
	r.Post("/fs::suggest", h.handleSuggestFS)
}

func (h *Handler) registerUI(r chi.Router) {
	r.Get("/ui-preferences", h.handleGetUIPreferences)
	r.Patch("/ui-preferences", h.handlePatchUIPreferences)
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

func writeOKDetails(w http.ResponseWriter, r *http.Request, data any, details map[string]any) {
	writeEnvelope(w, r, http.StatusOK, protocol.CodeSuccess, "ok", data, details)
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
	// tenancy/path errors.
	var pfe *tenancy.PathForbiddenError
	if errors.As(err, &pfe) {
		writeEnvelope(w, r, http.StatusForbidden, pfe.GatewayCode(), "path forbidden by policy", nil, map[string]any{"reason": pfe.Reason})
		return
	}
	if errors.Is(err, tenancy.ErrLastOwner) {
		writeEnvelope(w, r, http.StatusConflict, protocol.CodeFieldConflict, "cannot remove or demote the last project owner", nil, map[string]any{"reason": "LAST_OWNER"})
		return
	}
	if errors.Is(err, tenancy.ErrInvalidRole) {
		writeEnvelope(w, r, http.StatusBadRequest, protocol.CodeValidationFailed, "invalid role", nil, map[string]any{"reason": "INVALID_ROLE"})
		return
	}
	var mce *locks.MetadataConflictError
	if errors.As(err, &mce) {
		writeEnvelope(w, r, http.StatusConflict, mce.GatewayCode(), "metadata conflict", nil, map[string]any{
			"reason":       "METADATA_CONFLICT",
			"expected_rev": mce.ExpectedVersion,
			"current_rev":  mce.CurrentVersion,
			"entity_kind":  mce.EntityKind,
			"entity_id":    mce.EntityID,
			"field":        mce.Field,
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
	var dup *DuplicateDirError
	if errors.As(err, &dup) || errors.Is(err, ErrDuplicateDir) {
		details := map[string]any{"reason": "WORKSPACE_DUPLICATE_DIR"}
		if dup != nil {
			details["path"] = "additional_dirs." + strconv.Itoa(dup.Index)
			details["directory"] = dup.Directory
		}
		writeEnvelope(w, r, http.StatusBadRequest, 40006, "Duplicate source folder", nil, details)
		return
	}
	switch {
	case errors.Is(err, store.ErrIdempotencyKeyReused):
		writeEnvelope(w, r, http.StatusConflict, protocol.CodeIdempotencyKeyReused, "idempotency key reused with different request", nil, map[string]any{"reason": "IDEMPOTENCY_KEY_REUSED"})
	case errors.Is(err, ErrIdempotencyInProgress):
		writeEnvelope(w, r, http.StatusConflict, protocol.CodeIdempotencyKeyReused, "idempotent request still in progress", nil, map[string]any{"reason": "IN_PROGRESS"})
	case errors.Is(err, ErrDirNotFound), errors.Is(err, ErrDirNotDirectory):
		writeEnvelope(w, r, http.StatusNotFound, protocol.CodeFSPathNotFound, err.Error(), nil, map[string]any{"reason": "FS_PATH_NOT_FOUND"})
	case errors.Is(err, ErrWorkspaceNotFound):
		writeEnvelope(w, r, http.StatusNotFound, protocol.CodeWorkspaceNotFound, "workspace not found", nil, map[string]any{"reason": "WORKSPACE_NOT_FOUND"})
	case errors.Is(err, ErrProjectArchived):
		writeEnvelope(w, r, http.StatusForbidden, protocol.CodeTenantForbidden, "project is archived", nil, map[string]any{"reason": "PROJECT_ARCHIVED"})
	case errors.Is(err, ErrTenantForbidden):
		writeEnvelope(w, r, http.StatusForbidden, protocol.CodeTenantForbidden, "forbidden", nil, map[string]any{"reason": "TENANT_FORBIDDEN"})
	case errors.Is(err, ErrAlreadyMember):
		writeEnvelope(w, r, http.StatusConflict, protocol.CodeFieldConflict, "already a member", nil, map[string]any{"reason": "ALREADY_MEMBER"})
	case errors.Is(err, ErrUnclaimedProject):
		writeEnvelope(w, r, http.StatusForbidden, protocol.CodeTenantForbidden, "project is unclaimed", nil, map[string]any{"reason": "UNCLAIMED_PROJECT"})
	case errors.Is(err, ErrAlreadyClaimed):
		writeEnvelope(w, r, http.StatusConflict, protocol.CodeFieldConflict, "project already claimed", nil, map[string]any{"reason": "ALREADY_CLAIMED"})
	case errors.Is(err, ErrJoinRequestNotFound):
		writeEnvelope(w, r, http.StatusNotFound, 40400, "join request not found", nil, map[string]any{"reason": "JOIN_REQUEST_NOT_FOUND"})
	case errors.Is(err, ErrJoinRequestAlreadyDecided):
		writeEnvelope(w, r, http.StatusConflict, protocol.CodeFieldConflict, "join request already decided", nil, map[string]any{"reason": "JOIN_REQUEST_ALREADY_DECIDED"})
	case errors.Is(err, ErrUIPreferenceTypeMismatch):
		writeEnvelope(w, r, http.StatusBadRequest, protocol.CodeUIPreferenceTypeMismatch, "ui preference type mismatch", nil, map[string]any{"reason": "UI_PREFERENCE_TYPE_MISMATCH"})
	case errors.Is(err, ErrUIPreferenceKeyForbidden):
		writeEnvelope(w, r, http.StatusForbidden, protocol.CodeTenantForbidden, "ui preference key not allowed", nil, map[string]any{"reason": "UI_PREFERENCE_KEY_FORBIDDEN"})
	case errors.Is(err, ErrInvalidName), errors.Is(err, ErrInvalidInput):
		writeEnvelope(w, r, http.StatusBadRequest, protocol.CodeValidationFailed, "invalid input", nil, map[string]any{"reason": "VALIDATION_FAILED"})
	default:
		writeEnvelope(w, r, http.StatusInternalServerError, protocol.CodeInternalError, "internal error", nil, nil)
	}
}

func (h *Handler) handleListProjects(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	includeArchived := false
	if raw := strings.TrimSpace(r.URL.Query().Get("include_archived")); raw != "" {
		b, err := strconv.ParseBool(raw)
		if err != nil {
			writeError(w, r, invalidInputf("include_archived must be a boolean"))
			return
		}
		includeArchived = b
	}
	opts := ListOptions{IncludeArchived: includeArchived, Query: r.URL.Query().Get("query")}
	list, err := h.svc.ListProjects(r.Context(), p, opts)
	if err != nil {
		writeError(w, r, err)
		return
	}
	if list == nil {
		list = []ProjectSummary{}
	}
	writeOK(w, r, ProjectList{Projects: list})
}

func (h *Handler) handleCreateProject(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	var input CreateProjectInput
	if err := decodeBody(w, r, &input, false); err != nil {
		writeError(w, r, err)
		return
	}
	if key := idempotencyHeader(r); key != "" {
		input.IdempotencyKey = key
	}
	summary, err := h.svc.CreateProject(r.Context(), p, input)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, summary)
}

func (h *Handler) handleGetProject(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	wsID := chi.URLParam(r, "workspace_id")
	detail, err := h.svc.GetProject(r.Context(), p, wsID)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, detail)
}

func (h *Handler) handleUpdateProject(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	wsID := chi.URLParam(r, "workspace_id")
	var input UpdateProjectInput
	if err := decodeBody(w, r, &input, false); err != nil {
		writeError(w, r, err)
		return
	}
	if key := idempotencyHeader(r); key != "" {
		input.IdempotencyKey = key
	}
	summary, err := h.svc.UpdateProject(r.Context(), p, wsID, input)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, summary)
}

func (h *Handler) handleSetPrimaryDir(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	wsID := chi.URLParam(r, "workspace_id")
	var body struct {
		Path string `json:"path"`
	}
	if err := decodeBody(w, r, &body, false); err != nil {
		writeError(w, r, err)
		return
	}
	summary, err := h.svc.SetPrimaryDir(r.Context(), p, wsID, body.Path)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, summary)
}

func (h *Handler) handleClaimWorkspace(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	wsID := chi.URLParam(r, "workspace_id")
	var body ClaimWorkspaceRequest
	if err := decodeBody(w, r, &body, true); err != nil {
		writeError(w, r, err)
		return
	}
	members := make(map[string]tenancy.Role, len(body.Members))
	for uid, role := range body.Members {
		members[uid] = tenancy.Role(role)
	}
	if err := h.svc.ClaimWorkspace(r.Context(), p, wsID, body.OwnerUserID, members); err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, map[string]any{"workspace_id": wsID, "claimed": true})
}

func (h *Handler) handleListMembers(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	wsID := chi.URLParam(r, "workspace_id")
	list, err := h.svc.ListMembers(r.Context(), p, wsID)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, list)
}

func (h *Handler) handlePutMember(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	wsID := chi.URLParam(r, "workspace_id")
	userID := chi.URLParam(r, "user_id")
	var body struct {
		Role string `json:"role"`
	}
	if err := decodeBody(w, r, &body, false); err != nil {
		writeError(w, r, err)
		return
	}
	member, err := h.svc.PutMember(r.Context(), p, wsID, userID, tenancy.Role(body.Role))
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, member)
}

func (h *Handler) handleDeleteMember(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	wsID := chi.URLParam(r, "workspace_id")
	userID := chi.URLParam(r, "user_id")
	if err := h.svc.RemoveMember(r.Context(), p, wsID, userID); err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, map[string]any{"ok": true})
}

func (h *Handler) handleListJoinRequests(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	wsID := chi.URLParam(r, "workspace_id")
	list, err := h.svc.ListJoinRequests(r.Context(), p, wsID, r.URL.Query().Get("status"))
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, list)
}

func (h *Handler) handleCreateJoinRequest(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	wsID := chi.URLParam(r, "workspace_id")
	var body struct {
		Message       string `json:"message"`
		RequestedRole string `json:"requested_role"`
		Role          string `json:"role"`
	}
	if err := decodeBody(w, r, &body, true); err != nil {
		writeError(w, r, err)
		return
	}
	role := body.RequestedRole
	if strings.TrimSpace(role) == "" {
		role = body.Role
	}
	jr, err := h.svc.CreateJoinRequest(r.Context(), p, wsID, role, body.Message, idempotencyHeader(r))
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, jr)
}

func (h *Handler) handleListMyJoinRequests(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	list, err := h.svc.ListMyJoinRequests(r.Context(), p)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, map[string]any{"requests": list})
}

func (h *Handler) handleApproveJoinRequest(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	reqID := chi.URLParam(r, "req_id")
	jr, err := h.svc.ApproveJoinRequest(r.Context(), p, reqID)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, jr)
}

func (h *Handler) handleRejectJoinRequest(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	reqID := chi.URLParam(r, "req_id")
	jr, err := h.svc.RejectJoinRequest(r.Context(), p, reqID)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, jr)
}

func (h *Handler) handleArchiveProject(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	wsID := chi.URLParam(r, "workspace_id")
	res, err := h.svc.ArchiveProject(r.Context(), p, wsID)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, res)
}

func (h *Handler) handleRestoreProject(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	wsID := chi.URLParam(r, "workspace_id")
	res, err := h.svc.RestoreProject(r.Context(), p, wsID)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, res)
}

func (h *Handler) handleBrowseFS(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	res, err := h.svc.BrowseFS(r.Context(), p, r.URL.Query().Get("path"))
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, res)
}

func (h *Handler) handleHomeFS(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	res, err := h.svc.HomeFS(r.Context(), p)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, res)
}

func (h *Handler) handleMkdirFS(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	var body struct {
		Path       string `json:"path"`
		ParentPath string `json:"parent_path"`
		Name       string `json:"name"`
	}
	if err := decodeBody(w, r, &body, false); err != nil {
		writeError(w, r, err)
		return
	}
	var parent, name string
	if body.ParentPath != "" || body.Name != "" {
		parent, name = body.ParentPath, body.Name
	} else {
		if strings.TrimSpace(body.Path) == "" {
			writeError(w, r, invalidInputf("path or parent_path+name is required"))
			return
		}
		parent = filepath.Dir(body.Path)
		name = filepath.Base(body.Path)
	}
	res, err := h.svc.MkdirFS(r.Context(), p, parent, name)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, res)
}

func (h *Handler) handleSuggestFS(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	var body struct {
		Roots  []string `json:"roots"`
		Query  string   `json:"query"`
		Limit  int      `json:"limit"`
		Stream bool     `json:"stream"`
	}
	if err := decodeBody(w, r, &body, false); err != nil {
		writeError(w, r, err)
		return
	}
	// stream is forced false by SuggestFS regardless of the request flag.
	res, err := h.svc.SuggestFS(r.Context(), p, body.Roots, body.Query, body.Limit)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, res)
}

func (h *Handler) handleGetUIPreferences(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	prefs, err := h.svc.GetUIPreferences(r.Context(), p)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOK(w, r, prefs)
}

func (h *Handler) handlePatchUIPreferences(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requirePrincipal(w, r)
	if !ok {
		return
	}
	var req PatchUIPreferencesRequest
	if err := decodeBody(w, r, &req, false); err != nil {
		writeError(w, r, err)
		return
	}
	res, err := h.svc.PatchUIPreferences(r.Context(), p, req)
	if err != nil {
		writeError(w, r, err)
		return
	}
	var details map[string]any
	if res.IgnoredOps > 0 {
		details = map[string]any{"ignored_ops": res.IgnoredOps}
	}
	writeOKDetails(w, r, res, details)
}
