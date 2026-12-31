// Package permadmin serves Gateway system-admin endpoints for instance-level
// permission policies, per-user access policies and user groups. Group and
// per-user rules are enforced centrally by tenancy.Resolver.Resolve.
package permadmin

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/oklog/ulid/v2"

	"github.com/simiooo/kimimi-gateway/internal/auth"
	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/protocol"
)

type Store interface {
	GetInstancePolicy(ctx context.Context) (string, error)
	SetInstancePolicy(ctx context.Context, policy string, nowMs int64) error
	GetPermissionOverview(ctx context.Context) (store.PermissionOverview, error)
	ListUserGroups(ctx context.Context) ([]store.UserGroupInfo, error)
	GetUserGroup(ctx context.Context, groupID string) (store.UserGroupInfo, error)
	CreateUserGroup(ctx context.Context, groupID, name, description string, nowMs int64) (store.UserGroupInfo, error)
	UpdateUserGroup(ctx context.Context, groupID, name, description string, nowMs int64) (store.UserGroupInfo, error)
	DeleteUserGroup(ctx context.Context, groupID string) error
	ReplaceGroupMembers(ctx context.Context, groupID string, userIDs []string, nowMs int64) (store.UserGroupInfo, error)
	SetGroupProjectRole(ctx context.Context, groupID, workspaceID string, role tenancy.Role, nowMs int64) error
	SetGroupSessionRole(ctx context.Context, groupID, sessionID string, role tenancy.Role, nowMs int64) error
	SetUserPolicy(ctx context.Context, userID string, p tenancy.UserPolicy, nowMs int64) (tenancy.UserPolicy, error)
}

type Config struct {
	Store       Store
	Resolver    *tenancy.Resolver
	UserFromReq func(r *http.Request) (tenancy.Principal, bool)
	NowMs       func() int64
}

type Handler struct {
	cfg Config
	mu  sync.Mutex
}

func NewHandler(cfg Config) chi.Router {
	if cfg.NowMs == nil {
		cfg.NowMs = func() int64 { return time.Now().UnixMilli() }
	}
	h := &Handler{cfg: cfg}
	r := chi.NewRouter()
	r.Route("/api/v1/admin/permissions", func(r chi.Router) {
		r.Use(h.requireAdmin)
		r.Get("/overview", h.handleOverview)
		r.Put("/policy", h.handlePutInstancePolicy)
		r.Put("/users/{user_id}/policy", h.handlePutUserPolicy)

		r.Get("/groups", h.handleListGroups)
		r.Post("/groups", h.handleCreateGroup)
		r.Put("/groups/{group_id}", h.handleUpdateGroup)
		r.Delete("/groups/{group_id}", h.handleDeleteGroup)
		r.Put("/groups/{group_id}/members", h.handleReplaceGroupMembers)
		r.Put("/groups/{group_id}/projects/{workspace_id}", h.handleSetGroupProjectRole)
		r.Put("/groups/{group_id}/sessions/{session_id}", h.handleSetGroupSessionRole)
	})
	return r
}

func (h *Handler) requireAdmin(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var p tenancy.Principal
		ok := false
		if h.cfg.UserFromReq != nil {
			p, ok = h.cfg.UserFromReq(r)
		} else {
			p, ok = auth.UserFromContext(r.Context())
		}
		if !ok || strings.TrimSpace(p.UserID) == "" {
			writeJSON(w, r, http.StatusUnauthorized, 40100, "authentication required", nil, map[string]any{"reason": "UNAUTHORIZED"})
			return
		}
		if !p.IsAdmin() {
			writeJSON(w, r, http.StatusForbidden, protocol.CodeTenantForbidden, "admin role required", nil, map[string]any{"reason": "ADMIN_REQUIRED"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, r *http.Request, status, code int, msg string, data any, details map[string]any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"code": code, "msg": msg, "data": data, "details": details,
	})
}

func writeOK(w http.ResponseWriter, r *http.Request, data any) {
	writeJSON(w, r, http.StatusOK, protocol.CodeSuccess, "ok", data, nil)
}

func decodeBody(w http.ResponseWriter, r *http.Request, out any) bool {
	if r.Body == nil {
		writeJSON(w, r, http.StatusBadRequest, protocol.CodeValidationFailed, "JSON object body is required", nil, map[string]any{"reason": "VALIDATION_FAILED"})
		return false
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 2<<20))
	if err != nil || len(strings.TrimSpace(string(raw))) == 0 {
		writeJSON(w, r, http.StatusBadRequest, protocol.CodeValidationFailed, "invalid JSON body", nil, map[string]any{"reason": "VALIDATION_FAILED"})
		return false
	}
	if err := json.Unmarshal(raw, out); err != nil {
		writeJSON(w, r, http.StatusBadRequest, protocol.CodeValidationFailed, "invalid JSON body", nil, map[string]any{"reason": "VALIDATION_FAILED"})
		return false
	}
	return true
}

func mapStoreError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, store.ErrGroupNotFound):
		writeJSON(w, r, http.StatusNotFound, 40415, "user group not found", nil, map[string]any{"reason": "GROUP_NOT_FOUND"})
	case errors.Is(err, store.ErrGroupNameTaken):
		writeJSON(w, r, http.StatusConflict, 40922, "group name already exists", nil, map[string]any{"reason": "GROUP_NAME_EXISTS"})
	case errors.Is(err, store.ErrGroupRoleInvalid), errors.Is(err, store.ErrUserPolicyInvalid), errors.Is(err, tenancy.ErrInvalidUnclaimedPolicy):
		writeJSON(w, r, http.StatusBadRequest, protocol.CodeValidationFailed, "invalid role or policy value", nil, map[string]any{"reason": "VALIDATION_FAILED"})
	case errors.Is(err, store.ErrGroupUserInvalid):
		writeJSON(w, r, http.StatusBadRequest, protocol.CodeValidationFailed, "group member user does not exist", nil, map[string]any{"reason": "GROUP_USER_INVALID"})
	case errors.Is(err, store.ErrPolicyUserNotFound):
		writeJSON(w, r, http.StatusNotFound, 40105, "user not found", nil, map[string]any{"reason": "USER_NOT_FOUND"})
	default:
		writeJSON(w, r, http.StatusInternalServerError, protocol.CodeInternalError, "internal error", nil, nil)
	}
}

func (h *Handler) handleOverview(w http.ResponseWriter, r *http.Request) {
	ov, err := h.cfg.Store.GetPermissionOverview(r.Context())
	if err != nil {
		mapStoreError(w, r, err)
		return
	}
	policy := ov.UnclaimedPolicy
	if h.cfg.Resolver != nil {
		policy = h.cfg.Resolver.UnclaimedPolicy()
	}
	writeOK(w, r, map[string]any{
		"policy":              map[string]any{"unclaimed_policy": policy},
		"groups":              ov.Groups,
		"user_policies":       ov.UserPolicies,
		"user_project_roles":  ov.UserProjectRoles,
		"group_project_roles": ov.GroupProjectRoles,
		"workspace_ids":       ov.WorkspaceIDs,
		"workspace_names":     ov.WorkspaceNames,
	})
}

func (h *Handler) handlePutInstancePolicy(w http.ResponseWriter, r *http.Request) {
	var body struct {
		UnclaimedPolicy string `json:"unclaimed_policy"`
	}
	if !decodeBody(w, r, &body) {
		return
	}
	body.UnclaimedPolicy = strings.TrimSpace(body.UnclaimedPolicy)
	if body.UnclaimedPolicy == "" || tenancy.ValidateUnclaimedPolicy(body.UnclaimedPolicy) != nil {
		writeJSON(w, r, http.StatusBadRequest, protocol.CodeValidationFailed, "invalid unclaimed_policy", nil, map[string]any{"reason": "VALIDATION_FAILED"})
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := h.cfg.Store.SetInstancePolicy(r.Context(), body.UnclaimedPolicy, h.cfg.NowMs()); err != nil {
		mapStoreError(w, r, err)
		return
	}
	if h.cfg.Resolver != nil {
		if err := h.cfg.Resolver.SetUnclaimedPolicy(body.UnclaimedPolicy); err != nil {
			writeJSON(w, r, http.StatusInternalServerError, protocol.CodeInternalError, "policy update failed", nil, nil)
			return
		}
	}
	writeOK(w, r, map[string]any{"unclaimed_policy": body.UnclaimedPolicy})
}

func (h *Handler) handlePutUserPolicy(w http.ResponseWriter, r *http.Request) {
	uid := chi.URLParam(r, "user_id")
	var body struct {
		AccessMode      string `json:"access_mode"`
		UnclaimedPolicy string `json:"unclaimed_policy"`
	}
	if !decodeBody(w, r, &body) {
		return
	}
	up, err := h.cfg.Store.SetUserPolicy(r.Context(), uid, tenancy.UserPolicy{
		AccessMode: body.AccessMode, UnclaimedPolicy: body.UnclaimedPolicy,
	}, h.cfg.NowMs())
	if err != nil {
		mapStoreError(w, r, err)
		return
	}
	writeOK(w, r, map[string]any{"user_id": uid, "access_mode": up.AccessMode, "unclaimed_policy": up.UnclaimedPolicy})
}

func (h *Handler) handleListGroups(w http.ResponseWriter, r *http.Request) {
	groups, err := h.cfg.Store.ListUserGroups(r.Context())
	if err != nil {
		mapStoreError(w, r, err)
		return
	}
	writeOK(w, r, map[string]any{"items": groups})
}

func (h *Handler) handleCreateGroup(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name        string `json:"name"`
		Description string `json:"description"`
	}
	if !decodeBody(w, r, &body) {
		return
	}
	name := strings.TrimSpace(body.Name)
	if name == "" || len([]rune(name)) > 64 || len([]rune(body.Description)) > 500 {
		writeJSON(w, r, http.StatusBadRequest, protocol.CodeValidationFailed, "invalid group name or description", nil, map[string]any{"reason": "VALIDATION_FAILED"})
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	g, err := h.cfg.Store.CreateUserGroup(r.Context(), ulid.Make().String(), name, strings.TrimSpace(body.Description), h.cfg.NowMs())
	if err != nil {
		mapStoreError(w, r, err)
		return
	}
	writeJSON(w, r, http.StatusCreated, protocol.CodeSuccess, "ok", g, nil)
}

func (h *Handler) handleUpdateGroup(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name        string `json:"name"`
		Description string `json:"description"`
	}
	if !decodeBody(w, r, &body) {
		return
	}
	name := strings.TrimSpace(body.Name)
	if name == "" || len([]rune(name)) > 64 || len([]rune(body.Description)) > 500 {
		writeJSON(w, r, http.StatusBadRequest, protocol.CodeValidationFailed, "invalid group name or description", nil, map[string]any{"reason": "VALIDATION_FAILED"})
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	g, err := h.cfg.Store.UpdateUserGroup(r.Context(), chi.URLParam(r, "group_id"), name, strings.TrimSpace(body.Description), h.cfg.NowMs())
	if err != nil {
		mapStoreError(w, r, err)
		return
	}
	writeOK(w, r, g)
}

func (h *Handler) handleDeleteGroup(w http.ResponseWriter, r *http.Request) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := h.cfg.Store.DeleteUserGroup(r.Context(), chi.URLParam(r, "group_id")); err != nil {
		mapStoreError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) handleReplaceGroupMembers(w http.ResponseWriter, r *http.Request) {
	var body struct {
		UserIDs *[]string `json:"user_ids"`
	}
	if !decodeBody(w, r, &body) {
		return
	}
	if body.UserIDs == nil {
		writeJSON(w, r, http.StatusBadRequest, protocol.CodeValidationFailed, "user_ids array is required", nil, map[string]any{"reason": "VALIDATION_FAILED"})
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	g, err := h.cfg.Store.ReplaceGroupMembers(r.Context(), chi.URLParam(r, "group_id"), *body.UserIDs, h.cfg.NowMs())
	if err != nil {
		mapStoreError(w, r, err)
		return
	}
	writeOK(w, r, g)
}

func parseGroupRole(raw string) (tenancy.Role, bool) {
	switch strings.TrimSpace(raw) {
	case "", "none":
		return tenancy.RoleNone, true
	case "viewer":
		return tenancy.RoleViewer, true
	case "editor":
		return tenancy.RoleEditor, true
	default:
		return tenancy.RoleNone, false
	}
}

func (h *Handler) handleSetGroupProjectRole(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Role string `json:"role"`
	}
	if !decodeBody(w, r, &body) {
		return
	}
	role, ok := parseGroupRole(body.Role)
	if !ok {
		writeJSON(w, r, http.StatusBadRequest, protocol.CodeValidationFailed, "group role must be viewer, editor or empty", nil, map[string]any{"reason": "VALIDATION_FAILED"})
		return
	}
	ws := chi.URLParam(r, "workspace_id")
	gid := chi.URLParam(r, "group_id")
	if ws == "" || gid == "" {
		writeJSON(w, r, http.StatusBadRequest, protocol.CodeValidationFailed, "workspace_id is required", nil, map[string]any{"reason": "VALIDATION_FAILED"})
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := h.cfg.Store.SetGroupProjectRole(r.Context(), gid, ws, role, h.cfg.NowMs()); err != nil {
		mapStoreError(w, r, err)
		return
	}
	writeOK(w, r, map[string]any{"workspace_id": ws, "group_id": gid, "role": string(role)})
}

func (h *Handler) handleSetGroupSessionRole(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Role string `json:"role"`
	}
	if !decodeBody(w, r, &body) {
		return
	}
	role, ok := parseGroupRole(body.Role)
	if !ok {
		writeJSON(w, r, http.StatusBadRequest, protocol.CodeValidationFailed, "group role must be viewer, editor or empty", nil, map[string]any{"reason": "VALIDATION_FAILED"})
		return
	}
	sid := chi.URLParam(r, "session_id")
	gid := chi.URLParam(r, "group_id")
	if sid == "" || gid == "" {
		writeJSON(w, r, http.StatusBadRequest, protocol.CodeValidationFailed, "session_id is required", nil, map[string]any{"reason": "VALIDATION_FAILED"})
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := h.cfg.Store.SetGroupSessionRole(r.Context(), gid, sid, role, h.cfg.NowMs()); err != nil {
		mapStoreError(w, r, err)
		return
	}
	writeOK(w, r, map[string]any{"session_id": sid, "group_id": gid, "role": string(role)})
}
