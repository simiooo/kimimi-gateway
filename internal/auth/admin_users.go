package auth

import (
	"context"
	"net/http"
	"strconv"
	"strings"

	"github.com/go-chi/chi/v5"
	"github.com/oklog/ulid/v2"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

const (
	defaultAdminUsersLimit = 100
	maxAdminUsersLimit     = 200
)

// adminUserDTO is the safe admin-facing user projection. It must never carry
// password_hash.
type adminUserDTO struct {
	UserID      string `json:"user_id"`
	Username    string `json:"username"`
	SystemRole  string `json:"system_role"`
	Disabled    bool   `json:"disabled"`
	CreatedAtMs int64  `json:"created_at_ms"`
	UpdatedAtMs int64  `json:"updated_at_ms"`
}

func adminUserToDTO(u *User) adminUserDTO {
	if u == nil {
		return adminUserDTO{}
	}
	return adminUserDTO{
		UserID:      u.UserID,
		Username:    u.Username,
		SystemRole:  string(u.SystemRole),
		Disabled:    u.Disabled,
		CreatedAtMs: u.CreatedAtMs,
		UpdatedAtMs: u.UpdatedAtMs,
	}
}

// ListUsersForAdmin returns one page of users ordered by created_at_ms then
// user_id ascending, plus the total user count.
func (s *Service) ListUsersForAdmin(ctx context.Context, actor tenancy.Principal, limit, offset int) ([]*User, int, error) {
	if !actor.IsAdmin() {
		return nil, 0, ErrForbidden
	}
	if limit <= 0 {
		limit = defaultAdminUsersLimit
	}
	if limit > maxAdminUsersLimit {
		limit = maxAdminUsersLimit
	}
	if offset < 0 {
		offset = 0
	}
	users, err := s.repo.ListUsers(ctx, limit, offset)
	if err != nil {
		return nil, 0, err
	}
	total, err := s.repo.CountUsers(ctx)
	if err != nil {
		return nil, 0, err
	}
	return users, total, nil
}

// CreateUserForAdmin creates a user account directly (no invite code).
func (s *Service) CreateUserForAdmin(ctx context.Context, actor tenancy.Principal, username, password string, role tenancy.SystemRole) (*User, error) {
	if !actor.IsAdmin() {
		return nil, ErrForbidden
	}
	username, err := normalizeUsername(username)
	if err != nil {
		return nil, err
	}
	if err := validatePassword(password); err != nil {
		return nil, err
	}
	roleStr := strings.TrimSpace(string(role))
	if roleStr == "" {
		roleStr = string(tenancy.SystemRoleMember)
	}
	if roleStr != string(tenancy.SystemRoleAdmin) && roleStr != string(tenancy.SystemRoleMember) {
		return nil, invalidInput("INVALID_SYSTEM_ROLE", "system_role must be admin or member")
	}
	hash, err := HashPassword(password, s.passwordParams)
	if err != nil {
		return nil, err
	}
	nowMs := s.nowMs()
	user := &User{
		UserID:       ulid.Make().String(),
		Username:     username,
		PasswordHash: hash,
		SystemRole:   tenancy.SystemRole(roleStr),
		Disabled:     false,
		CreatedAtMs:  nowMs,
		UpdatedAtMs:  nowMs,
	}
	s.adminMu.Lock()
	defer s.adminMu.Unlock()
	if err := s.repo.CreateUser(ctx, user); err != nil {
		return nil, err
	}
	return user, nil
}

// UpdateUserForAdmin updates a user's system role and/or disabled flag while
// enforcing the last-active-admin and self-disable guards. The read-check-
// write sequence runs under adminMu so concurrent admin mutations cannot both
// drop the last active admin.
func (s *Service) UpdateUserForAdmin(ctx context.Context, actor tenancy.Principal, userID string, role *tenancy.SystemRole, disabled *bool) (*User, error) {
	if !actor.IsAdmin() {
		return nil, ErrForbidden
	}
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return nil, invalidInput("USER_ID_REQUIRED", "user_id is required")
	}
	if role == nil && disabled == nil {
		return nil, invalidInput("INVALID_INPUT", "at least one of system_role or disabled is required")
	}
	var normalizedRole *tenancy.SystemRole
	if role != nil {
		roleStr := strings.TrimSpace(string(*role))
		if roleStr != string(tenancy.SystemRoleAdmin) && roleStr != string(tenancy.SystemRoleMember) {
			return nil, invalidInput("INVALID_SYSTEM_ROLE", "system_role must be admin or member")
		}
		sr := tenancy.SystemRole(roleStr)
		normalizedRole = &sr
	}

	s.adminMu.Lock()
	defer s.adminMu.Unlock()

	target, err := s.repo.GetUserByID(ctx, userID)
	if err != nil {
		return nil, err
	}
	if target == nil {
		return nil, ErrUserNotFound
	}
	if disabled != nil && *disabled && userID == actor.UserID {
		return nil, ErrCannotDisableSelf
	}

	newRole := target.SystemRole
	if normalizedRole != nil {
		newRole = *normalizedRole
	}
	newDisabled := target.Disabled
	if disabled != nil {
		newDisabled = *disabled
	}
	wasActiveAdmin := target.SystemRole == tenancy.SystemRoleAdmin && !target.Disabled
	willBeActiveAdmin := newRole == tenancy.SystemRoleAdmin && !newDisabled
	if wasActiveAdmin && !willBeActiveAdmin {
		activeAdmins, err := s.repo.CountActiveAdmins(ctx)
		if err != nil {
			return nil, err
		}
		if activeAdmins <= 1 {
			return nil, ErrLastAdminProtected
		}
	}

	nowMs := s.nowMs()
	updated, err := s.repo.UpdateUserAccount(ctx, userID, normalizedRole, disabled, nowMs)
	if err != nil {
		return nil, err
	}
	if updated == nil {
		return nil, ErrUserNotFound
	}
	roleChanged := updated.SystemRole != target.SystemRole
	disabledNow := disabled != nil && *disabled
	if roleChanged || disabledNow {
		if err := s.repo.RevokeAllUserRefreshTokens(ctx, userID, nowMs); err != nil {
			return nil, err
		}
		s.purgeRefreshGraceForUser(userID)
	}
	return updated, nil
}

// ResetPasswordForAdmin replaces a user's password hash and revokes all of
// their refresh tokens (every device must log in again).
func (s *Service) ResetPasswordForAdmin(ctx context.Context, actor tenancy.Principal, userID, newPassword string) (*User, error) {
	if !actor.IsAdmin() {
		return nil, ErrForbidden
	}
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return nil, invalidInput("USER_ID_REQUIRED", "user_id is required")
	}
	if err := validatePassword(newPassword); err != nil {
		return nil, err
	}
	hash, err := HashPassword(newPassword, s.passwordParams)
	if err != nil {
		return nil, err
	}

	s.adminMu.Lock()
	defer s.adminMu.Unlock()

	target, err := s.repo.GetUserByID(ctx, userID)
	if err != nil {
		return nil, err
	}
	if target == nil {
		return nil, ErrUserNotFound
	}
	nowMs := s.nowMs()
	if err := s.repo.UpdateUserPassword(ctx, userID, hash, nowMs); err != nil {
		return nil, err
	}
	if err := s.repo.RevokeAllUserRefreshTokens(ctx, userID, nowMs); err != nil {
		return nil, err
	}
	s.purgeRefreshGraceForUser(userID)
	updated, err := s.repo.GetUserByID(ctx, userID)
	if err != nil {
		return nil, err
	}
	if updated == nil {
		return nil, ErrUserNotFound
	}
	return updated, nil
}

func (h *Handler) handleAdminListUsers(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.requireAdmin(w, r)
	if !ok {
		return
	}
	limit := defaultAdminUsersLimit
	offset := 0
	q := r.URL.Query()
	if raw := strings.TrimSpace(q.Get("limit")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			limit = n
		}
	}
	if raw := strings.TrimSpace(q.Get("offset")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n >= 0 {
			offset = n
		}
	}
	if limit > maxAdminUsersLimit {
		limit = maxAdminUsersLimit
	}
	users, total, err := h.svc.ListUsersForAdmin(r.Context(), principal, limit, offset)
	if err != nil {
		h.writeErr(w, r, err)
		return
	}
	items := make([]adminUserDTO, 0, len(users))
	for _, u := range users {
		items = append(items, adminUserToDTO(u))
	}
	h.writeOK(w, r, map[string]any{"items": items, "total": total})
}

func (h *Handler) handleAdminCreateUser(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.requireAdmin(w, r)
	if !ok {
		return
	}
	var req struct {
		Username   string `json:"username"`
		Password   string `json:"password"`
		SystemRole string `json:"system_role"`
	}
	if err := h.decodeBody(w, r, &req, false); err != nil {
		h.writeErr(w, r, err)
		return
	}
	user, err := h.svc.CreateUserForAdmin(r.Context(), principal, req.Username, req.Password, tenancy.SystemRole(req.SystemRole))
	if err != nil {
		h.writeErr(w, r, err)
		return
	}
	h.writeOK(w, r, adminUserToDTO(user))
}

func (h *Handler) handleAdminUpdateUser(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.requireAdmin(w, r)
	if !ok {
		return
	}
	userID := strings.TrimSpace(chi.URLParam(r, "user_id"))
	var req struct {
		SystemRole *string `json:"system_role"`
		Disabled   *bool   `json:"disabled"`
	}
	if err := h.decodeBody(w, r, &req, false); err != nil {
		h.writeErr(w, r, err)
		return
	}
	var role *tenancy.SystemRole
	if req.SystemRole != nil {
		sr := tenancy.SystemRole(*req.SystemRole)
		role = &sr
	}
	user, err := h.svc.UpdateUserForAdmin(r.Context(), principal, userID, role, req.Disabled)
	if err != nil {
		h.writeErr(w, r, err)
		return
	}
	h.writeOK(w, r, adminUserToDTO(user))
}

func (h *Handler) handleAdminResetUserPassword(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.requireAdmin(w, r)
	if !ok {
		return
	}
	userID := strings.TrimSpace(chi.URLParam(r, "user_id"))
	var req struct {
		NewPassword string `json:"new_password"`
	}
	if err := h.decodeBody(w, r, &req, false); err != nil {
		h.writeErr(w, r, err)
		return
	}
	user, err := h.svc.ResetPasswordForAdmin(r.Context(), principal, userID, req.NewPassword)
	if err != nil {
		h.writeErr(w, r, err)
		return
	}
	h.writeOK(w, r, adminUserToDTO(user))
}
