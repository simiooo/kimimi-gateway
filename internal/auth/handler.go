package auth

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/oklog/ulid/v2"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/protocol"
)

// Gateway auth error codes. All codes are integers in the response envelope;
// human-readable string reasons belong in details.reason, never in code
// (PLAN §22.2(A)(4), §22.4, §22.6).
const (
	// CodeValidationFailed (HTTP 400): malformed JSON / missing or invalid
	// parameters / weak password / wrong old password.
	CodeValidationFailed = protocol.CodeValidationFailed // 40001
	// CodeUsernameTaken (HTTP 409): registration username already exists.
	CodeUsernameTaken = 40002
	// CodeInvalidCredentials (HTTP 401): wrong username/password, invalid
	// bootstrap token, or missing/invalid access token (middleware).
	CodeInvalidCredentials = 40101
	// CodeInvalidRefreshToken (HTTP 401): refresh token unknown, expired,
	// revoked or reuse-detected (reuse revokes all user refresh tokens).
	CodeInvalidRefreshToken = 40102
	// CodeInviteInvalid (HTTP 403): invite code invalid, revoked, expired or
	// exhausted (details.reason distinguishes INVITE_INVALID/EXPIRED/EXHAUSTED).
	CodeInviteInvalid = 40103
	// CodeBootstrapClosed (HTTP 404): first admin already exists / bootstrap
	// token removed; route is permanently closed (PLAN §22.6).
	CodeBootstrapClosed = 40104
	// CodeUserNotFound (HTTP 404): admin account-management target user does
	// not exist (details.reason=USER_NOT_FOUND). Never HTTP 401 (40105 is not
	// a token-expiry code).
	CodeUserNotFound = 40105
	// CodeLastAdminProtected (HTTP 409): operation would revoke or disable the
	// last active system admin (details.reason=LAST_ADMIN_PROTECTED).
	CodeLastAdminProtected = 40106
	// CodeCannotDisableSelf (HTTP 409): admin tried to disable their own
	// account (details.reason=CANNOT_DISABLE_SELF).
	CodeCannotDisableSelf = 40107
	// CodeRouteNotFound (HTTP 404): unknown route under the auth handler.
	CodeRouteNotFound = 40400
	// CodeMethodNotAllowed (HTTP 405): unsupported HTTP method.
	CodeMethodNotAllowed = 40500
	// CodeRateLimited (HTTP 429): per-username login cooldown. Deliberately
	// NOT 42901: upstream 42901 (AUTH_RATE_LIMIT) triggers a 65s all-host
	// ban on clients (PLAN §4.4), so the gateway's own login limiter uses
	// its own code and a Retry-After header instead.
	CodeRateLimited = 42910
	// CodeForbiddenAdmin is re-exported from protocol.CodeTenantForbidden
	// (HTTP 403) for non-admin access to /api/v1/admin/* routes.
	CodeForbiddenAdmin = protocol.CodeTenantForbidden // 42010
)

const (
	// DefaultMaxBodyBytes caps JSON request bodies on auth routes (64 KiB).
	DefaultMaxBodyBytes int64 = 64 * 1024
	maxRequestIDLen           = 128
	// maxInviteListLimit caps the invite list page size.
	maxInviteListLimit = 200
)

var (
	errBodyTooLarge = errors.New("auth: request body too large")
	errInvalidJSON  = errors.New("auth: invalid request body")
)

// Handler serves the auth HTTP API. All routes are mounted with the full
// /api/v1 prefix inside the returned chi.Router, so callers can simply do
// mux.Mount("/", auth.NewHandler(svc)).
type Handler struct {
	svc          *Service
	maxBodyBytes int64
}

// HandlerOption configures a Handler.
type HandlerOption func(*Handler)

// WithMaxBodyBytes overrides the JSON body size limit (default 64 KiB).
func WithMaxBodyBytes(n int64) HandlerOption {
	return func(h *Handler) {
		if n > 0 {
			h.maxBodyBytes = n
		}
	}
}

type requestIDContextKey struct{}

type responseEnvelope struct {
	Code      int            `json:"code"`
	Msg       string         `json:"msg"`
	Data      any            `json:"data,omitempty"`
	RequestID string         `json:"request_id"`
	Details   map[string]any `json:"details,omitempty"`
}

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

func (h *Handler) writeOK(w http.ResponseWriter, r *http.Request, data any) {
	writeEnvelope(w, r, http.StatusOK, protocol.CodeSuccess, "ok", data, nil)
}

// NewHandler builds a chi.Router with all auth and admin account-management
// routes mounted under /api/v1:
//
//	GET    /api/v1/auth/bootstrap-status
//	POST   /api/v1/auth/bootstrap
//	POST   /api/v1/auth/login
//	POST   /api/v1/auth/refresh
//	POST   /api/v1/auth/logout
//	POST   /api/v1/auth/register
//	GET    /api/v1/auth/me                    (Bearer JWT)
//	POST   /api/v1/auth/change-password       (Bearer JWT)
//	POST   /api/v1/admin/invites              (Bearer JWT + live system admin)
//	GET    /api/v1/admin/invites              (Bearer JWT + live system admin)
//	DELETE /api/v1/admin/invites/{invite_id}  (Bearer JWT + live system admin)
//	GET    /api/v1/admin/users                (Bearer JWT + live system admin)
//	POST   /api/v1/admin/users                (Bearer JWT + live system admin)
//	PATCH  /api/v1/admin/users/{user_id}      (Bearer JWT + live system admin)
//	POST   /api/v1/admin/users/{user_id}:reset-password (Bearer JWT + live system admin)
func NewHandler(svc *Service, opts ...HandlerOption) http.Handler {
	h := &Handler{svc: svc, maxBodyBytes: DefaultMaxBodyBytes}
	for _, opt := range opts {
		opt(h)
	}
	r := chi.NewRouter()
	r.Use(h.requestIDMiddleware)
	r.NotFound(func(w http.ResponseWriter, req *http.Request) {
		writeEnvelope(w, req, http.StatusNotFound, CodeRouteNotFound, "route not found", nil,
			map[string]any{"reason": "ROUTE_NOT_FOUND"})
	})
	r.MethodNotAllowed(func(w http.ResponseWriter, req *http.Request) {
		writeEnvelope(w, req, http.StatusMethodNotAllowed, CodeMethodNotAllowed, "method not allowed", nil,
			map[string]any{"reason": "METHOD_NOT_ALLOWED"})
	})

	r.Get("/api/v1/auth/bootstrap-status", h.handleBootstrapStatus)
	r.Post("/api/v1/auth/bootstrap", h.handleBootstrap)
	r.Post("/api/v1/auth/login", h.handleLogin)
	r.Post("/api/v1/auth/refresh", h.handleRefresh)
	r.Post("/api/v1/auth/logout", h.handleLogout)
	r.Post("/api/v1/auth/register", h.handleRegister)

	r.Group(func(r chi.Router) {
		r.Use(svc.AuthMiddleware)
		r.Get("/api/v1/auth/me", h.handleMe)
		r.Post("/api/v1/auth/change-password", h.handleChangePassword)
		r.Group(func(r chi.Router) {
			r.Use(svc.LiveUserAuthMiddleware())
			r.Post("/api/v1/admin/invites", h.handleCreateInvite)
			r.Get("/api/v1/admin/invites", h.handleListInvites)
			r.Delete("/api/v1/admin/invites/{invite_id}", h.handleDeleteInvite)
			r.Get("/api/v1/admin/users", h.handleAdminListUsers)
			r.Post("/api/v1/admin/users", h.handleAdminCreateUser)
			r.Patch("/api/v1/admin/users/{user_id}", h.handleAdminUpdateUser)
			r.Post("/api/v1/admin/users/{user_id}:reset-password", h.handleAdminResetUserPassword)
		})
	})
	return r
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

func (h *Handler) decodeBody(w http.ResponseWriter, r *http.Request, dst any, allowEmpty bool) error {
	if r.Body == nil {
		if allowEmpty {
			return nil
		}
		return errInvalidJSON
	}
	body := http.MaxBytesReader(w, r.Body, h.maxBodyBytes)
	dec := json.NewDecoder(body)
	if err := dec.Decode(dst); err != nil {
		if errors.Is(err, io.EOF) {
			if allowEmpty {
				return nil
			}
			return errInvalidJSON
		}
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			return errBodyTooLarge
		}
		return errInvalidJSON
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			return errBodyTooLarge
		}
		return errInvalidJSON
	}
	return nil
}

func (h *Handler) writeErr(w http.ResponseWriter, r *http.Request, err error) {
	status, code, msg, details, retryAfterSec := mapAuthError(err)
	if retryAfterSec > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(retryAfterSec))
	}
	msg = localizeAuthMessage(r, msg)
	writeEnvelope(w, r, status, code, msg, nil, details)
}

func prefersChineseLanguage(r *http.Request) bool {
	if r == nil {
		return false
	}
	raw := strings.ToLower(strings.TrimSpace(r.Header.Get("Accept-Language")))
	if raw == "" {
		return false
	}
	first := raw
	if i := strings.IndexByte(first, ','); i >= 0 {
		first = first[:i]
	}
	first = strings.TrimSpace(first)
	return strings.HasPrefix(first, "zh")
}

func localizeAuthMessage(r *http.Request, msg string) string {
	if !prefersChineseLanguage(r) {
		return msg
	}
	if zh, ok := authZhMessages[msg]; ok {
		return zh
	}
	return msg
}

var authZhMessages = map[string]string{
	"too many bootstrap attempts":                    "初始化尝试次数过多，请稍后再试",
	"too many login attempts":                        "登录尝试次数过多，请稍后再试",
	"request body too large":                         "请求内容过大",
	"invalid request body":                           "请求格式不正确",
	"password must be at least 8 characters":         "密码长度至少为 8 位",
	"invalid request":                                "请求参数不正确",
	"old password is incorrect":                      "原密码不正确",
	"invalid bootstrap token":                        "初始化码不正确或已失效",
	"invalid username or password":                   "用户名或密码不正确",
	"unauthorized":                                   "登录状态已失效，请重新登录",
	"invalid refresh token":                          "登录凭据已失效，请重新登录",
	"invite code is invalid":                         "邀请码无效",
	"invite code has expired":                        "邀请码已过期",
	"invite code has been exhausted":                 "邀请码使用次数已满",
	"username already taken":                         "该用户名已被使用",
	"bootstrap is closed":                            "管理员已初始化，请直接登录",
	"route not found":                                "接口不存在",
	"method not allowed":                             "不支持的请求方法",
	"user not found":                                 "用户不存在",
	"cannot remove or disable the last active admin": "不能撤销或停用最后一名可用系统管理员",
	"cannot disable your own account":                "不能停用当前登录的账号",
}

func mapAuthError(err error) (status, code int, msg string, details map[string]any, retryAfterSec int) {
	var brl *BootstrapRateLimitedError
	if errors.As(err, &brl) {
		sec := int(math.Ceil(brl.RetryAfter.Seconds()))
		if sec < 1 {
			sec = 1
		}
		return http.StatusTooManyRequests, CodeRateLimited, "too many bootstrap attempts",
			map[string]any{"reason": "BOOTSTRAP_RATE_LIMITED", "retry_after_sec": sec}, sec
	}
	var tae *TooManyAttemptsError
	if errors.As(err, &tae) {
		sec := int(math.Ceil(tae.RetryAfter.Seconds()))
		if sec < 1 {
			sec = 1
		}
		return http.StatusTooManyRequests, CodeRateLimited, "too many login attempts",
			map[string]any{"reason": "LOGIN_RATE_LIMITED", "retry_after_sec": sec}, sec
	}
	switch {
	case errors.Is(err, ErrTooManyAttempts):
		return http.StatusTooManyRequests, CodeRateLimited, "too many login attempts",
			map[string]any{"reason": "LOGIN_RATE_LIMITED"}, 1
	case errors.Is(err, errBodyTooLarge):
		return http.StatusRequestEntityTooLarge, protocol.CodeRequestTooLarge, "request body too large",
			map[string]any{"reason": "REQUEST_TOO_LARGE"}, 0
	case errors.Is(err, errInvalidJSON):
		return http.StatusBadRequest, CodeValidationFailed, "invalid request body",
			map[string]any{"reason": "INVALID_JSON"}, 0
	}
	var ie *InputError
	if errors.As(err, &ie) {
		message := ie.Message
		if message == "" {
			message = "invalid request"
		}
		return http.StatusBadRequest, CodeValidationFailed, message,
			map[string]any{"reason": ie.Reason}, 0
	}
	switch {
	case errors.Is(err, ErrWeakPassword):
		return http.StatusBadRequest, CodeValidationFailed, "password must be at least 8 characters",
			map[string]any{"reason": "WEAK_PASSWORD"}, 0
	case errors.Is(err, ErrInvalidInput), errors.Is(err, ErrProjectGrantsInvalid):
		return http.StatusBadRequest, CodeValidationFailed, "invalid request",
			map[string]any{"reason": "INVALID_INPUT"}, 0
	case errors.Is(err, ErrOldPasswordMismatch):
		return http.StatusBadRequest, CodeValidationFailed, "old password is incorrect",
			map[string]any{"reason": "OLD_PASSWORD_MISMATCH"}, 0
	case errors.Is(err, ErrBootstrapTokenInvalid):
		return http.StatusUnauthorized, CodeInvalidCredentials, "invalid bootstrap token",
			map[string]any{"reason": "BOOTSTRAP_TOKEN_INVALID"}, 0
	case errors.Is(err, ErrInvalidCredentials):
		return http.StatusUnauthorized, CodeInvalidCredentials, "invalid username or password", nil, 0
	case errors.Is(err, ErrUnauthorized):
		return http.StatusUnauthorized, CodeInvalidCredentials, "unauthorized", nil, 0
	case errors.Is(err, ErrRefreshReuse):
		return http.StatusUnauthorized, CodeInvalidRefreshToken, "invalid refresh token",
			map[string]any{"reason": "REFRESH_REUSE_DETECTED"}, 0
	case errors.Is(err, ErrRefreshExpired):
		return http.StatusUnauthorized, CodeInvalidRefreshToken, "invalid refresh token",
			map[string]any{"reason": "REFRESH_EXPIRED"}, 0
	case errors.Is(err, ErrRefreshRevoked):
		return http.StatusUnauthorized, CodeInvalidRefreshToken, "invalid refresh token",
			map[string]any{"reason": "REFRESH_REVOKED"}, 0
	case errors.Is(err, ErrRefreshInvalid):
		return http.StatusUnauthorized, CodeInvalidRefreshToken, "invalid refresh token",
			map[string]any{"reason": "REFRESH_INVALID"}, 0
	case errors.Is(err, ErrInviteInvalid):
		return http.StatusForbidden, CodeInviteInvalid, "invite code is invalid",
			map[string]any{"reason": "INVITE_INVALID"}, 0
	case errors.Is(err, ErrInviteExpired):
		return http.StatusForbidden, CodeInviteInvalid, "invite code has expired",
			map[string]any{"reason": "INVITE_EXPIRED"}, 0
	case errors.Is(err, ErrInviteExhausted):
		return http.StatusForbidden, CodeInviteInvalid, "invite code has been exhausted",
			map[string]any{"reason": "INVITE_EXHAUSTED"}, 0
	case errors.Is(err, ErrUsernameTaken):
		return http.StatusConflict, CodeUsernameTaken, "username already taken",
			map[string]any{"reason": "USERNAME_TAKEN"}, 0
	case errors.Is(err, ErrBootstrapClosed):
		return http.StatusNotFound, CodeBootstrapClosed, "bootstrap is closed",
			map[string]any{"reason": "BOOTSTRAP_CLOSED"}, 0
	case errors.Is(err, ErrUserNotFound):
		return http.StatusNotFound, CodeUserNotFound, "user not found",
			map[string]any{"reason": "USER_NOT_FOUND"}, 0
	case errors.Is(err, ErrLastAdminProtected):
		return http.StatusConflict, CodeLastAdminProtected, "cannot remove or disable the last active admin",
			map[string]any{"reason": "LAST_ADMIN_PROTECTED"}, 0
	case errors.Is(err, ErrCannotDisableSelf):
		return http.StatusConflict, CodeCannotDisableSelf, "cannot disable your own account",
			map[string]any{"reason": "CANNOT_DISABLE_SELF"}, 0
	case errors.Is(err, ErrForbidden):
		return http.StatusForbidden, CodeForbiddenAdmin, "forbidden",
			map[string]any{"reason": "TENANT_FORBIDDEN"}, 0
	default:
		return http.StatusInternalServerError, protocol.CodeInternalError, "internal error", nil, 0
	}
}

func clientIPFromRequest(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err == nil && host != "" {
		return host
	}
	return r.RemoteAddr
}

func (h *Handler) handleBootstrapStatus(w http.ResponseWriter, r *http.Request) {
	needs, err := h.svc.BootstrapStatus(r.Context())
	if err != nil {
		h.writeErr(w, r, err)
		return
	}
	h.writeOK(w, r, map[string]any{"needs_bootstrap": needs})
}

func (h *Handler) handleBootstrap(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Token      string `json:"token"`
		Username   string `json:"username"`
		Password   string `json:"password"`
		DeviceName string `json:"device_name"`
	}
	if err := h.decodeBody(w, r, &req, false); err != nil {
		h.writeErr(w, r, err)
		return
	}
	session, err := h.svc.Bootstrap(r.Context(), req.Token, req.Username, req.Password, req.DeviceName)
	if err != nil {
		h.writeErr(w, r, err)
		return
	}
	h.writeOK(w, r, session)
}

func (h *Handler) handleLogin(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Username   string `json:"username"`
		Password   string `json:"password"`
		DeviceName string `json:"device_name"`
	}
	if err := h.decodeBody(w, r, &req, false); err != nil {
		h.writeErr(w, r, err)
		return
	}
	session, err := h.svc.Login(r.Context(), req.Username, req.Password, req.DeviceName, clientIPFromRequest(r))
	if err != nil {
		h.writeErr(w, r, err)
		return
	}
	h.writeOK(w, r, session)
}

func (h *Handler) handleRefresh(w http.ResponseWriter, r *http.Request) {
	var req struct {
		RefreshToken string `json:"refresh_token"`
		DeviceName   string `json:"device_name"`
	}
	if err := h.decodeBody(w, r, &req, false); err != nil {
		h.writeErr(w, r, err)
		return
	}
	session, err := h.svc.Refresh(r.Context(), req.RefreshToken)
	if err != nil {
		h.writeErr(w, r, err)
		return
	}
	h.writeOK(w, r, session)
}

func (h *Handler) handleLogout(w http.ResponseWriter, r *http.Request) {
	var req struct {
		RefreshToken string `json:"refresh_token"`
		AllDevices   bool   `json:"all_devices"`
	}
	if err := h.decodeBody(w, r, &req, true); err != nil {
		h.writeErr(w, r, err)
		return
	}
	if req.RefreshToken != "" {
		if err := h.svc.Logout(r.Context(), req.RefreshToken); err != nil {
			h.writeErr(w, r, err)
			return
		}
	}
	if req.AllDevices {
		if token := bearerToken(r.Header.Get("Authorization")); token != "" {
			if claims, err := h.svc.TokenService().ParseAccessToken(token); err == nil && claims.UserID != "" {
				if err := h.svc.RevokeAllSessions(r.Context(), claims.UserID); err != nil {
					h.writeErr(w, r, err)
					return
				}
			}
		}
	}
	h.writeOK(w, r, map[string]any{"ok": true})
}

func (h *Handler) handleRegister(w http.ResponseWriter, r *http.Request) {
	var req struct {
		InviteCode string `json:"invite_code"`
		Username   string `json:"username"`
		Password   string `json:"password"`
		DeviceName string `json:"device_name"`
	}
	if err := h.decodeBody(w, r, &req, false); err != nil {
		h.writeErr(w, r, err)
		return
	}
	session, err := h.svc.RegisterWithInvite(r.Context(), req.InviteCode, req.Username, req.Password, req.DeviceName)
	if err != nil {
		h.writeErr(w, r, err)
		return
	}
	h.writeOK(w, r, session)
}

func (h *Handler) handleMe(w http.ResponseWriter, r *http.Request) {
	principal, ok := UserFromContext(r.Context())
	if !ok {
		h.writeErr(w, r, ErrUnauthorized)
		return
	}
	user, err := h.svc.GetUser(r.Context(), principal.UserID)
	if err != nil {
		h.writeErr(w, r, err)
		return
	}
	if user == nil || user.Disabled {
		h.writeErr(w, r, ErrUnauthorized)
		return
	}
	h.writeOK(w, r, map[string]any{
		"user_id":       user.UserID,
		"username":      user.Username,
		"system_role":   string(user.SystemRole),
		"created_at_ms": user.CreatedAtMs,
		"updated_at_ms": user.UpdatedAtMs,
	})
}

func (h *Handler) handleChangePassword(w http.ResponseWriter, r *http.Request) {
	principal, ok := UserFromContext(r.Context())
	if !ok {
		h.writeErr(w, r, ErrUnauthorized)
		return
	}
	var req struct {
		OldPassword string `json:"old_password"`
		NewPassword string `json:"new_password"`
	}
	if err := h.decodeBody(w, r, &req, false); err != nil {
		h.writeErr(w, r, err)
		return
	}
	if err := h.svc.ChangePassword(r.Context(), principal.UserID, req.OldPassword, req.NewPassword); err != nil {
		h.writeErr(w, r, err)
		return
	}
	h.writeOK(w, r, map[string]any{"ok": true})
}

func (h *Handler) requireAdmin(w http.ResponseWriter, r *http.Request) (tenancy.Principal, bool) {
	principal, ok := UserFromContext(r.Context())
	if !ok {
		h.writeErr(w, r, ErrUnauthorized)
		return tenancy.Principal{}, false
	}
	if !principal.IsAdmin() {
		h.writeErr(w, r, ErrForbidden)
		return tenancy.Principal{}, false
	}
	return principal, true
}

type inviteDTO struct {
	InviteID      string         `json:"invite_id"`
	Code          string         `json:"code,omitempty"`
	InviteLink    string         `json:"invite_link,omitempty"`
	SystemRole    string         `json:"system_role"`
	ProjectGrants []ProjectGrant `json:"project_grants"`
	MaxUses       int            `json:"max_uses"`
	UsedCount     int            `json:"used_count"`
	ExpiresAtMs   int64          `json:"expires_at_ms"`
	CreatedBy     string         `json:"created_by"`
	Revoked       bool           `json:"revoked"`
	CreatedAtMs   int64          `json:"created_at_ms"`
}

func inviteToDTO(inv *InviteRecord) inviteDTO {
	grants, err := ParseProjectGrants(inv.ProjectGrantsJSON)
	if err != nil || grants == nil {
		grants = []ProjectGrant{}
	}
	return inviteDTO{
		InviteID:      inv.ID,
		SystemRole:    inv.SystemRole,
		ProjectGrants: grants,
		MaxUses:       inv.MaxUses,
		UsedCount:     inv.UsedCount,
		ExpiresAtMs:   inv.ExpiresAtMs,
		CreatedBy:     inv.CreatedBy,
		Revoked:       inv.Revoked(),
		CreatedAtMs:   inv.CreatedAtMs,
	}
}

func (h *Handler) handleCreateInvite(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.requireAdmin(w, r)
	if !ok {
		return
	}
	var req struct {
		SystemRole    string         `json:"system_role"`
		ProjectGrants []ProjectGrant `json:"project_grants"`
		MaxUses       int            `json:"max_uses"`
		ExpiresInSec  int            `json:"expires_in_sec"`
	}
	if err := h.decodeBody(w, r, &req, false); err != nil {
		h.writeErr(w, r, err)
		return
	}
	grantsJSON := "[]"
	if req.ProjectGrants != nil {
		raw, err := json.Marshal(req.ProjectGrants)
		if err != nil {
			h.writeErr(w, r, invalidInput("INVALID_PROJECT_GRANTS", "project_grants is invalid"))
			return
		}
		grantsJSON = string(raw)
	}
	ttl := DefaultInviteTTL
	if req.ExpiresInSec > 0 {
		ttl = time.Duration(req.ExpiresInSec) * time.Second
	}
	inv, plainCode, inviteURL, err := h.svc.CreateInvite(r.Context(), principal, req.SystemRole, grantsJSON, req.MaxUses, ttl)
	if err != nil {
		h.writeErr(w, r, err)
		return
	}
	dto := inviteToDTO(inv)
	// Plaintext code and link are returned exactly once, in this response only.
	dto.Code = plainCode
	dto.InviteLink = inviteURL
	h.writeOK(w, r, dto)
}

func (h *Handler) handleListInvites(w http.ResponseWriter, r *http.Request) {
	if _, ok := h.requireAdmin(w, r); !ok {
		return
	}
	limit := 50
	offset := 0
	q := r.URL.Query()
	if raw := q.Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			h.writeErr(w, r, invalidInput("INVALID_LIMIT", "limit must be a positive integer"))
			return
		}
		if n > maxInviteListLimit {
			n = maxInviteListLimit
		}
		limit = n
	}
	if raw := q.Get("offset"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 {
			h.writeErr(w, r, invalidInput("INVALID_OFFSET", "offset must be a non-negative integer"))
			return
		}
		offset = n
	}
	invites, err := h.svc.ListInvites(r.Context(), limit, offset)
	if err != nil {
		h.writeErr(w, r, err)
		return
	}
	items := make([]inviteDTO, 0, len(invites))
	for _, inv := range invites {
		// List responses never include code or invite_link.
		items = append(items, inviteToDTO(inv))
	}
	h.writeOK(w, r, map[string]any{"invites": items})
}

func (h *Handler) handleDeleteInvite(w http.ResponseWriter, r *http.Request) {
	if _, ok := h.requireAdmin(w, r); !ok {
		return
	}
	inviteID := strings.TrimSpace(chi.URLParam(r, "invite_id"))
	if inviteID == "" {
		h.writeErr(w, r, invalidInput("INVITE_ID_REQUIRED", "invite_id is required"))
		return
	}
	if err := h.svc.RevokeInvite(r.Context(), inviteID); err != nil {
		h.writeErr(w, r, err)
		return
	}
	h.writeOK(w, r, map[string]any{"invite_id": inviteID, "deleted": true})
}
