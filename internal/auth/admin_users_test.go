package auth

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

func adminPrincipal(userID string) tenancy.Principal {
	return tenancy.Principal{UserID: userID, SystemRole: tenancy.SystemRoleAdmin}
}

func TestAdminServiceNonAdminForbidden(t *testing.T) {
	ctx := context.Background()
	svc, _, repo := newTestService(t)
	member := tenancy.Principal{UserID: "member-1", SystemRole: tenancy.SystemRoleMember}
	role := tenancy.SystemRoleAdmin
	disabled := true

	users, total, err := svc.ListUsersForAdmin(ctx, member, 10, 0)
	require.ErrorIs(t, err, ErrForbidden)
	require.Nil(t, users)
	require.Equal(t, 0, total)

	created, err := svc.CreateUserForAdmin(ctx, member, "bob", "bob-password", tenancy.SystemRoleMember)
	require.ErrorIs(t, err, ErrForbidden)
	require.Nil(t, created)

	updated, err := svc.UpdateUserForAdmin(ctx, member, "target", &role, &disabled)
	require.ErrorIs(t, err, ErrForbidden)
	require.Nil(t, updated)

	reset, err := svc.ResetPasswordForAdmin(ctx, member, "target", "new-password-1")
	require.ErrorIs(t, err, ErrForbidden)
	require.Nil(t, reset)

	n, err := repo.CountUsers(ctx)
	require.NoError(t, err)
	require.Equal(t, 0, n)
}

func TestAdminServiceCreateListUpdateReset(t *testing.T) {
	ctx := context.Background()
	svc, clock, _ := newTestService(t)
	sess := bootstrapTestAdmin(t, svc, t.TempDir())
	actor := adminPrincipal(sess.User.UserID)

	clock.Advance(time.Second)
	created, err := svc.CreateUserForAdmin(ctx, actor, "  member1  ", "member-pass1", "")
	require.NoError(t, err)
	require.NotNil(t, created)
	require.Equal(t, "member1", created.Username)
	require.Equal(t, tenancy.SystemRoleMember, created.SystemRole)
	require.False(t, created.Disabled)
	require.NotEmpty(t, created.UserID)
	ok, err := VerifyPassword("member-pass1", created.PasswordHash)
	require.NoError(t, err)
	require.True(t, ok)

	// Validation failures.
	_, err = svc.CreateUserForAdmin(ctx, actor, "member1", "other-pass1", tenancy.SystemRoleMember)
	require.ErrorIs(t, err, ErrUsernameTaken)
	_, err = svc.CreateUserForAdmin(ctx, actor, "weakling", "short", tenancy.SystemRoleMember)
	require.ErrorIs(t, err, ErrWeakPassword)
	_, err = svc.CreateUserForAdmin(ctx, actor, "badrole", "password-1", tenancy.SystemRole("owner"))
	require.ErrorIs(t, err, ErrInvalidInput)

	// List: full-count total, pagination and deterministic ordering.
	clock.Advance(time.Second)
	admin2, err := svc.CreateUserForAdmin(ctx, actor, "admin2", "admin2-password", tenancy.SystemRoleAdmin)
	require.NoError(t, err)
	require.Equal(t, tenancy.SystemRoleAdmin, admin2.SystemRole)

	all, total, err := svc.ListUsersForAdmin(ctx, actor, 10, 0)
	require.NoError(t, err)
	require.Equal(t, 3, total)
	require.Len(t, all, 3)
	require.Equal(t, []string{sess.User.UserID, created.UserID, admin2.UserID}, userIDs(all))

	page, total, err := svc.ListUsersForAdmin(ctx, actor, 1, 1)
	require.NoError(t, err)
	require.Equal(t, 3, total, "total is not truncated by limit/offset")
	require.Len(t, page, 1)
	require.Equal(t, created.UserID, page[0].UserID)

	// Missing targets.
	role := tenancy.SystemRoleMember
	_, err = svc.UpdateUserForAdmin(ctx, actor, "missing-id", &role, nil)
	require.ErrorIs(t, err, ErrUserNotFound)
	_, err = svc.UpdateUserForAdmin(ctx, actor, admin2.UserID, nil, nil)
	require.ErrorIs(t, err, ErrInvalidInput)
	_, err = svc.ResetPasswordForAdmin(ctx, actor, "missing-id", "new-password-1")
	require.ErrorIs(t, err, ErrUserNotFound)

	// Reset password revokes refresh tokens and swaps the credential.
	login, err := svc.Login(ctx, "member1", "member-pass1", "phone", "")
	require.NoError(t, err)
	updated, err := svc.ResetPasswordForAdmin(ctx, actor, created.UserID, "member-new-pass1")
	require.NoError(t, err)
	require.Equal(t, created.UserID, updated.UserID)
	_, err = svc.Login(ctx, "member1", "member-pass1", "phone", "")
	require.ErrorIs(t, err, ErrInvalidCredentials)
	newLogin, err := svc.Login(ctx, "member1", "member-new-pass1", "phone", "")
	require.NoError(t, err)
	require.NotEmpty(t, newLogin.AccessToken)
	_, err = svc.Refresh(ctx, login.RefreshToken)
	require.ErrorIs(t, err, ErrRefreshRevoked)
}

func TestAdminServiceUpdateGuards(t *testing.T) {
	ctx := context.Background()
	svc, clock, _ := newTestService(t)
	sess := bootstrapTestAdmin(t, svc, t.TempDir())
	adminID := sess.User.UserID
	actor := adminPrincipal(adminID)

	// Self-disable is rejected with ErrCannotDisableSelf.
	disabled := true
	_, err := svc.UpdateUserForAdmin(ctx, actor, adminID, nil, &disabled)
	require.ErrorIs(t, err, ErrCannotDisableSelf)

	// Demoting the sole active admin is rejected.
	member := tenancy.SystemRoleMember
	_, err = svc.UpdateUserForAdmin(ctx, actor, adminID, &member, nil)
	require.ErrorIs(t, err, ErrLastAdminProtected)

	// A non-self actor trying to disable the sole active admin hits the
	// last-admin guard (self-disable check does not apply).
	ghost := adminPrincipal("ghost-admin")
	_, err = svc.UpdateUserForAdmin(ctx, ghost, adminID, nil, &disabled)
	require.ErrorIs(t, err, ErrLastAdminProtected)
	stored, err := svc.GetUser(ctx, adminID)
	require.NoError(t, err)
	require.Equal(t, tenancy.SystemRoleAdmin, stored.SystemRole)
	require.False(t, stored.Disabled)

	// With two active admins, demoting/disabling the other admin is allowed.
	clock.Advance(time.Second)
	admin2, err := svc.CreateUserForAdmin(ctx, actor, "admin2", "admin2-password", tenancy.SystemRoleAdmin)
	require.NoError(t, err)
	updated, err := svc.UpdateUserForAdmin(ctx, actor, admin2.UserID, nil, &disabled)
	require.NoError(t, err)
	require.True(t, updated.Disabled)
	require.Equal(t, tenancy.SystemRoleAdmin, updated.SystemRole)

	// Re-disabling an already disabled admin does not reduce active admins and
	// must not trigger the last-admin guard.
	updated, err = svc.UpdateUserForAdmin(ctx, actor, admin2.UserID, nil, &disabled)
	require.NoError(t, err)
	require.True(t, updated.Disabled)

	// Disabling the now-sole active admin is still protected.
	_, err = svc.UpdateUserForAdmin(ctx, ghost, adminID, nil, &disabled)
	require.ErrorIs(t, err, ErrLastAdminProtected)

	// Promoting a member back to admin works.
	clock.Advance(time.Second)
	memberUser, err := svc.CreateUserForAdmin(ctx, actor, "member2", "member2-pass", tenancy.SystemRoleMember)
	require.NoError(t, err)
	adminRole := tenancy.SystemRoleAdmin
	promoted, err := svc.UpdateUserForAdmin(ctx, actor, memberUser.UserID, &adminRole, nil)
	require.NoError(t, err)
	require.Equal(t, tenancy.SystemRoleAdmin, promoted.SystemRole)
}

func TestHTTPAdminUsersRequireAuthAndRole(t *testing.T) {
	env := newHandlerEnv(t)
	admin := env.bootstrapAdminHTTP("admin", "admin-password")
	adminAuth := authHeader(admin.AccessToken)

	unauth := map[string]func() apiResp{
		"list": func() apiResp { return env.do("GET", "/api/v1/admin/users", nil, nil) },
		"create": func() apiResp {
			return env.do("POST", "/api/v1/admin/users", map[string]any{
				"username": "newuser", "password": "newuser-password",
			}, nil)
		},
		"patch": func() apiResp {
			return env.do("PATCH", "/api/v1/admin/users/some-id", map[string]any{"disabled": true}, nil)
		},
		"reset": func() apiResp {
			return env.do("POST", "/api/v1/admin/users/some-id:reset-password", map[string]any{
				"new_password": "new-password-1",
			}, nil)
		},
	}
	for name, call := range unauth {
		t.Run("unauth-"+name, func(t *testing.T) {
			r := call()
			require.Equal(t, http.StatusUnauthorized, r.Status, string(r.Raw))
			require.Equal(t, CodeInvalidCredentials, r.Code)
			require.Equal(t, "unauthorized", r.Msg)
		})
	}

	// Create a member account, log in as that member and assert 403 on all 4.
	created := env.do("POST", "/api/v1/admin/users", map[string]any{
		"username": "member1", "password": "member-pass1",
	}, adminAuth)
	require.Equal(t, http.StatusOK, created.Status, string(created.Raw))
	var member adminUserDTO
	require.NoError(t, json.Unmarshal(created.Data, &member))

	login := env.loginHTTP("member1", "member-pass1")
	require.Equal(t, http.StatusOK, login.Status, string(login.Raw))
	memberSess := decodeSession(t, login)
	memberAuth := authHeader(memberSess.AccessToken)

	forbidden := map[string]func() apiResp{
		"list": func() apiResp { return env.do("GET", "/api/v1/admin/users", nil, memberAuth) },
		"create": func() apiResp {
			return env.do("POST", "/api/v1/admin/users", map[string]any{
				"username": "newuser", "password": "newuser-password",
			}, memberAuth)
		},
		"patch": func() apiResp {
			return env.do("PATCH", "/api/v1/admin/users/"+member.UserID, map[string]any{"system_role": "admin"}, memberAuth)
		},
		"reset": func() apiResp {
			return env.do("POST", "/api/v1/admin/users/"+member.UserID+":reset-password", map[string]any{
				"new_password": "new-password-1",
			}, memberAuth)
		},
	}
	for name, call := range forbidden {
		t.Run("forbidden-"+name, func(t *testing.T) {
			r := call()
			require.Equal(t, http.StatusForbidden, r.Status, string(r.Raw))
			require.Equal(t, CodeForbiddenAdmin, r.Code)
			require.Equal(t, 42010, r.Code)
			require.Equal(t, "TENANT_FORBIDDEN", r.Details["reason"])
		})
	}
}

func TestHTTPAdminUsersLifecycleAndGuards(t *testing.T) {
	env := newHandlerEnv(t)
	admin := env.bootstrapAdminHTTP("admin", "admin-password")
	adminAuth := authHeader(admin.AccessToken)

	// Create member user.
	env.clock.Advance(time.Second)
	created := env.do("POST", "/api/v1/admin/users", map[string]any{
		"username": "member1", "password": "member-pass1",
	}, adminAuth)
	require.Equal(t, http.StatusOK, created.Status, string(created.Raw))
	require.Equal(t, 0, created.Code)
	require.NotContains(t, string(created.Raw), "password_hash")
	var member1 adminUserDTO
	require.NoError(t, json.Unmarshal(created.Data, &member1))
	require.NotEmpty(t, member1.UserID)
	require.Equal(t, "member1", member1.Username)
	require.Equal(t, "member", member1.SystemRole)
	require.False(t, member1.Disabled)
	require.Greater(t, member1.CreatedAtMs, int64(0))
	require.Equal(t, member1.CreatedAtMs, member1.UpdatedAtMs)

	// Validation guards.
	badRole := env.do("POST", "/api/v1/admin/users", map[string]any{
		"username": "badrole", "password": "password-1", "system_role": "owner",
	}, adminAuth)
	require.Equal(t, http.StatusBadRequest, badRole.Status)
	require.Equal(t, CodeValidationFailed, badRole.Code)
	require.Equal(t, 40001, badRole.Code)

	weak := env.do("POST", "/api/v1/admin/users", map[string]any{
		"username": "weak", "password": "short",
	}, adminAuth)
	require.Equal(t, http.StatusBadRequest, weak.Status)
	require.Equal(t, CodeValidationFailed, weak.Code)
	require.Equal(t, "WEAK_PASSWORD", weak.Details["reason"])

	dup := env.do("POST", "/api/v1/admin/users", map[string]any{
		"username": "member1", "password": "other-password-1",
	}, adminAuth)
	require.Equal(t, http.StatusConflict, dup.Status)
	require.Equal(t, CodeUsernameTaken, dup.Code)
	require.Equal(t, 40002, dup.Code)
	require.Equal(t, "USERNAME_TAKEN", dup.Details["reason"])

	// List appears sorted by created_at_ms asc and hides password_hash.
	listed := env.do("GET", "/api/v1/admin/users", nil, adminAuth)
	require.Equal(t, http.StatusOK, listed.Status, string(listed.Raw))
	require.Equal(t, 0, listed.Code)
	require.NotContains(t, string(listed.Raw), "password_hash")
	var listData struct {
		Items []adminUserDTO `json:"items"`
		Total int            `json:"total"`
	}
	require.NoError(t, json.Unmarshal(listed.Data, &listData))
	require.Equal(t, 2, listData.Total)
	require.Len(t, listData.Items, 2)
	require.Equal(t, admin.User.UserID, listData.Items[0].UserID)
	require.Equal(t, member1.UserID, listData.Items[1].UserID)

	paged := env.do("GET", "/api/v1/admin/users?limit=1&offset=1", nil, adminAuth)
	require.Equal(t, http.StatusOK, paged.Status)
	require.NoError(t, json.Unmarshal(paged.Data, &listData))
	require.Equal(t, 2, listData.Total)
	require.Len(t, listData.Items, 1)
	require.Equal(t, member1.UserID, listData.Items[0].UserID)

	// Invalid query params fall back to defaults.
	fallback := env.do("GET", "/api/v1/admin/users?limit=abc&offset=-3", nil, adminAuth)
	require.Equal(t, http.StatusOK, fallback.Status)
	require.NoError(t, json.Unmarshal(fallback.Data, &listData))
	require.Equal(t, 2, listData.Total)
	require.Len(t, listData.Items, 2)

	// PATCH guards.
	selfDisable := env.do("PATCH", "/api/v1/admin/users/"+admin.User.UserID, map[string]any{
		"disabled": true,
	}, adminAuth)
	require.Equal(t, http.StatusConflict, selfDisable.Status, string(selfDisable.Raw))
	require.Equal(t, CodeCannotDisableSelf, selfDisable.Code)
	require.Equal(t, 40107, selfDisable.Code)
	require.Equal(t, "CANNOT_DISABLE_SELF", selfDisable.Details["reason"])

	zhSelfDisable := env.do("PATCH", "/api/v1/admin/users/"+admin.User.UserID, map[string]any{
		"disabled": true,
	}, map[string]string{
		"Authorization":   "Bearer " + admin.AccessToken,
		"Accept-Language": "zh-CN",
	})
	require.Equal(t, http.StatusConflict, zhSelfDisable.Status)
	require.Equal(t, "不能停用当前登录的账号", zhSelfDisable.Msg)

	soleDemote := env.do("PATCH", "/api/v1/admin/users/"+admin.User.UserID, map[string]any{
		"system_role": "member",
	}, adminAuth)
	require.Equal(t, http.StatusConflict, soleDemote.Status, string(soleDemote.Raw))
	require.Equal(t, CodeLastAdminProtected, soleDemote.Code)
	require.Equal(t, 40106, soleDemote.Code)
	require.Equal(t, "LAST_ADMIN_PROTECTED", soleDemote.Details["reason"])

	missing := env.do("PATCH", "/api/v1/admin/users/does-not-exist", map[string]any{
		"disabled": true,
	}, adminAuth)
	require.Equal(t, http.StatusNotFound, missing.Status, string(missing.Raw))
	require.Equal(t, CodeUserNotFound, missing.Code)
	require.Equal(t, 40105, missing.Code)
	require.Equal(t, "USER_NOT_FOUND", missing.Details["reason"])

	missingReset := env.do("POST", "/api/v1/admin/users/does-not-exist:reset-password", map[string]any{
		"new_password": "new-password-1",
	}, adminAuth)
	require.Equal(t, http.StatusNotFound, missingReset.Status)
	require.Equal(t, CodeUserNotFound, missingReset.Code)
	require.Equal(t, 40105, missingReset.Code)

	emptyPatch := env.do("PATCH", "/api/v1/admin/users/"+member1.UserID, map[string]any{}, adminAuth)
	require.Equal(t, http.StatusBadRequest, emptyPatch.Status)
	require.Equal(t, CodeValidationFailed, emptyPatch.Code)
	require.Equal(t, 40001, emptyPatch.Code)

	invalidPatchRole := env.do("PATCH", "/api/v1/admin/users/"+member1.UserID, map[string]any{
		"system_role": "superuser",
	}, adminAuth)
	require.Equal(t, http.StatusBadRequest, invalidPatchRole.Status)
	require.Equal(t, CodeValidationFailed, invalidPatchRole.Code)

	// Promote member1 to admin, then demote back to member (two active admins
	// so demotion is allowed).
	promoted := env.do("PATCH", "/api/v1/admin/users/"+member1.UserID, map[string]any{
		"system_role": "admin",
	}, adminAuth)
	require.Equal(t, http.StatusOK, promoted.Status, string(promoted.Raw))
	var updated adminUserDTO
	require.NoError(t, json.Unmarshal(promoted.Data, &updated))
	require.Equal(t, "admin", updated.SystemRole)

	demoted := env.do("PATCH", "/api/v1/admin/users/"+member1.UserID, map[string]any{
		"system_role": "member",
	}, adminAuth)
	require.Equal(t, http.StatusOK, demoted.Status, string(demoted.Raw))
	require.NoError(t, json.Unmarshal(demoted.Data, &updated))
	require.Equal(t, "member", updated.SystemRole)

	// Reset password: old password fails, new works, old refresh token revoked.
	loginResp := env.loginHTTP("member1", "member-pass1")
	require.Equal(t, http.StatusOK, loginResp.Status, string(loginResp.Raw))
	freshSess := decodeSession(t, loginResp)

	resetResp := env.do("POST", "/api/v1/admin/users/"+member1.UserID+":reset-password", map[string]any{
		"new_password": "member-new-pass1",
	}, adminAuth)
	require.Equal(t, http.StatusOK, resetResp.Status, string(resetResp.Raw))
	require.NotContains(t, string(resetResp.Raw), "password_hash")
	require.NotContains(t, string(resetResp.Raw), "member-new-pass1")
	require.NoError(t, json.Unmarshal(resetResp.Data, &updated))
	require.Equal(t, member1.UserID, updated.UserID)

	oldLogin := env.loginHTTP("member1", "member-pass1")
	require.Equal(t, http.StatusUnauthorized, oldLogin.Status)
	require.Equal(t, CodeInvalidCredentials, oldLogin.Code)

	newLogin := env.loginHTTP("member1", "member-new-pass1")
	require.Equal(t, http.StatusOK, newLogin.Status, string(newLogin.Raw))
	newSess := decodeSession(t, newLogin)

	oldRefresh := env.do("POST", "/api/v1/auth/refresh", map[string]any{
		"refresh_token": freshSess.RefreshToken,
	}, nil)
	require.Equal(t, http.StatusUnauthorized, oldRefresh.Status, string(oldRefresh.Raw))
	require.Equal(t, CodeInvalidRefreshToken, oldRefresh.Code)

	// Disable: old access token immediately 401 and login rejected; enable restores login.
	disableResp := env.do("PATCH", "/api/v1/admin/users/"+member1.UserID, map[string]any{
		"disabled": true,
	}, adminAuth)
	require.Equal(t, http.StatusOK, disableResp.Status, string(disableResp.Raw))
	require.NoError(t, json.Unmarshal(disableResp.Data, &updated))
	require.True(t, updated.Disabled)

	disabledCall := env.do("GET", "/api/v1/admin/users", nil, authHeader(newSess.AccessToken))
	require.Equal(t, http.StatusUnauthorized, disabledCall.Status, string(disabledCall.Raw))
	require.Equal(t, CodeInvalidCredentials, disabledCall.Code)
	require.Equal(t, "unauthorized", disabledCall.Msg)

	disabledLogin := env.loginHTTP("member1", "member-new-pass1")
	require.Equal(t, http.StatusUnauthorized, disabledLogin.Status)
	require.Equal(t, CodeInvalidCredentials, disabledLogin.Code)

	enableResp := env.do("PATCH", "/api/v1/admin/users/"+member1.UserID, map[string]any{
		"disabled": false,
	}, adminAuth)
	require.Equal(t, http.StatusOK, enableResp.Status, string(enableResp.Raw))
	require.NoError(t, json.Unmarshal(enableResp.Data, &updated))
	require.False(t, updated.Disabled)

	enabledLogin := env.loginHTTP("member1", "member-new-pass1")
	require.Equal(t, http.StatusOK, enabledLogin.Status, string(enabledLogin.Raw))

	// Immediate demotion: admin2 logs in, is demoted, then the old access token
	// gets 403 because the middleware reloads the role from storage.
	env.clock.Advance(time.Second)
	createAdmin2 := env.do("POST", "/api/v1/admin/users", map[string]any{
		"username": "admin2", "password": "admin2-password", "system_role": "admin",
	}, adminAuth)
	require.Equal(t, http.StatusOK, createAdmin2.Status, string(createAdmin2.Raw))
	var admin2 adminUserDTO
	require.NoError(t, json.Unmarshal(createAdmin2.Data, &admin2))
	require.Equal(t, "admin", admin2.SystemRole)

	login2 := env.loginHTTP("admin2", "admin2-password")
	require.Equal(t, http.StatusOK, login2.Status, string(login2.Raw))
	admin2Sess := decodeSession(t, login2)
	admin2Auth := authHeader(admin2Sess.AccessToken)

	admin2List := env.do("GET", "/api/v1/admin/users", nil, admin2Auth)
	require.Equal(t, http.StatusOK, admin2List.Status, string(admin2List.Raw))

	demoteAdmin2 := env.do("PATCH", "/api/v1/admin/users/"+admin2.UserID, map[string]any{
		"system_role": "member",
	}, adminAuth)
	require.Equal(t, http.StatusOK, demoteAdmin2.Status, string(demoteAdmin2.Raw))

	admin2Forbidden := env.do("GET", "/api/v1/admin/users", nil, admin2Auth)
	require.Equal(t, http.StatusForbidden, admin2Forbidden.Status, string(admin2Forbidden.Raw))
	require.Equal(t, CodeForbiddenAdmin, admin2Forbidden.Code)
	require.Equal(t, 42010, admin2Forbidden.Code)

	admin2OldRefresh := env.do("POST", "/api/v1/auth/refresh", map[string]any{
		"refresh_token": admin2Sess.RefreshToken,
	}, nil)
	require.Equal(t, http.StatusUnauthorized, admin2OldRefresh.Status)
	require.Equal(t, CodeInvalidRefreshToken, admin2OldRefresh.Code)

	// UserFromContext inside the live middleware chain carries the DB role.
	var gotPrincipal tenancy.Principal
	var gotOK bool
	chain := env.svc.AuthMiddleware(env.svc.LiveUserAuthMiddleware()(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			gotPrincipal, gotOK = UserFromContext(r.Context())
			w.WriteHeader(http.StatusOK)
		})))
	req := httptest.NewRequest(http.MethodGet, "/api/v1/admin/users", nil)
	req.Header.Set("Authorization", "Bearer "+admin2Sess.AccessToken)
	rec := httptest.NewRecorder()
	chain.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code)
	require.True(t, gotOK)
	require.Equal(t, admin2.UserID, gotPrincipal.UserID)
	require.Equal(t, tenancy.SystemRoleMember, gotPrincipal.SystemRole)

	// Response bodies never leak password hashes.
	for _, raw := range []apiResp{created, listed, promoted, resetResp, disableResp, createAdmin2} {
		require.False(t, strings.Contains(string(raw.Raw), "password_hash"),
			"response must not contain password_hash: %s", string(raw.Raw))
	}
}
