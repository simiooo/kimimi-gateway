package permadmin_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/require"

	"github.com/simiooo/kimimi-gateway/internal/permadmin"
	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

type testEnv struct {
	handler  chi.Router
	store    *store.Store
	acl      *store.SQLACLStore
	resolver *tenancy.Resolver
	actor    tenancy.Principal
}

func setupEnv(t *testing.T) *testEnv {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{Driver: "sqlite", DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	require.NoError(t, store.RunMigrations(ctx, st))

	for _, u := range []string{"u1", "u2", "u3"} {
		_, err := st.Bun().ExecContext(ctx,
			`INSERT INTO users (user_id, username, password_hash, system_role, disabled, created_at_ms, updated_at_ms) VALUES (?, ?, 'h', 'member', 0, 1, 1)`, u, u)
		require.NoError(t, err)
	}
	acl := store.NewSQLACLStore(st.Bun())
	r, err := tenancy.NewResolver(acl, tenancy.PolicyConfig{UnclaimedPolicy: "admin_only"})
	require.NoError(t, err)
	r.Groups = acl
	r.UserPolicies = acl

	env := &testEnv{
		store: st, acl: acl, resolver: r,
		actor: tenancy.Principal{UserID: "admin-1", SystemRole: tenancy.SystemRoleAdmin},
	}
	rtr := permadmin.NewHandler(permadmin.Config{
		Store: acl, Resolver: r,
		UserFromReq: func(_ *http.Request) (tenancy.Principal, bool) { return env.actor, true },
	})
	root := chi.NewRouter()
	root.Use(func(next http.Handler) http.Handler { return next })
	if err := mountRoutes(root, rtr); err != nil {
		require.NoError(t, err)
	}
	env.handler = root
	return env
}

func mountRoutes(target chi.Router, sub chi.Router) error {
	return chi.Walk(sub, func(method, route string, handler http.Handler, middlewares ...func(http.Handler) http.Handler) error {
		for i := len(middlewares) - 1; i >= 0; i-- {
			handler = middlewares[i](handler)
		}
		target.Method(method, route, handler)
		return nil
	})
}

func (e *testEnv) do(method, path string, body any) *httptest.ResponseRecorder {
	var b bytes.Buffer
	if body != nil {
		_ = json.NewEncoder(&b).Encode(body)
	}
	req := httptest.NewRequest(method, path, &b)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	e.handler.ServeHTTP(rec, req)
	return rec
}

func (e *testEnv) resolveAs(t *testing.T, userID string, ref tenancy.ResourceRef) tenancy.Decision {
	t.Helper()
	d, err := e.resolver.Resolve(context.Background(), tenancy.Principal{UserID: userID, SystemRole: tenancy.SystemRoleMember}, ref)
	require.NoError(t, err)
	return d
}

func TestPermissionAdminEndToEndEnforcement(t *testing.T) {
	env := setupEnv(t)
	base := "/api/v1/admin/permissions"

	// 非 admin 一律拒绝。
	env.actor = tenancy.Principal{UserID: "u1", SystemRole: tenancy.SystemRoleMember}
	require.Equal(t, http.StatusForbidden, env.do(http.MethodGet, base+"/overview", nil).Code)
	require.Equal(t, http.StatusForbidden, env.do(http.MethodPut, base+"/policy", map[string]any{"unclaimed_policy": "open"}).Code)
	env.actor = tenancy.Principal{UserID: "admin-1", SystemRole: tenancy.SystemRoleAdmin}

	// 1. 默认未认领策略 admin_only：成员访问未认领项目拒绝。
	require.False(t, env.resolveAs(t, "u1", tenancy.ResourceRef{WorkspaceID: "ws-x"}).CanRead)

	// 热更新实例默认策略为 viewer：立即只读生效（无需重启）。
	rec := env.do(http.MethodPut, base+"/policy", map[string]any{"unclaimed_policy": "viewer"})
	require.Equal(t, http.StatusOK, rec.Code)
	d := env.resolveAs(t, "u1", tenancy.ResourceRef{WorkspaceID: "ws-x"})
	require.True(t, d.CanRead)
	require.False(t, d.CanWrite)

	rec = env.do(http.MethodPut, base+"/policy", map[string]any{"unclaimed_policy": "not-valid"})
	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.Equal(t, "viewer", env.resolver.UnclaimedPolicy())

	// 持久化到 KV 表：重启新 Resolver 可恢复。
	saved, err := env.acl.GetInstancePolicy(context.Background())
	require.NoError(t, err)
	require.Equal(t, "viewer", saved)

	// 2. 特定用户策略：read_only 覆盖已有项目编辑权限；denied 彻底拒绝。
	require.NoError(t, env.acl.SetProjectMember(context.Background(), "ws-p1", "u1", tenancy.RoleEditor, 10))
	require.True(t, env.resolveAs(t, "u1", tenancy.ResourceRef{WorkspaceID: "ws-p1"}).CanWrite)

	rec = env.do(http.MethodPut, base+"/users/u1/policy", map[string]any{"access_mode": "read_only"})
	require.Equal(t, http.StatusOK, rec.Code)
	d = env.resolveAs(t, "u1", tenancy.ResourceRef{WorkspaceID: "ws-p1"})
	require.True(t, d.CanRead)
	require.False(t, d.CanWrite)
	require.Equal(t, tenancy.RoleViewer, d.Role)

	rec = env.do(http.MethodPut, base+"/users/u1/policy", map[string]any{"access_mode": "denied"})
	require.Equal(t, http.StatusOK, rec.Code)
	require.False(t, env.resolveAs(t, "u1", tenancy.ResourceRef{WorkspaceID: "ws-p1"}).Allowed)

	// 目标用户不存在 404；重置回 inherit 恢复正常 ACL。
	require.Equal(t, http.StatusNotFound, env.do(http.MethodPut, base+"/users/ghost/policy", map[string]any{"access_mode": "denied"}).Code)
	require.Equal(t, http.StatusOK, env.do(http.MethodPut, base+"/users/u1/policy", map[string]any{"access_mode": "inherit"}).Code)
	require.True(t, env.resolveAs(t, "u1", tenancy.ResourceRef{WorkspaceID: "ws-p1"}).CanWrite)

	// 3. 用户组：创建、原子成员替换、组项目角色实时生效。
	rec = env.do(http.MethodPost, base+"/groups", map[string]any{"name": "外包组", "description": "只读协作"})
	require.Equal(t, http.StatusCreated, rec.Code)
	var created map[string]any
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &created))
	gid := created["data"].(map[string]any)["group_id"].(string)
	require.NotEmpty(t, gid)

	// 重名组 409。
	require.Equal(t, http.StatusConflict, env.do(http.MethodPost, base+"/groups", map[string]any{"name": "外包组"}).Code)

	// 含不存在用户成员 400 且整体不写。
	require.Equal(t, http.StatusBadRequest, env.do(http.MethodPut, base+"/groups/"+gid+"/members", map[string]any{"user_ids": []string{"u1", "ghost"}}).Code)
	g, err := env.acl.GetUserGroup(context.Background(), gid)
	require.NoError(t, err)
	require.Empty(t, g.MemberUserIDs)

	require.Equal(t, http.StatusOK, env.do(http.MethodPut, base+"/groups/"+gid+"/members", map[string]any{"user_ids": []string{"u2"}}).Code)
	require.Equal(t, http.StatusBadRequest, env.do(http.MethodPut, base+"/groups/"+gid+"/projects/ws-p2", map[string]any{"role": "owner"}).Code)
	require.Equal(t, http.StatusOK, env.do(http.MethodPut, base+"/groups/"+gid+"/projects/ws-p2", map[string]any{"role": "editor"}).Code)
	require.True(t, env.resolveAs(t, "u2", tenancy.ResourceRef{WorkspaceID: "ws-p2"}).CanWrite)
	require.False(t, env.resolveAs(t, "u3", tenancy.ResourceRef{WorkspaceID: "ws-p2"}).CanRead)

	// 把 u3 加入组：下一次 Resolve 立即获得写权限（无需换 token）。
	require.Equal(t, http.StatusOK, env.do(http.MethodPut, base+"/groups/"+gid+"/members", map[string]any{"user_ids": []string{"u2", "u3"}}).Code)
	require.True(t, env.resolveAs(t, "u3", tenancy.ResourceRef{WorkspaceID: "ws-p2"}).CanWrite)

	// 删除组原子清除 ACL：u3 立即失去组写权限，回落到实例 viewer 默认只读。
	rec = env.do(http.MethodDelete, base+"/groups/"+gid, nil)
	require.Equal(t, http.StatusNoContent, rec.Code)
	d = env.resolveAs(t, "u3", tenancy.ResourceRef{WorkspaceID: "ws-p2"})
	require.True(t, d.CanRead)
	require.False(t, d.CanWrite)

	// 实例策略切回 admin_only：未认领回落也立即收紧为不可访问。
	require.Equal(t, http.StatusOK, env.do(http.MethodPut, base+"/policy", map[string]any{"unclaimed_policy": "admin_only"}).Code)
	require.False(t, env.resolveAs(t, "u3", tenancy.ResourceRef{WorkspaceID: "ws-p2"}).Allowed)
	require.False(t, env.resolveAs(t, "u1", tenancy.ResourceRef{WorkspaceID: "ws-x"}).CanRead)
}
