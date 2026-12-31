package tenancy

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

type fakeGroupACL struct {
	projectRoles   map[string]map[string]Role // ws -> userID -> role (already resolved per user for simplicity)
	projectClaimed map[string]bool
	sessionRoles   map[string]map[string]Role
}

func (f *fakeGroupACL) ProjectGroupAccess(_ context.Context, ws, uid string) (Role, bool, error) {
	return f.projectRoles[ws][uid], f.projectClaimed[ws] || len(f.projectRoles[ws]) > 0, nil
}
func (f *fakeGroupACL) SessionGroupAccess(_ context.Context, sid, uid string) (Role, error) {
	return f.sessionRoles[sid][uid], nil
}

type fakeUserPolicies map[string]UserPolicy

func (f fakeUserPolicies) UserPolicyForUser(_ context.Context, uid string) (UserPolicy, error) {
	return f[uid], nil
}

func TestGroupACLAndUserPolicyResolution(t *testing.T) {
	ctx := context.Background()
	store := NewFakeACLStore()
	r, err := NewResolver(store, PolicyConfig{UnclaimedPolicy: "admin_only"})
	require.NoError(t, err)

	member := Principal{UserID: "u1", SystemRole: SystemRoleMember}
	other := Principal{UserID: "u2", SystemRole: SystemRoleMember}

	// 纯组 ACL 的项目视为已认领：未加入组的成员不落入 open 未认领策略。
	r.SetUnclaimedPolicy("open")
	store.SetSessionWorkspace("s-puregroup", "ws-group-only")
	g := &fakeGroupACL{projectClaimed: map[string]bool{"ws-group-only": true}}
	r.Groups = g
	d, err := r.Resolve(ctx, other, ResourceRef{WorkspaceID: "ws-group-only"})
	require.NoError(t, err)
	require.False(t, d.Allowed, "group-only claimed project must not fall into unclaimed open policy")

	// 组角色与用户角色取最高：组 editor 给非成员提权；用户已有 editor 不被组 viewer 降级。
	store.SetProjectRole("ws1", "u1", RoleEditor)
	g.projectRoles = map[string]map[string]Role{"ws1": {"u1": RoleViewer}}
	d, err = r.Resolve(ctx, member, ResourceRef{WorkspaceID: "ws1"})
	require.NoError(t, err)
	require.Equal(t, RoleEditor, d.Role)
	require.True(t, d.CanWrite)

	g.projectRoles["ws1"]["u2"] = RoleEditor
	d, err = r.Resolve(ctx, other, ResourceRef{WorkspaceID: "ws1"})
	require.NoError(t, err)
	require.True(t, d.CanWrite)
	require.False(t, d.CanManageACL)
	require.Equal(t, ReasonGroupInherited, d.Reason)

	// 会话指定成员模式：组 editor 授权生效；不在组也不在个人的成员拒绝。
	store.SetSessionACL("s1", "members", map[string]Role{"u9": RoleEditor})
	store.SetSessionWorkspace("s1", "ws1")
	g.sessionRoles = map[string]map[string]Role{"s1": {"u1": RoleEditor}}
	d, err = r.Resolve(ctx, member, ResourceRef{SessionID: "s1"})
	require.NoError(t, err)
	require.True(t, d.CanWrite)
	d, err = r.Resolve(ctx, other, ResourceRef{SessionID: "s1"})
	require.NoError(t, err)
	require.False(t, d.CanWrite)

	// 用户策略 read_only 剥离写/管理能力并收紧 Allowed；denied 连项目 owner 也拒绝但系统 admin 放行。
	up := fakeUserPolicies{"u1": {AccessMode: UserAccessReadOnly}}
	r.UserPolicies = up
	d, err = r.Resolve(ctx, member, ResourceRef{WorkspaceID: "ws1"})
	require.NoError(t, err)
	require.True(t, d.CanRead)
	require.False(t, d.CanWrite)
	require.False(t, d.CanManageMetadata)

	store.SetProjectRole("ws-owner", "u1", RoleOwner)
	store.SetSessionACL("s-own", "members", map[string]Role{"u2": RoleViewer})
	store.SetSessionWorkspace("s-own", "ws-owner")
	d, err = r.Resolve(ctx, member, ResourceRef{SessionID: "s-own"})
	require.NoError(t, err)
	require.False(t, d.CanManageACL)
	require.False(t, d.Allowed, "owner manage-only stripped by read_only becomes not allowed")

	up["u1"] = UserPolicy{AccessMode: UserAccessDenied}
	d, err = r.Resolve(ctx, member, ResourceRef{WorkspaceID: "ws-owner"})
	require.NoError(t, err)
	require.False(t, d.Allowed)
	require.Equal(t, ReasonUserPolicyDenied, d.Reason)
	d, err = r.Resolve(ctx, Principal{UserID: "u1", SystemRole: SystemRoleAdmin}, ResourceRef{WorkspaceID: "ws-owner"})
	require.NoError(t, err)
	require.True(t, d.IsAdminBypass)

	// 每用户未认领策略覆盖 + 实例 viewer 策略。
	up["u2"] = UserPolicy{UnclaimedPolicy: "viewer"}
	r.SetUnclaimedPolicy("viewer")
	d, err = r.Resolve(ctx, other, ResourceRef{WorkspaceID: "ws-unclaimed"})
	require.NoError(t, err)
	require.True(t, d.CanRead)
	require.False(t, d.CanWrite)
	require.Equal(t, ReasonUnclaimedViewer, d.Reason)

	// 运行时热更新与非法值保护 + 并发读写无数据竞争。
	require.NoError(t, r.SetUnclaimedPolicy("editor"))
	require.Equal(t, "editor", r.UnclaimedPolicy())
	require.Error(t, r.SetUnclaimedPolicy("bogus"))
	require.Equal(t, "editor", r.UnclaimedPolicy())

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			_ = r.SetUnclaimedPolicy("viewer")
			_ = r.SetUnclaimedPolicy("open")
		}()
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				_, _ = r.Resolve(ctx, other, ResourceRef{WorkspaceID: "ws-unclaimed-2"})
			}
		}()
	}
	wg.Wait()
}
