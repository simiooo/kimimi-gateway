package store

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

func insertTestUser(t *testing.T, st *Store, userID string, role tenancy.SystemRole) {
	t.Helper()
	_, err := st.Bun().ExecContext(context.Background(),
		`INSERT INTO users (user_id, username, password_hash, system_role, disabled, created_at_ms, updated_at_ms)
		 VALUES (?, ?, 'hash', ?, 0, 1, 1)`, userID, userID, string(role))
	require.NoError(t, err)
}

func TestPermissionStoreMigrationsGroupsAndPolicies(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	acl := NewSQLACLStore(st.Bun())

	insertTestUser(t, st, "u1", tenancy.SystemRoleMember)
	insertTestUser(t, st, "u2", tenancy.SystemRoleMember)
	insertTestUser(t, st, "u3", tenancy.SystemRoleMember)

	// 迁移可重复执行（幂等）。
	require.NoError(t, RunMigrations(ctx, st))

	g, err := acl.CreateUserGroup(ctx, "g1", "研发组", "内部研发", 10)
	require.NoError(t, err)
	require.Empty(t, g.MemberUserIDs)
	_, err = acl.CreateUserGroup(ctx, "g2", "研发组", "重复名", 11)
	require.ErrorIs(t, err, ErrGroupNameTaken)

	g, err = acl.ReplaceGroupMembers(ctx, "g1", []string{"u1", "u2", "u1"}, 12)
	require.NoError(t, err)
	require.Equal(t, []string{"u1", "u2"}, g.MemberUserIDs)

	// 原子性：含不存在用户的批量替换整批失败，原成员不被清空。
	_, err = acl.ReplaceGroupMembers(ctx, "g1", []string{"u3", "ghost-user"}, 13)
	require.ErrorIs(t, err, ErrGroupUserInvalid)
	g, err = acl.GetUserGroup(ctx, "g1")
	require.NoError(t, err)
	require.Equal(t, []string{"u1", "u2"}, g.MemberUserIDs)

	// 组角色只允许 viewer/editor，owner 拒绝以守护最后 owner 不变量。
	require.NoError(t, acl.SetGroupProjectRole(ctx, "g1", "ws1", tenancy.RoleEditor, 14))
	require.ErrorIs(t, acl.SetGroupProjectRole(ctx, "g1", "ws1", tenancy.RoleOwner, 14), ErrGroupRoleInvalid)
	role, hasGroupACL, err := acl.ProjectGroupAccess(ctx, "ws1", "u1")
	require.NoError(t, err)
	require.Equal(t, tenancy.RoleEditor, role)
	require.True(t, hasGroupACL)
	role, _, err = acl.ProjectGroupAccess(ctx, "ws1", "u3")
	require.NoError(t, err)
	require.Equal(t, tenancy.RoleNone, role)

	// 删除组原子清理所有成员与 ACL 行。
	require.NoError(t, acl.DeleteUserGroup(ctx, "g1"))
	groups, err := acl.ListUserGroups(ctx)
	require.NoError(t, err)
	require.Empty(t, groups)
	_, hasGroupACL, err = acl.ProjectGroupAccess(ctx, "ws1", "u1")
	require.NoError(t, err)
	require.False(t, hasGroupACL)

	// 用户策略持久化与重置删除。
	up, err := acl.SetUserPolicy(ctx, "u2", tenancy.UserPolicy{AccessMode: tenancy.UserAccessReadOnly, UnclaimedPolicy: "viewer"}, 15)
	require.NoError(t, err)
	require.Equal(t, tenancy.UserAccessReadOnly, up.AccessMode)
	loaded, err := acl.UserPolicyForUser(ctx, "u2")
	require.NoError(t, err)
	require.Equal(t, tenancy.UserPolicy{AccessMode: "read_only", UnclaimedPolicy: "viewer"}, loaded)
	_, err = acl.SetUserPolicy(ctx, "ghost", tenancy.UserPolicy{AccessMode: "denied"}, 16)
	require.ErrorIs(t, err, ErrPolicyUserNotFound)
	_, err = acl.SetUserPolicy(ctx, "u2", tenancy.UserPolicy{AccessMode: "inherit"}, 17)
	require.NoError(t, err)
	loaded, _ = acl.UserPolicyForUser(ctx, "u2")
	require.Equal(t, tenancy.UserPolicy{AccessMode: "inherit"}, loaded)

	// 实例策略 KV 持久化。
	require.NoError(t, acl.SetInstancePolicy(ctx, "viewer", 18))
	val, err := acl.GetInstancePolicy(ctx)
	require.NoError(t, err)
	require.Equal(t, "viewer", val)

	// 总览聚合。
	require.NoError(t, acl.SetProjectMember(ctx, "ws2", "u1", tenancy.RoleViewer, 19))
	ov, err := acl.GetPermissionOverview(ctx)
	require.NoError(t, err)
	require.Equal(t, "viewer", ov.UnclaimedPolicy)
	require.Contains(t, ov.WorkspaceIDs, "ws2")
	require.NotContains(t, ov.WorkspaceIDs, "ws1")
}
