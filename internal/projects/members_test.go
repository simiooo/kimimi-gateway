package projects

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

func TestMemberLifecyclePutListRemove(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	ws := "wd_a"
	env.fake.addWorkspace(fakeWorkspace{ID: ws, Root: env.allowedDir + "/proj1", Name: "A"})
	env.grant(ws, "alice", tenancy.RoleOwner)
	env.addUser("bob", "bobuser")
	env.addUser("carol", "caroluser")
	alice := memberPrincipal("alice")

	m, err := env.svc.PutMember(ctx, alice, ws, "bob", tenancy.RoleEditor)
	require.NoError(t, err)
	require.Equal(t, "bob", m.UserID)
	require.Equal(t, "editor", m.Role)
	require.Equal(t, "bobuser", m.Username)
	require.Greater(t, m.AddedAtMs, int64(0))
	require.Equal(t, []string{"bob@" + ws + "=editor"}, env.usedAdded())

	// Replaying the same role is idempotent: same row, same added_at, no duplicate callback.
	env.advance(1000)
	m2, err := env.svc.PutMember(ctx, alice, ws, "bob", tenancy.RoleEditor)
	require.NoError(t, err)
	require.Equal(t, m.AddedAtMs, m2.AddedAtMs)
	require.Equal(t, 1, len(env.usedAdded()))
	var count int
	require.NoError(t, env.st.SQLDB().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM project_members WHERE workspace_id = ? AND user_id = ?`, ws, "bob").Scan(&count))
	require.Equal(t, 1, count)

	// Add another viewer; list contains owner + bob(editor) + carol(viewer).
	_, err = env.svc.PutMember(ctx, alice, ws, "carol", tenancy.RoleViewer)
	require.NoError(t, err)
	list, err := env.svc.ListMembers(ctx, alice, ws)
	require.NoError(t, err)
	require.Equal(t, ws, list.WorkspaceID)
	require.Len(t, list.Members, 3)
	roles := map[string]string{}
	for _, mem := range list.Members {
		roles[mem.UserID] = mem.Role
	}
	require.Equal(t, "owner", roles["alice"])
	require.Equal(t, "editor", roles["bob"])
	require.Equal(t, "viewer", roles["carol"])

	// Viewer can read the member list too.
	viewerList, err := env.svc.ListMembers(ctx, memberPrincipal("carol"), ws)
	require.NoError(t, err)
	require.Len(t, viewerList.Members, 3)

	// Downgrade bob editor->viewer fires OnAccessRevoked.
	_, err = env.svc.PutMember(ctx, alice, ws, "bob", tenancy.RoleViewer)
	require.NoError(t, err)
	require.Contains(t, env.usedRevoked(), "bob@"+ws)

	// Upgrade bob viewer->editor fires OnMemberAdded.
	_, err = env.svc.PutMember(ctx, alice, ws, "bob", tenancy.RoleEditor)
	require.NoError(t, err)
	require.Contains(t, env.usedAdded(), "bob@"+ws+"=editor")

	// Remove bob: callback fires, list no longer contains bob.
	require.NoError(t, env.svc.RemoveMember(ctx, alice, ws, "bob"))
	revokedBefore := len(env.usedRevoked())
	require.GreaterOrEqual(t, revokedBefore, 2)
	list, err = env.svc.ListMembers(ctx, alice, ws)
	require.NoError(t, err)
	for _, mem := range list.Members {
		require.NotEqual(t, "bob", mem.UserID)
	}
	// Removing again is idempotent and does not emit another callback.
	require.NoError(t, env.svc.RemoveMember(ctx, alice, ws, "bob"))
	require.Equal(t, revokedBefore, len(env.usedRevoked()))
}

func TestMemberLastOwnerProtection(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	ws := "wd_a"
	env.grant(ws, "alice", tenancy.RoleOwner)
	alice := memberPrincipal("alice")

	_, err := env.svc.PutMember(ctx, alice, ws, "alice", tenancy.RoleViewer)
	require.ErrorIs(t, err, tenancy.ErrLastOwner)
	_, err = env.svc.PutMember(ctx, alice, ws, "alice", tenancy.RoleEditor)
	require.ErrorIs(t, err, tenancy.ErrLastOwner)
	err = env.svc.RemoveMember(ctx, alice, ws, "alice")
	require.ErrorIs(t, err, tenancy.ErrLastOwner)

	// With two owners the first can step down; then the remaining last owner
	// is protected from removal.
	_, err = env.svc.PutMember(ctx, alice, ws, "bob", tenancy.RoleOwner)
	require.NoError(t, err)
	m, err := env.svc.PutMember(ctx, alice, ws, "alice", tenancy.RoleEditor)
	require.NoError(t, err)
	require.Equal(t, "editor", m.Role)
	err = env.svc.RemoveMember(ctx, memberPrincipal("bob"), ws, "bob")
	require.ErrorIs(t, err, tenancy.ErrLastOwner)
	require.NoError(t, env.svc.RemoveMember(ctx, memberPrincipal("bob"), ws, "alice"))
}

func TestMemberPermissions(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	ws := "wd_a"
	env.grant(ws, "alice", tenancy.RoleOwner)
	env.grant(ws, "bob", tenancy.RoleEditor)
	env.grant(ws, "carol", tenancy.RoleViewer)
	alice := memberPrincipal("alice")

	// Non-member cannot list members.
	_, err := env.svc.ListMembers(ctx, memberPrincipal("dave"), ws)
	require.ErrorIs(t, err, ErrTenantForbidden)

	// Editor, viewer and non-member cannot mutate member ACL.
	for _, p := range []tenancy.Principal{memberPrincipal("bob"), memberPrincipal("carol"), memberPrincipal("dave")} {
		_, err := env.svc.PutMember(ctx, p, ws, "carol", tenancy.RoleEditor)
		require.ErrorIs(t, err, ErrTenantForbidden)
		err = env.svc.RemoveMember(ctx, p, ws, "carol")
		require.ErrorIs(t, err, ErrTenantForbidden)
	}

	// Invalid inputs.
	_, err = env.svc.PutMember(ctx, alice, ws, "carol", tenancy.Role("superuser"))
	require.ErrorIs(t, err, tenancy.ErrInvalidRole)
	_, err = env.svc.PutMember(ctx, alice, ws, "  ", tenancy.RoleViewer)
	require.ErrorIs(t, err, ErrInvalidInput)
	err = env.svc.RemoveMember(ctx, alice, ws, "  ")
	require.ErrorIs(t, err, ErrInvalidInput)

	// Admin bypasses project ACL.
	_, err = env.svc.PutMember(ctx, adminPrincipal("admin"), ws, "dave", tenancy.RoleViewer)
	require.NoError(t, err)
}

func TestMemberUnclaimedProjectHandling(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	ws := "wd_unclaimed"

	// Non-admin denied on unclaimed project.
	_, err := env.svc.ListMembers(ctx, memberPrincipal("alice"), ws)
	require.ErrorIs(t, err, ErrTenantForbidden)
	_, err = env.svc.PutMember(ctx, memberPrincipal("alice"), ws, "bob", tenancy.RoleOwner)
	require.ErrorIs(t, err, ErrTenantForbidden)

	// Admin can list (empty) and add the first member, which claims the project.
	admin := adminPrincipal("admin")
	list, err := env.svc.ListMembers(ctx, admin, ws)
	require.NoError(t, err)
	require.Equal(t, ws, list.WorkspaceID)
	require.Empty(t, list.Members)
	_, err = env.svc.PutMember(ctx, admin, ws, "bob", tenancy.RoleOwner)
	require.NoError(t, err)

	// Now bob (project owner) can read members.
	list, err = env.svc.ListMembers(ctx, memberPrincipal("bob"), ws)
	require.NoError(t, err)
	require.Len(t, list.Members, 1)
}
