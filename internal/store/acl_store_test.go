package store

import (
	"context"
	"errors"
	"testing"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/stretchr/testify/require"
)

func TestSQLACLStoreWithResolver(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	acl := NewSQLACLStore(st.Bun())
	resolver, err := tenancy.NewResolver(acl, tenancy.PolicyConfig{UnclaimedPolicy: "admin_only"})
	require.NoError(t, err)

	now := int64(1_700_000_000_000)
	member := tenancy.Principal{UserID: "user-member", SystemRole: tenancy.SystemRoleMember}
	admin := tenancy.Principal{UserID: "user-admin", SystemRole: tenancy.SystemRoleAdmin}

	// Unclaimed workspace (0 rows in project_members): member denied, admin allowed.
	decision, err := resolver.Resolve(ctx, member, tenancy.ResourceRef{WorkspaceID: "ws-unclaimed"})
	require.NoError(t, err)
	require.False(t, decision.Allowed)
	require.Equal(t, tenancy.ReasonUnclaimedAdminOnlyDenied, decision.Reason)

	decision, err = resolver.Resolve(ctx, admin, tenancy.ResourceRef{WorkspaceID: "ws-unclaimed"})
	require.NoError(t, err)
	require.True(t, decision.Allowed)
	require.True(t, decision.IsAdminBypass)

	role, found, err := acl.ProjectMembership(ctx, "ws-unclaimed", "user-member")
	require.NoError(t, err)
	require.False(t, found)
	require.Equal(t, tenancy.RoleNone, role)

	// Claim workspace ws1 and grant roles.
	require.NoError(t, acl.SetProjectMember(ctx, "ws1", "owner-1", tenancy.RoleOwner, now))
	require.NoError(t, acl.SetProjectMember(ctx, "ws1", "editor-1", tenancy.RoleEditor, now))
	require.NoError(t, acl.SetProjectMember(ctx, "ws1", "viewer-1", tenancy.RoleViewer, now))

	role, found, err = acl.ProjectMembership(ctx, "ws1", "editor-1")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, tenancy.RoleEditor, role)

	// Claimed but not a member -> found=true, RoleNone.
	role, found, err = acl.ProjectMembership(ctx, "ws1", "outsider")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, tenancy.RoleNone, role)

	decision, err = resolver.Resolve(ctx, tenancy.Principal{UserID: "outsider", SystemRole: tenancy.SystemRoleMember}, tenancy.ResourceRef{WorkspaceID: "ws1"})
	require.NoError(t, err)
	require.False(t, decision.Allowed)
	require.Equal(t, tenancy.ReasonACLDenied, decision.Reason)

	// Project inheritance for sessions with mode='inherited'.
	require.NoError(t, acl.UpsertSessionACL(ctx, "sess-inherited", "ws1", "inherited", now))
	ws, err := acl.ResolveSessionWorkspace(ctx, "sess-inherited")
	require.NoError(t, err)
	require.Equal(t, "ws1", ws)

	decision, err = resolver.Resolve(ctx, tenancy.Principal{UserID: "editor-1", SystemRole: tenancy.SystemRoleMember}, tenancy.ResourceRef{SessionID: "sess-inherited"})
	require.NoError(t, err)
	require.True(t, decision.Allowed)
	require.True(t, decision.CanRead)
	require.True(t, decision.CanWrite)
	require.False(t, decision.CanManageACL)
	require.Equal(t, tenancy.RoleEditor, decision.Role)
	require.Equal(t, tenancy.ReasonProjectInherited, decision.Reason)

	decision, err = resolver.Resolve(ctx, tenancy.Principal{UserID: "viewer-1", SystemRole: tenancy.SystemRoleMember}, tenancy.ResourceRef{SessionID: "sess-inherited"})
	require.NoError(t, err)
	require.True(t, decision.Allowed)
	require.True(t, decision.CanRead)
	require.False(t, decision.CanWrite)

	decision, err = resolver.Resolve(ctx, tenancy.Principal{UserID: "owner-1", SystemRole: tenancy.SystemRoleMember}, tenancy.ResourceRef{SessionID: "sess-inherited"})
	require.NoError(t, err)
	require.True(t, decision.Allowed)
	require.True(t, decision.CanManageACL)

	// Custom ACL session (mode='members'): project editor who is not a session
	// member is denied; project owner keeps management rights only.
	require.NoError(t, acl.UpsertSessionACL(ctx, "sess-custom", "ws1", "members", now))
	mode, ok, err := acl.SessionACLMode(ctx, "sess-custom")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, "members", mode)

	mode, ok, err = acl.SessionACLMode(ctx, "sess-missing")
	require.NoError(t, err)
	require.False(t, ok)
	require.Equal(t, "", mode)

	decision, err = resolver.Resolve(ctx, tenancy.Principal{UserID: "editor-1", SystemRole: tenancy.SystemRoleMember}, tenancy.ResourceRef{SessionID: "sess-custom"})
	require.NoError(t, err)
	require.False(t, decision.Allowed)
	require.Equal(t, tenancy.ReasonACLDenied, decision.Reason)

	decision, err = resolver.Resolve(ctx, tenancy.Principal{UserID: "owner-1", SystemRole: tenancy.SystemRoleMember}, tenancy.ResourceRef{SessionID: "sess-custom"})
	require.NoError(t, err)
	require.True(t, decision.Allowed)
	require.True(t, decision.CanManageACL)
	require.False(t, decision.CanWrite)
	require.Equal(t, tenancy.ReasonSessionProjectOwnerManageOnly, decision.Reason)

	require.NoError(t, acl.SetSessionMember(ctx, "sess-custom", "session-editor", tenancy.RoleEditor))
	role, ok, err = acl.SessionMemberRole(ctx, "sess-custom", "session-editor")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, tenancy.RoleEditor, role)
	_, ok, err = acl.SessionMemberRole(ctx, "sess-custom", "editor-1")
	require.NoError(t, err)
	require.False(t, ok)

	decision, err = resolver.Resolve(ctx, tenancy.Principal{UserID: "session-editor", SystemRole: tenancy.SystemRoleMember}, tenancy.ResourceRef{SessionID: "sess-custom"})
	require.NoError(t, err)
	require.True(t, decision.Allowed)
	require.True(t, decision.CanWrite)
	require.Equal(t, tenancy.ReasonSessionMember, decision.Reason)

	// Unknown session cannot be resolved.
	_, err = acl.ResolveSessionWorkspace(ctx, "sess-missing")
	require.Error(t, err)
	require.True(t, errors.Is(err, tenancy.ErrNotFound))

	// Last-owner protection.
	count, err := acl.ProjectOwnerCount(ctx, "ws1")
	require.NoError(t, err)
	require.Equal(t, 1, count)

	err = acl.RemoveProjectMember(ctx, "ws1", "owner-1")
	require.Error(t, err)
	require.True(t, errors.Is(err, tenancy.ErrLastOwner))
	role, found, err = acl.ProjectMembership(ctx, "ws1", "owner-1")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, tenancy.RoleOwner, role)

	// Demoting the last owner is also rejected.
	err = acl.SetProjectMember(ctx, "ws1", "owner-1", tenancy.RoleEditor, now+1)
	require.Error(t, err)
	require.True(t, errors.Is(err, tenancy.ErrLastOwner))

	// With a second owner, removing the first succeeds.
	require.NoError(t, acl.SetProjectMember(ctx, "ws1", "owner-2", tenancy.RoleOwner, now+2))
	count, err = acl.ProjectOwnerCount(ctx, "ws1")
	require.NoError(t, err)
	require.Equal(t, 2, count)
	require.NoError(t, acl.RemoveProjectMember(ctx, "ws1", "owner-1"))
	count, err = acl.ProjectOwnerCount(ctx, "ws1")
	require.NoError(t, err)
	require.Equal(t, 1, count)

	// Removing a non-owner and a missing member works.
	require.NoError(t, acl.RemoveProjectMember(ctx, "ws1", "editor-1"))
	require.NoError(t, acl.RemoveProjectMember(ctx, "ws1", "nobody"))

	err = acl.SetProjectMember(ctx, "ws1", "bad-role-user", tenancy.Role("superuser"), now)
	require.Error(t, err)
	require.True(t, errors.Is(err, tenancy.ErrInvalidRole))
}
