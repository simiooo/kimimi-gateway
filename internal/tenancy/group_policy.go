package tenancy

import "context"

// GroupACLStore is an optional extension store resolved by Resolver when
// non-nil. Group grants apply on top of direct user ACLs by taking the highest
// role; group roles never grant project owner (viewer/editor only).
type GroupACLStore interface {
	// ProjectGroupAccess returns the highest group role for userID in
	// workspaceID and whether workspaceID has any group ACL rows at all.
	ProjectGroupAccess(ctx context.Context, workspaceID, userID string) (bestRole Role, workspaceHasGroupACL bool, err error)
	// SessionGroupAccess returns the highest group role for userID in
	// sessionID's custom group ACL (RoleNone when none).
	SessionGroupAccess(ctx context.Context, sessionID, userID string) (bestRole Role, err error)
}

// UserPolicy is a per-user instance-level override for non-admin principals.
type UserPolicy struct {
	// AccessMode: "" or "inherit" (follow normal ACL), "read_only" (strip all
	// write/metadata/ACL-management capabilities), "denied" (deny all access).
	AccessMode string `json:"access_mode"`
	// UnclaimedPolicy: "" inherit instance policy, otherwise overrides the
	// instance unclaimed policy for this user ("admin_only" | "viewer" | "open").
	UnclaimedPolicy string `json:"unclaimed_policy"`
}

// UserPolicyStore is an optional extension store for per-user policy lookup.
type UserPolicyStore interface {
	UserPolicyForUser(ctx context.Context, userID string) (UserPolicy, error)
}

const (
	UserAccessInherit  = "inherit"
	UserAccessReadOnly = "read_only"
	UserAccessDenied   = "denied"

	ReasonUserPolicyDenied   = "user_policy_denied"
	ReasonUserPolicyReadOnly = "user_policy_read_only"
	ReasonGroupInherited     = "group_inherited"
	ReasonUnclaimedViewer    = "unclaimed_viewer"
)

func maxRole(a, b Role) Role {
	if b.Level() > a.Level() {
		return b
	}
	return a
}

func applyUserAccessMode(d Decision, mode string) Decision {
	if !d.Allowed || mode == "" || mode == UserAccessInherit {
		return d
	}
	if mode == UserAccessDenied {
		return denyDecision(ReasonUserPolicyDenied)
	}
	if mode == UserAccessReadOnly {
		if d.CanWrite || d.CanManageMetadata || d.CanManageACL || d.Role.Level() > RoleViewer.Level() {
			d.CanWrite = false
			d.CanManageMetadata = false
			d.CanManageACL = false
			if d.Role.Level() > RoleViewer.Level() {
				d.Role = RoleViewer
			}
			d.Reason = ReasonUserPolicyReadOnly
		}
		d.Allowed = d.CanRead || d.CanWrite || d.CanManageMetadata || d.CanManageACL
	}
	return d
}
