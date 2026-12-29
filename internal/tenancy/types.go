// Package tenancy implements the three-level tenant model (user, project,
// session) authorization rules and filesystem whitelist policy for the
// Gateway. Every REST, WebSocket, fs and draft path must go through
// Resolver.Resolve or PathPolicy; handlers must not re-implement ACL checks.
package tenancy

import (
	"errors"
	"fmt"
)

// Gateway自产错误码（与 docs/PLAN.md §4.3 / §20.4 保持一致，不与上游 4xxxx 冲突）。
const (
	CodePathForbidden   = 42007 // PATH_FORBIDDEN_BY_POLICY
	CodeTenantForbidden = 42010 // TENANT_FORBIDDEN
	CodeSessionNotFound = 40401 // 上游会话不存在（透传语义）
)

// Role is a tenant role granted inside a project or a custom session ACL.
// The zero value RoleNone means "no role granted".
type Role string

const (
	RoleNone   Role = ""
	RoleViewer Role = "viewer"
	RoleEditor Role = "editor"
	RoleOwner  Role = "owner"
)

// Level maps a role to its privilege level:
// none=0, viewer=1, editor=2, owner=3. Unknown roles map to 0.
func (r Role) Level() int {
	switch r {
	case RoleViewer:
		return 1
	case RoleEditor:
		return 2
	case RoleOwner:
		return 3
	default:
		return 0
	}
}

// Valid reports whether r is one of the three granted tenant roles.
func (r Role) Valid() bool {
	return r == RoleViewer || r == RoleEditor || r == RoleOwner
}

// SystemRole is the system-wide role of a principal.
type SystemRole string

const (
	SystemRoleAdmin  SystemRole = "admin"
	SystemRoleMember SystemRole = "member"
)

// Principal identifies the authenticated caller.
type Principal struct {
	UserID     string
	SystemRole SystemRole
}

// IsAdmin reports whether the principal is a Gateway system administrator.
func (p Principal) IsAdmin() bool {
	return p.SystemRole == SystemRoleAdmin
}

// ResourceRef identifies the tenant resource being accessed. When WorkspaceID
// is empty and SessionID is set the resolver resolves the session's workspace
// through the ACLStore.
type ResourceRef struct {
	WorkspaceID string
	SessionID   string
}

// Decision is the single authorization result returned by Resolve.
//
// Capability matrix (Intentionally strict, see docs/PLAN.md §8.1 and §22.16(A)):
//
//	project viewer  : CanRead
//	project editor  : CanRead, CanWrite, CanManageMetadata
//	project owner   : CanRead, CanWrite, CanManageMetadata, CanManageACL
//	session viewer  : CanRead
//	session editor  : CanRead, CanWrite, CanManageMetadata (never CanManageACL)
//	session owner   : same as session editor (session_members only defines viewer|editor;
//	                  CanManageACL stays false for any session member)
//	admin           : everything, IsAdminBypass=true
//
// Allowed means "at least one capability is granted". Handlers must check the
// specific capability (CanRead for GET/stream, CanWrite for prompts/locks,
// CanManageACL for member/ACL mutations) rather than Allowed alone.
type Decision struct {
	Allowed           bool
	Role              Role
	CanRead           bool
	CanWrite          bool
	CanManageMetadata bool
	CanManageACL      bool
	IsAdminBypass     bool
	Reason            string
}

// Stable audit reasons returned in Decision.Reason.
const (
	ReasonAdminBypass                   = "admin_bypass"
	ReasonSessionMember                 = "session_member"
	ReasonSessionProjectOwnerManageOnly = "project_owner_manage_only"
	ReasonProjectInherited              = "project_inherited"
	ReasonUnclaimedAdminOnlyDenied      = "unclaimed_admin_only_denied"
	ReasonUnclaimedOpen                 = "unclaimed_open"
	ReasonUnclaimedOwnerMatch           = "unclaimed_owner_match"
	ReasonUnclaimedOwnerDenied          = "unclaimed_owner_denied"
	ReasonACLDenied                     = "acl_denied"
	ReasonSessionNotFound               = "session_not_found"
	ReasonInvalidResource               = "invalid_resource"
)

// Sentinel errors. Callers can use errors.Is / errors.As.
var (
	ErrNotFound               = errors.New("tenancy: resource not found")
	ErrInvalidResource        = errors.New("tenancy: invalid resource reference")
	ErrNoStore                = errors.New("tenancy: acl store is nil")
	ErrLastOwner              = errors.New("tenancy: cannot remove or demote the last project owner")
	ErrInvalidUnclaimedPolicy = errors.New("tenancy: invalid unclaimed policy")
	ErrInvalidRole            = errors.New("tenancy: invalid role")
)

// PathForbiddenError is returned for filesystem policy violations. It carries
// structured fields (Code 42007, Reason, requested Path) so handlers can map
// it to the gateway error envelope without exposing sensitive details in the
// human-readable message.
type PathForbiddenError struct {
	Code   int
	Reason string
	Path   string
}

func (e *PathForbiddenError) Error() string {
	return fmt.Sprintf("tenancy: path forbidden (%s)", e.Reason)
}

// GatewayCode returns the gateway error code (42007) for the error envelope.
func (e *PathForbiddenError) GatewayCode() int {
	if e.Code == 0 {
		return CodePathForbidden
	}
	return e.Code
}

func denyDecision(reason string) Decision {
	return Decision{Allowed: false, Role: RoleNone, Reason: reason}
}
