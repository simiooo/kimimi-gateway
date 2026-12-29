package tenancy

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// ACLStore is the storage abstraction needed by Resolver. The store package
// implements it; FakeACLStore provides an in-memory implementation for tests
// and integration development.
type ACLStore interface {
	// ResolveSessionWorkspace returns the workspace owning sessionID, or
	// ("", ErrNotFound) when the session is unknown.
	ResolveSessionWorkspace(ctx context.Context, sessionID string) (workspaceID string, err error)
	// ProjectMembership returns the project-level role for userID in
	// workspaceID. found=false means the workspace has no project_acl row at
	// all (an unclaimed resource). found=true with RoleNone means the
	// workspace is claimed but userID is not a member.
	ProjectMembership(ctx context.Context, workspaceID, userID string) (role Role, found bool, err error)
	// SessionACLMode returns the session ACL mode: "inherited" or "members".
	// found=false means the session has no session_acl row.
	SessionACLMode(ctx context.Context, sessionID string) (mode string, found bool, err error)
	// SessionMemberRole returns the role of userID in sessionID's custom
	// member list.
	SessionMemberRole(ctx context.Context, sessionID, userID string) (role Role, found bool, err error)
	// ProjectOwnerCount returns the number of owners in workspaceID's project
	// ACL. It is an optional helper used for last-owner checks.
	ProjectOwnerCount(ctx context.Context, workspaceID string) (int, error)
}

// PolicyConfig configures the resolver. UnclaimedPolicy governs resources
// that have no project_acl row (for example sessions/workspaces created
// directly in the upstream TUI or official web UI):
//
//	""            -> treated as "admin_only" (secure default)
//	"admin_only"  -> only system admins can see/use them
//	"open"        -> every registered user gets read+write as editor (no ACL admin)
//	"owner:<uid>" -> only <uid> is treated as owner; everyone else is denied
type PolicyConfig struct {
	UnclaimedPolicy string
}

// Resolver is the single authorization entry point for REST/WS/fs/draft
// operations.
type Resolver struct {
	Store  ACLStore
	Config PolicyConfig
}

// NewResolver validates cfg and constructs a Resolver.
func NewResolver(store ACLStore, cfg PolicyConfig) (*Resolver, error) {
	if _, err := parseUnclaimedPolicy(cfg.UnclaimedPolicy); err != nil {
		return nil, err
	}
	return &Resolver{Store: store, Config: cfg}, nil
}

type unclaimedKind int

const (
	unclaimedAdminOnly unclaimedKind = iota
	unclaimedOpen
	unclaimedOwner
)

type unclaimedPolicy struct {
	kind     unclaimedKind
	ownerUID string
}

func parseUnclaimedPolicy(raw string) (unclaimedPolicy, error) {
	switch {
	case raw == "" || raw == "admin_only":
		return unclaimedPolicy{kind: unclaimedAdminOnly}, nil
	case raw == "open":
		return unclaimedPolicy{kind: unclaimedOpen}, nil
	case strings.HasPrefix(raw, "owner:"):
		uid := strings.TrimPrefix(raw, "owner:")
		if uid == "" || strings.TrimSpace(uid) != uid {
			return unclaimedPolicy{}, fmt.Errorf("%w: %q", ErrInvalidUnclaimedPolicy, raw)
		}
		return unclaimedPolicy{kind: unclaimedOwner, ownerUID: uid}, nil
	default:
		return unclaimedPolicy{}, fmt.Errorf("%w: %q", ErrInvalidUnclaimedPolicy, raw)
	}
}

func contextErr(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	return ctx.Err()
}

// Resolve returns the authorization decision for p on ref.
//
// Priority (strictly following docs/PLAN.md §22.16(A)):
//  1. system admin -> full access (IsAdminBypass=true), even for unclaimed resources;
//  2. fill in the session's workspace when only session_id is given;
//  3. if the session has a custom ACL (mode="members"), use session_members.
//     A missing member is denied outright (never falls back to the project
//     role for content access); a project owner who is not in session_members
//     keeps management rights only (CanManageACL=true, CanWrite=false);
//  4. otherwise inherit project_acl by project role;
//  5. if project_acl is also missing (unclaimed resource), apply
//     Config.UnclaimedPolicy (default admin_only -> deny non-admin).
func (r *Resolver) Resolve(ctx context.Context, p Principal, ref ResourceRef) (Decision, error) {
	if err := contextErr(ctx); err != nil {
		return denyDecision(ReasonACLDenied), err
	}
	if p.IsAdmin() {
		return Decision{
			Allowed:           true,
			Role:              RoleOwner,
			CanRead:           true,
			CanWrite:          true,
			CanManageMetadata: true,
			CanManageACL:      true,
			IsAdminBypass:     true,
			Reason:            ReasonAdminBypass,
		}, nil
	}
	if ref.WorkspaceID == "" && ref.SessionID == "" {
		return denyDecision(ReasonInvalidResource), ErrInvalidResource
	}
	if r == nil || r.Store == nil {
		return denyDecision(ReasonACLDenied), ErrNoStore
	}

	workspaceID := ref.WorkspaceID
	sessionID := ref.SessionID
	if workspaceID == "" && sessionID != "" {
		ws, err := r.Store.ResolveSessionWorkspace(ctx, sessionID)
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				return denyDecision(ReasonSessionNotFound), fmt.Errorf("%w: session %s", ErrNotFound, sessionID)
			}
			return denyDecision(ReasonSessionNotFound), err
		}
		if ws == "" {
			return denyDecision(ReasonSessionNotFound), fmt.Errorf("%w: session %s has no workspace", ErrNotFound, sessionID)
		}
		workspaceID = ws
	}

	if sessionID != "" {
		mode, found, err := r.Store.SessionACLMode(ctx, sessionID)
		if err != nil {
			return denyDecision(ReasonACLDenied), err
		}
		if found {
			switch mode {
			case "members":
				return r.resolveSessionMembers(ctx, p, sessionID, workspaceID)
			case "inherited", "":
				// Fall through to project ACL inheritance.
			default:
				return denyDecision(ReasonACLDenied), fmt.Errorf("tenancy: unknown session acl mode %q", mode)
			}
		}
	}

	return r.resolveProject(ctx, p, workspaceID)
}

func (r *Resolver) resolveSessionMembers(ctx context.Context, p Principal, sessionID, workspaceID string) (Decision, error) {
	role, found, err := r.Store.SessionMemberRole(ctx, sessionID, p.UserID)
	if err != nil {
		return denyDecision(ReasonACLDenied), err
	}
	if found {
		switch role {
		case RoleViewer:
			return Decision{
				Allowed: true,
				Role:    RoleViewer,
				CanRead: true,
				Reason:  ReasonSessionMember,
			}, nil
		case RoleEditor:
			return Decision{
				Allowed:           true,
				Role:              RoleEditor,
				CanRead:           true,
				CanWrite:          true,
				CanManageMetadata: true,
				Reason:            ReasonSessionMember,
			}, nil
		case RoleOwner:
			// session_members only defines viewer|editor; an owner row still
			// grants content collaboration but never ACL administration.
			return Decision{
				Allowed:           true,
				Role:              RoleOwner,
				CanRead:           true,
				CanWrite:          true,
				CanManageMetadata: true,
				Reason:            ReasonSessionMember,
			}, nil
		default:
			return denyDecision(ReasonACLDenied), nil
		}
	}

	// Not in the custom member list: never inherit the project role for
	// content access. Only a project owner retains management (members/ACL).
	if workspaceID == "" {
		return denyDecision(ReasonACLDenied), nil
	}
	projectRole, pfound, err := r.Store.ProjectMembership(ctx, workspaceID, p.UserID)
	if err != nil {
		return denyDecision(ReasonACLDenied), err
	}
	if pfound && projectRole == RoleOwner {
		return Decision{
			Allowed:      true,
			Role:         RoleOwner,
			CanManageACL: true,
			Reason:       ReasonSessionProjectOwnerManageOnly,
		}, nil
	}
	return denyDecision(ReasonACLDenied), nil
}

func (r *Resolver) resolveProject(ctx context.Context, p Principal, workspaceID string) (Decision, error) {
	if workspaceID == "" {
		return denyDecision(ReasonInvalidResource), ErrInvalidResource
	}
	role, found, err := r.Store.ProjectMembership(ctx, workspaceID, p.UserID)
	if err != nil {
		return denyDecision(ReasonACLDenied), err
	}
	if found {
		switch role {
		case RoleViewer:
			return Decision{
				Allowed: true,
				Role:    RoleViewer,
				CanRead: true,
				Reason:  ReasonProjectInherited,
			}, nil
		case RoleEditor:
			return Decision{
				Allowed:           true,
				Role:              RoleEditor,
				CanRead:           true,
				CanWrite:          true,
				CanManageMetadata: true,
				Reason:            ReasonProjectInherited,
			}, nil
		case RoleOwner:
			return Decision{
				Allowed:           true,
				Role:              RoleOwner,
				CanRead:           true,
				CanWrite:          true,
				CanManageMetadata: true,
				CanManageACL:      true,
				Reason:            ReasonProjectInherited,
			}, nil
		default:
			return denyDecision(ReasonACLDenied), nil
		}
	}

	policy, err := parseUnclaimedPolicy(r.Config.UnclaimedPolicy)
	if err != nil {
		return denyDecision(ReasonACLDenied), err
	}
	switch policy.kind {
	case unclaimedAdminOnly:
		return denyDecision(ReasonUnclaimedAdminOnlyDenied), nil
	case unclaimedOpen:
		return Decision{
			Allowed:           true,
			Role:              RoleEditor,
			CanRead:           true,
			CanWrite:          true,
			CanManageMetadata: true,
			Reason:            ReasonUnclaimedOpen,
		}, nil
	case unclaimedOwner:
		if p.UserID == policy.ownerUID {
			return Decision{
				Allowed:           true,
				Role:              RoleOwner,
				CanRead:           true,
				CanWrite:          true,
				CanManageMetadata: true,
				CanManageACL:      true,
				Reason:            ReasonUnclaimedOwnerMatch,
			}, nil
		}
		return denyDecision(ReasonUnclaimedOwnerDenied), nil
	default:
		return denyDecision(ReasonACLDenied), fmt.Errorf("%w: %q", ErrInvalidUnclaimedPolicy, r.Config.UnclaimedPolicy)
	}
}

// CanWriteSession reports whether p may send prompts / mutate session state.
func (r *Resolver) CanWriteSession(ctx context.Context, p Principal, sessionID string) (bool, error) {
	d, err := r.Resolve(ctx, p, ResourceRef{SessionID: sessionID})
	if err != nil {
		return false, err
	}
	return d.CanWrite, nil
}

// CanManageProjectMembers reports whether p may manage project membership /
// ACL (only project owner or system admin).
func (r *Resolver) CanManageProjectMembers(ctx context.Context, p Principal, workspaceID string) (bool, error) {
	if workspaceID == "" {
		return false, nil
	}
	d, err := r.Resolve(ctx, p, ResourceRef{WorkspaceID: workspaceID})
	if err != nil {
		return false, err
	}
	return d.Role == RoleOwner && d.CanManageACL, nil
}

func (r *Resolver) workspaceVisible(ctx context.Context, p Principal, workspaceID string) (bool, error) {
	if workspaceID == "" {
		return false, nil
	}
	d, err := r.Resolve(ctx, p, ResourceRef{WorkspaceID: workspaceID})
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	return d.CanRead, nil
}

// FilterVisibleWorkspaces implements the §22.16(A) list intersection rule.
// When requested is non-empty only requested IDs visible to p are returned;
// otherwise candidateIDs is filtered down to visible ones. The result is
// always non-nil and deduplicated in input order. An invisible requested set
// yields an empty slice with a nil error.
func (r *Resolver) FilterVisibleWorkspaces(ctx context.Context, p Principal, requested []string, candidateIDs []string) ([]string, error) {
	if err := contextErr(ctx); err != nil {
		return nil, err
	}
	source := candidateIDs
	if len(requested) > 0 {
		source = requested
	}
	out := make([]string, 0, len(source))
	seen := make(map[string]bool, len(source))
	for _, id := range source {
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		if p.IsAdmin() {
			out = append(out, id)
			continue
		}
		visible, err := r.workspaceVisible(ctx, p, id)
		if err != nil {
			return nil, err
		}
		if visible {
			out = append(out, id)
		}
	}
	return out, nil
}

// ShouldQueryUpstream tells handlers whether an upstream list query may be
// issued for requestedWorkspaceID. For non-admins:
//   - an invisible requested workspace returns false (handler must return
//     {items: []} without touching kap-server);
//   - an empty requested workspace also returns false, because an unfiltered
//     upstream query would leak other tenants' sessions; the handler must
//     enumerate visible workspaces via FilterVisibleWorkspaces and query each.
//
// System admins may always query.
func (r *Resolver) ShouldQueryUpstream(ctx context.Context, p Principal, requestedWorkspaceID string) (bool, error) {
	if err := contextErr(ctx); err != nil {
		return false, err
	}
	if p.IsAdmin() {
		return true, nil
	}
	if requestedWorkspaceID == "" {
		return false, nil
	}
	return r.workspaceVisible(ctx, p, requestedWorkspaceID)
}

// SessionSummary is the minimal session descriptor needed for list filtering.
type SessionSummary struct {
	SessionID   string
	WorkspaceID string
}

// FilterSessionsForList filters sessions visible to p. When
// requestedWorkspaceID is set and not visible to a non-admin, an empty
// non-nil slice is returned with a nil error (short-circuit). Otherwise each
// session is checked through Resolve (session ACL first, then project ACL /
// unclaimed policy) and kept only when CanRead is true. Unknown sessions
// (ErrNotFound) are dropped rather than failing the whole list.
func (r *Resolver) FilterSessionsForList(ctx context.Context, p Principal, requestedWorkspaceID string, sessions []SessionSummary) ([]SessionSummary, error) {
	if err := contextErr(ctx); err != nil {
		return nil, err
	}
	out := make([]SessionSummary, 0, len(sessions))
	if requestedWorkspaceID != "" && !p.IsAdmin() {
		visible, err := r.workspaceVisible(ctx, p, requestedWorkspaceID)
		if err != nil {
			return nil, err
		}
		if !visible {
			return out, nil
		}
	}
	for _, s := range sessions {
		if requestedWorkspaceID != "" && s.WorkspaceID != "" && s.WorkspaceID != requestedWorkspaceID {
			continue
		}
		ref := ResourceRef{WorkspaceID: s.WorkspaceID, SessionID: s.SessionID}
		d, err := r.Resolve(ctx, p, ref)
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				continue
			}
			return nil, err
		}
		if d.CanRead {
			out = append(out, s)
		}
	}
	return out, nil
}

// ValidateRoleChange guards project member mutations against orphaning a
// project: the last project owner cannot be demoted or removed (newRole
// RoleNone means removal). Callers must already have verified the actor's
// CanManageACL right (via Resolve / CanManageProjectMembers); the actor
// arguments are accepted for audit context and API symmetry.
func ValidateRoleChange(actorSystemRole SystemRole, actorRole Role, currentOwnerCount int, targetCurrentRole Role, newRole Role) error {
	_, _ = actorSystemRole, actorRole
	if newRole != RoleNone && !newRole.Valid() {
		return fmt.Errorf("%w: %q", ErrInvalidRole, newRole)
	}
	if targetCurrentRole == RoleOwner && newRole != RoleOwner && currentOwnerCount <= 1 {
		return ErrLastOwner
	}
	return nil
}
