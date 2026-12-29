package sessions

import (
	"context"
	"fmt"
	"strings"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

func canManageSessionACL(d tenancy.Decision) bool {
	if d.IsAdminBypass || d.CanManageACL {
		return true
	}
	// Session members with role=owner are treated as session owners.
	return d.Allowed && d.Role == tenancy.RoleOwner
}

// GetSessionAcl implements GET /api/v1/sessions/{sid}/acl.
func (s *Service) GetSessionAcl(ctx context.Context, p tenancy.Principal, sessionID string) (*SessionAcl, error) {
	if sessionID == "" {
		return nil, invalidInputf("session_id is required")
	}
	if _, err := s.authorizeSession(ctx, p, sessionID, func(d tenancy.Decision) bool { return d.CanRead || canManageSessionACL(d) }); err != nil {
		return nil, err
	}
	row, err := s.getSessionACLRow(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	if !row.Found {
		sess, ferr := s.fetchSession(ctx, sessionID)
		if ferr != nil {
			return nil, ferr
		}
		ws := stringField(sess, "workspace_id")
		if ws == "" {
			return nil, fmt.Errorf("%w: %s", ErrSessionNotFound, sessionID)
		}
		nowMs := s.nowMs()
		if uerr := s.upsertInheritedACL(ctx, sessionID, ws, nowMs); uerr != nil {
			return nil, uerr
		}
		row, err = s.getSessionACLRow(ctx, sessionID)
		if err != nil {
			return nil, err
		}
		if !row.Found {
			row = aclRow{Mode: "inherited", WorkspaceID: ws, UpdatedAtMs: nowMs, Found: true}
		}
	}
	vis := row.Mode
	if vis != "members" {
		vis = "inherited"
	}
	members := []SessionAclMember{}
	if vis == "members" {
		members, err = s.loadSessionMembers(ctx, sessionID)
		if err != nil {
			return nil, err
		}
		if members == nil {
			members = []SessionAclMember{}
		}
	}
	return &SessionAcl{
		SessionID:   sessionID,
		Visibility:  vis,
		Members:     members,
		UpdatedAtMs: row.UpdatedAtMs,
	}, nil
}

// PutSessionAcl implements PUT /api/v1/sessions/{sid}/acl.
func (s *Service) PutSessionAcl(ctx context.Context, p tenancy.Principal, sessionID string, req SessionAclUpdateRequest) (*SessionAcl, error) {
	if sessionID == "" {
		return nil, invalidInputf("session_id is required")
	}
	vis := strings.TrimSpace(req.Visibility)
	if vis != "inherited" && vis != "members" {
		return nil, invalidInputf("visibility must be inherited or members")
	}
	seen := map[string]int{}
	members := make([]SessionAclMember, 0, len(req.Members))
	for _, m := range req.Members {
		uid := strings.TrimSpace(m.UserID)
		if uid == "" {
			return nil, invalidInputf("member user_id is required")
		}
		role := strings.TrimSpace(m.Role)
		if role != "viewer" && role != "editor" {
			return nil, invalidInputf("member role must be viewer or editor")
		}
		clean := SessionAclMember{UserID: uid, Username: m.Username, DisplayName: m.DisplayName, Role: role}
		if idx, ok := seen[uid]; ok {
			members[idx] = clean
			continue
		}
		seen[uid] = len(members)
		members = append(members, clean)
	}
	if vis == "inherited" {
		members = []SessionAclMember{}
	}
	if _, err := s.authorizeSession(ctx, p, sessionID, canManageSessionACL); err != nil {
		return nil, err
	}
	row, err := s.getSessionACLRow(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	ws := row.WorkspaceID
	if ws == "" {
		sess, ferr := s.fetchSession(ctx, sessionID)
		if ferr != nil {
			return nil, ferr
		}
		ws = stringField(sess, "workspace_id")
		if ws == "" {
			return nil, fmt.Errorf("%w: %s", ErrSessionNotFound, sessionID)
		}
	}
	nowMs := s.nowMs()
	if err := s.putSessionACL(ctx, sessionID, ws, vis, members, nowMs); err != nil {
		return nil, err
	}
	if s.hooks.OnAccessChanged != nil {
		s.hooks.OnAccessChanged(sessionID)
	}
	outMembers := []SessionAclMember{}
	if vis == "members" {
		// Reload from DB so preserved owner rows are reflected accurately in the response.
		loaded, lerr := s.loadSessionMembers(ctx, sessionID)
		if lerr == nil && loaded != nil {
			outMembers = loaded
		} else {
			outMembers = members
		}
	}
	return &SessionAcl{
		SessionID:   sessionID,
		Visibility:  vis,
		Members:     outMembers,
		UpdatedAtMs: nowMs,
	}, nil
}
