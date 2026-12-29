package projects

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/uptrace/bun"
)

// ListMembers returns the project members and roles. Any member with at least
// viewer role (or system admin) may read the list.
func (s *Service) ListMembers(ctx context.Context, p tenancy.Principal, workspaceID string) (*MemberList, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, err := s.requireRead(ctx, p, workspaceID); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT pm.workspace_id, pm.user_id, pm.role, pm.created_at_ms,
		        COALESCE((SELECT username FROM users WHERE users.user_id = pm.user_id), '')
		 FROM project_members pm
		 WHERE pm.workspace_id = ?
		 ORDER BY pm.created_at_ms ASC, pm.user_id ASC`, workspaceID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	members := make([]Member, 0)
	for rows.Next() {
		var m Member
		if err := rows.Scan(&m.WorkspaceID, &m.UserID, &m.Role, &m.AddedAtMs, &m.Username); err != nil {
			return nil, err
		}
		members = append(members, m)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return &MemberList{WorkspaceID: workspaceID, Members: members}, nil
}

// PutMember adds or updates a project member role. Only a project owner or
// system admin may call it. The last owner cannot be demoted (tenancy.ErrLastOwner).
// Repeating the same role is idempotent and does not insert a duplicate row or
// emit callbacks.
func (s *Service) PutMember(ctx context.Context, actor tenancy.Principal, workspaceID, targetUserID string, role tenancy.Role) (*Member, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	targetUserID = strings.TrimSpace(targetUserID)
	if targetUserID == "" {
		return nil, invalidInputf("user_id is required")
	}
	if !role.Valid() {
		return nil, fmt.Errorf("%w: %q", tenancy.ErrInvalidRole, role)
	}
	if _, err := s.requireManageACL(ctx, actor, workspaceID); err != nil {
		return nil, err
	}
	nowMs := s.nowMs()
	var result Member
	var changed bool
	var downgraded bool
	err := s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		var currentRole string
		var createdAt int64
		err := tx.QueryRowContext(ctx,
			`SELECT role, created_at_ms FROM project_members WHERE workspace_id = ? AND user_id = ?`,
			workspaceID, targetUserID).Scan(&currentRole, &createdAt)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			_, ierr := tx.ExecContext(ctx,
				`INSERT INTO project_members (workspace_id, user_id, role, created_at_ms, updated_at_ms)
				 VALUES (?, ?, ?, ?, ?)`,
				workspaceID, targetUserID, string(role), nowMs, nowMs)
			if ierr != nil {
				return ierr
			}
			result = Member{WorkspaceID: workspaceID, UserID: targetUserID, Role: string(role), AddedAtMs: nowMs}
			changed = true
			return nil
		case err != nil:
			return err
		}
		if tenancy.Role(currentRole) == role {
			result = Member{WorkspaceID: workspaceID, UserID: targetUserID, Role: currentRole, AddedAtMs: createdAt}
			return nil
		}
		if tenancy.Role(currentRole) == tenancy.RoleOwner && role != tenancy.RoleOwner {
			owners, cerr := countOwnersTx(ctx, tx, workspaceID)
			if cerr != nil {
				return cerr
			}
			if verr := tenancy.ValidateRoleChange(actor.SystemRole, tenancy.RoleOwner, owners, tenancy.Role(currentRole), role); verr != nil {
				return verr
			}
		}
		if _, uerr := tx.ExecContext(ctx,
			`UPDATE project_members SET role = ?, updated_at_ms = ? WHERE workspace_id = ? AND user_id = ?`,
			string(role), nowMs, workspaceID, targetUserID); uerr != nil {
			return uerr
		}
		result = Member{WorkspaceID: workspaceID, UserID: targetUserID, Role: string(role), AddedAtMs: createdAt}
		changed = true
		downgraded = tenancy.Role(currentRole).Level() > role.Level()
		return nil
	})
	if err != nil {
		return nil, err
	}
	if username, uerr := s.lookupUsername(ctx, targetUserID); uerr == nil {
		result.Username = username
	}
	if changed {
		if downgraded {
			if s.onRevoked != nil {
				s.onRevoked(targetUserID, workspaceID)
			}
		} else if s.onAdded != nil {
			s.onAdded(targetUserID, workspaceID, role)
		}
	}
	return &result, nil
}

// RemoveMember removes targetUserID from workspaceID. Only a project owner or
// system admin may call it; removing the last owner fails with
// tenancy.ErrLastOwner. Removing a non-existent member is idempotent success.
// On actual removal OnAccessRevoked is invoked so the WS layer can force
// unsubscribe that user's project/session streams (§8.1).
func (s *Service) RemoveMember(ctx context.Context, actor tenancy.Principal, workspaceID, targetUserID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	targetUserID = strings.TrimSpace(targetUserID)
	if targetUserID == "" {
		return invalidInputf("user_id is required")
	}
	if _, err := s.requireManageACL(ctx, actor, workspaceID); err != nil {
		return err
	}
	removed := false
	err := s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		var currentRole string
		err := tx.QueryRowContext(ctx,
			`SELECT role FROM project_members WHERE workspace_id = ? AND user_id = ?`,
			workspaceID, targetUserID).Scan(&currentRole)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if tenancy.Role(currentRole) == tenancy.RoleOwner {
			owners, cerr := countOwnersTx(ctx, tx, workspaceID)
			if cerr != nil {
				return cerr
			}
			if verr := tenancy.ValidateRoleChange(actor.SystemRole, tenancy.RoleOwner, owners, tenancy.Role(currentRole), tenancy.RoleNone); verr != nil {
				return verr
			}
		}
		if _, derr := tx.ExecContext(ctx,
			`DELETE FROM project_members WHERE workspace_id = ? AND user_id = ?`,
			workspaceID, targetUserID); derr != nil {
			return derr
		}
		removed = true
		return nil
	})
	if err != nil {
		return err
	}
	if removed && s.onRevoked != nil {
		s.onRevoked(targetUserID, workspaceID)
	}
	return nil
}

// upsertMemberUpgradeTx inserts a member or upgrades their role, never
// downgrading an existing higher role (used by approval/claim/create flows).
func upsertMemberUpgradeTx(ctx context.Context, tx bun.Tx, workspaceID, userID string, role tenancy.Role, nowMs int64) (Member, bool, error) {
	if workspaceID == "" || userID == "" {
		return Member{}, false, invalidInputf("workspace_id and user_id are required")
	}
	if !role.Valid() {
		return Member{}, false, fmt.Errorf("%w: %q", tenancy.ErrInvalidRole, role)
	}
	var currentRole string
	var createdAt int64
	err := tx.QueryRowContext(ctx,
		`SELECT role, created_at_ms FROM project_members WHERE workspace_id = ? AND user_id = ?`,
		workspaceID, userID).Scan(&currentRole, &createdAt)
	if err == nil {
		member := Member{WorkspaceID: workspaceID, UserID: userID, Role: currentRole, AddedAtMs: createdAt}
		if tenancy.Role(currentRole).Level() >= role.Level() {
			return member, false, nil
		}
		if _, uerr := tx.ExecContext(ctx,
			`UPDATE project_members SET role = ?, updated_at_ms = ? WHERE workspace_id = ? AND user_id = ?`,
			string(role), nowMs, workspaceID, userID); uerr != nil {
			return Member{}, false, uerr
		}
		member.Role = string(role)
		return member, true, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Member{}, false, err
	}
	if _, ierr := tx.ExecContext(ctx,
		`INSERT INTO project_members (workspace_id, user_id, role, created_at_ms, updated_at_ms)
		 VALUES (?, ?, ?, ?, ?)`,
		workspaceID, userID, string(role), nowMs, nowMs); ierr != nil {
		return Member{}, false, ierr
	}
	return Member{WorkspaceID: workspaceID, UserID: userID, Role: string(role), AddedAtMs: nowMs}, true, nil
}

func countOwnersTx(ctx context.Context, tx bun.Tx, workspaceID string) (int, error) {
	var owners int
	err := tx.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM project_members WHERE workspace_id = ? AND role = ?`,
		workspaceID, string(tenancy.RoleOwner)).Scan(&owners)
	return owners, err
}

func (s *Service) lookupUsername(ctx context.Context, userID string) (string, error) {
	var username sql.NullString
	err := s.db.QueryRowContext(ctx, `SELECT username FROM users WHERE user_id = ?`, userID).Scan(&username)
	if err != nil {
		return "", err
	}
	return username.String, nil
}
