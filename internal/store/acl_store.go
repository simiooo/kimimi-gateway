package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/uptrace/bun"
)

// SQLACLStore is the real SQL implementation of tenancy.ACLStore backed by
// the project_members / session_acl / session_members tables.
type SQLACLStore struct {
	db *bun.DB
}

var _ tenancy.ACLStore = (*SQLACLStore)(nil)

// NewSQLACLStore constructs a SQLACLStore over the shared Bun handle.
func NewSQLACLStore(db *bun.DB) *SQLACLStore {
	return &SQLACLStore{db: db}
}

// ResolveSessionWorkspace returns the workspace recorded for sessionID in
// session_acl.
func (s *SQLACLStore) ResolveSessionWorkspace(ctx context.Context, sessionID string) (string, error) {
	var ws string
	err := s.db.QueryRowContext(ctx, `SELECT workspace_id FROM session_acl WHERE session_id = ?`, sessionID).Scan(&ws)
	if errors.Is(err, sql.ErrNoRows) {
		return "", fmt.Errorf("%w: session %s", tenancy.ErrNotFound, sessionID)
	}
	if err != nil {
		return "", err
	}
	if ws == "" {
		return "", fmt.Errorf("%w: session %s has no workspace", tenancy.ErrNotFound, sessionID)
	}
	return ws, nil
}

// ProjectMembership reports userID's role in workspaceID. found=false means the
// workspace has no project_members row at all (unclaimed); found=true with
// RoleNone means the project is claimed but userID is not a member.
func (s *SQLACLStore) ProjectMembership(ctx context.Context, workspaceID, userID string) (tenancy.Role, bool, error) {
	var role string
	err := s.db.QueryRowContext(ctx,
		`SELECT role FROM project_members WHERE workspace_id = ? AND user_id = ?`,
		workspaceID, userID).Scan(&role)
	if err == nil {
		return tenancy.Role(role), true, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return tenancy.RoleNone, false, err
	}
	var dummy int
	err = s.db.QueryRowContext(ctx,
		`SELECT 1 FROM project_members WHERE workspace_id = ? LIMIT 1`,
		workspaceID).Scan(&dummy)
	if errors.Is(err, sql.ErrNoRows) {
		return tenancy.RoleNone, false, nil
	}
	if err != nil {
		return tenancy.RoleNone, false, err
	}
	return tenancy.RoleNone, true, nil
}

// SessionACLMode returns the session ACL mode when a session_acl row exists.
func (s *SQLACLStore) SessionACLMode(ctx context.Context, sessionID string) (string, bool, error) {
	var mode string
	err := s.db.QueryRowContext(ctx, `SELECT mode FROM session_acl WHERE session_id = ?`, sessionID).Scan(&mode)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return mode, true, nil
}

// SessionMemberRole returns the custom session member role for userID.
func (s *SQLACLStore) SessionMemberRole(ctx context.Context, sessionID, userID string) (tenancy.Role, bool, error) {
	var role string
	err := s.db.QueryRowContext(ctx,
		`SELECT role FROM session_members WHERE session_id = ? AND user_id = ?`,
		sessionID, userID).Scan(&role)
	if errors.Is(err, sql.ErrNoRows) {
		return tenancy.RoleNone, false, nil
	}
	if err != nil {
		return tenancy.RoleNone, false, err
	}
	return tenancy.Role(role), true, nil
}

// ProjectOwnerCount returns the number of project owners in workspaceID.
func (s *SQLACLStore) ProjectOwnerCount(ctx context.Context, workspaceID string) (int, error) {
	var count int
	err := s.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM project_members WHERE workspace_id = ? AND role = ?`,
		workspaceID, string(tenancy.RoleOwner)).Scan(&count)
	return count, err
}

// SetProjectMember grants or updates userID's project role. Demoting the last
// owner is rejected with tenancy.ErrLastOwner.
func (s *SQLACLStore) SetProjectMember(ctx context.Context, workspaceID, userID string, role tenancy.Role, nowMs int64) error {
	if workspaceID == "" || userID == "" {
		return errors.New("store: workspace_id and user_id are required")
	}
	if !role.Valid() {
		return fmt.Errorf("%w: %q", tenancy.ErrInvalidRole, role)
	}
	return s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		var current string
		err := tx.QueryRowContext(ctx,
			`SELECT role FROM project_members WHERE workspace_id = ? AND user_id = ?`,
			workspaceID, userID).Scan(&current)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if err == nil && tenancy.Role(current) == tenancy.RoleOwner && role != tenancy.RoleOwner {
			var owners int
			if err := tx.QueryRowContext(ctx,
				`SELECT COUNT(*) FROM project_members WHERE workspace_id = ? AND role = ?`,
				workspaceID, string(tenancy.RoleOwner)).Scan(&owners); err != nil {
				return err
			}
			if err := tenancy.ValidateRoleChange(tenancy.SystemRoleMember, tenancy.RoleOwner, owners, tenancy.Role(current), role); err != nil {
				return err
			}
		}
		_, err = tx.ExecContext(ctx,
			`INSERT INTO project_members (workspace_id, user_id, role, created_at_ms, updated_at_ms)
			 VALUES (?, ?, ?, ?, ?)
			 ON CONFLICT (workspace_id, user_id) DO UPDATE SET role = excluded.role, updated_at_ms = excluded.updated_at_ms`,
			workspaceID, userID, string(role), nowMs, nowMs)
		return err
	})
}

// RemoveProjectMember removes userID from workspaceID, refusing to remove the
// last owner (tenancy.ErrLastOwner).
func (s *SQLACLStore) RemoveProjectMember(ctx context.Context, workspaceID, userID string) error {
	return s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		var current string
		err := tx.QueryRowContext(ctx,
			`SELECT role FROM project_members WHERE workspace_id = ? AND user_id = ?`,
			workspaceID, userID).Scan(&current)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if tenancy.Role(current) == tenancy.RoleOwner {
			var owners int
			if err := tx.QueryRowContext(ctx,
				`SELECT COUNT(*) FROM project_members WHERE workspace_id = ? AND role = ?`,
				workspaceID, string(tenancy.RoleOwner)).Scan(&owners); err != nil {
				return err
			}
			if err := tenancy.ValidateRoleChange(tenancy.SystemRoleMember, tenancy.RoleOwner, owners, tenancy.Role(current), tenancy.RoleNone); err != nil {
				return err
			}
		}
		_, err = tx.ExecContext(ctx,
			`DELETE FROM project_members WHERE workspace_id = ? AND user_id = ?`,
			workspaceID, userID)
		return err
	})
}

// UpsertSessionACL creates or updates the session's workspace and ACL mode.
func (s *SQLACLStore) UpsertSessionACL(ctx context.Context, sessionID, workspaceID, mode string, nowMs int64) error {
	if sessionID == "" || workspaceID == "" {
		return errors.New("store: session_id and workspace_id are required")
	}
	switch mode {
	case "inherited", "members":
	case "":
		return errors.New("store: session acl mode is required")
	default:
		return fmt.Errorf("store: unknown session acl mode %q", mode)
	}
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO session_acl (session_id, workspace_id, mode, created_at_ms, updated_at_ms)
		 VALUES (?, ?, ?, ?, ?)
		 ON CONFLICT (session_id) DO UPDATE SET
		     workspace_id = excluded.workspace_id,
		     mode = excluded.mode,
		     updated_at_ms = excluded.updated_at_ms`,
		sessionID, workspaceID, mode, nowMs, nowMs)
	return err
}

// DeleteSessionACL removes the session_acl row (and its custom members).
func (s *SQLACLStore) DeleteSessionACL(ctx context.Context, sessionID string) error {
	return s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		if _, err := tx.ExecContext(ctx, `DELETE FROM session_members WHERE session_id = ?`, sessionID); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `DELETE FROM session_acl WHERE session_id = ?`, sessionID)
		return err
	})
}

// SetSessionMember sets userID's role in a custom-ACL session.
func (s *SQLACLStore) SetSessionMember(ctx context.Context, sessionID, userID string, role tenancy.Role) error {
	if sessionID == "" || userID == "" {
		return errors.New("store: session_id and user_id are required")
	}
	if !role.Valid() {
		return fmt.Errorf("%w: %q", tenancy.ErrInvalidRole, role)
	}
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO session_members (session_id, user_id, role)
		 VALUES (?, ?, ?)
		 ON CONFLICT (session_id, user_id) DO UPDATE SET role = excluded.role`,
		sessionID, userID, string(role))
	return err
}

// RemoveSessionMember removes userID from a custom-ACL session.
func (s *SQLACLStore) RemoveSessionMember(ctx context.Context, sessionID, userID string) error {
	_, err := s.db.ExecContext(ctx,
		`DELETE FROM session_members WHERE session_id = ? AND user_id = ?`,
		sessionID, userID)
	return err
}

// ClearSessionMembers removes all custom members of a session.
func (s *SQLACLStore) ClearSessionMembers(ctx context.Context, sessionID string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM session_members WHERE session_id = ?`, sessionID)
	return err
}
