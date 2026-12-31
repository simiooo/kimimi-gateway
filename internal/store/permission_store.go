package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/uptrace/bun"
)

var (
	ErrGroupNotFound      = errors.New("store: user group not found")
	ErrGroupNameTaken     = errors.New("store: user group name already exists")
	ErrGroupRoleInvalid   = errors.New("store: group role must be viewer or editor")
	ErrGroupUserInvalid   = errors.New("store: group member user does not exist")
	ErrUserPolicyInvalid  = errors.New("store: invalid user policy")
	ErrPolicyUserNotFound = errors.New("store: policy target user not found")
)

type UserGroupInfo struct {
	GroupID       string   `json:"group_id"`
	Name          string   `json:"name"`
	Description   string   `json:"description"`
	MemberUserIDs []string `json:"member_user_ids"`
	CreatedAtMs   int64    `json:"created_at_ms"`
	UpdatedAtMs   int64    `json:"updated_at_ms"`
}

type UserProjectRoleRow struct {
	WorkspaceID string `json:"workspace_id"`
	UserID      string `json:"user_id"`
	Role        string `json:"role"`
}

type GroupProjectRoleRow struct {
	WorkspaceID string `json:"workspace_id"`
	GroupID     string `json:"group_id"`
	Role        string `json:"role"`
}

type PermissionOverview struct {
	UnclaimedPolicy   string                        `json:"unclaimed_policy"`
	Groups            []UserGroupInfo               `json:"groups"`
	UserPolicies      map[string]tenancy.UserPolicy `json:"user_policies"`
	UserProjectRoles  []UserProjectRoleRow          `json:"user_project_roles"`
	GroupProjectRoles []GroupProjectRoleRow         `json:"group_project_roles"`
	WorkspaceIDs      []string                      `json:"workspace_ids"`
	WorkspaceNames    map[string]string             `json:"workspace_names"`
}

func (s *SQLACLStore) UserExists(ctx context.Context, userID string) (bool, error) {
	var one int
	err := s.db.QueryRowContext(ctx, `SELECT 1 FROM users WHERE user_id = ?`, userID).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func roleLevelSQLExpr(col string) string {
	return "CASE " + col + " WHEN 'owner' THEN 3 WHEN 'editor' THEN 2 WHEN 'viewer' THEN 1 ELSE 0 END"
}

// ProjectGroupAccess implements tenancy.GroupACLStore.
func (s *SQLACLStore) ProjectGroupAccess(ctx context.Context, workspaceID, userID string) (tenancy.Role, bool, error) {
	var level int
	q := `SELECT COALESCE(MAX(` + roleLevelSQLExpr("g.role") + `), 0)
		FROM project_group_acl g
		INNER JOIN user_group_members m ON m.group_id = g.group_id
		WHERE g.workspace_id = ? AND m.user_id = ?`
	if err := s.db.QueryRowContext(ctx, q, workspaceID, userID).Scan(&level); err != nil {
		return tenancy.RoleNone, false, err
	}
	var dummy int
	err := s.db.QueryRowContext(ctx, `SELECT 1 FROM project_group_acl WHERE workspace_id = ? LIMIT 1`, workspaceID).Scan(&dummy)
	hasGroupACL := false
	if err == nil {
		hasGroupACL = true
	} else if !errors.Is(err, sql.ErrNoRows) {
		return tenancy.RoleNone, false, err
	}
	return levelToGroupRole(level), hasGroupACL, nil
}

// SessionGroupAccess implements tenancy.GroupACLStore.
func (s *SQLACLStore) SessionGroupAccess(ctx context.Context, sessionID, userID string) (tenancy.Role, error) {
	var level int
	q := `SELECT COALESCE(MAX(` + roleLevelSQLExpr("g.role") + `), 0)
		FROM session_group_acl g
		INNER JOIN user_group_members m ON m.group_id = g.group_id
		WHERE g.session_id = ? AND m.user_id = ?`
	if err := s.db.QueryRowContext(ctx, q, sessionID, userID).Scan(&level); err != nil {
		return tenancy.RoleNone, err
	}
	return levelToGroupRole(level), nil
}

func levelToGroupRole(level int) tenancy.Role {
	switch level {
	case 1:
		return tenancy.RoleViewer
	case 2:
		return tenancy.RoleEditor
	case 3:
		return tenancy.RoleOwner
	default:
		return tenancy.RoleNone
	}
}

// UserPolicyForUser implements tenancy.UserPolicyStore.
func (s *SQLACLStore) UserPolicyForUser(ctx context.Context, userID string) (tenancy.UserPolicy, error) {
	var mode, unclaimed string
	err := s.db.QueryRowContext(ctx,
		`SELECT access_mode, unclaimed_policy FROM user_access_policies WHERE user_id = ?`,
		userID).Scan(&mode, &unclaimed)
	if errors.Is(err, sql.ErrNoRows) {
		return tenancy.UserPolicy{AccessMode: tenancy.UserAccessInherit}, nil
	}
	if err != nil {
		return tenancy.UserPolicy{}, err
	}
	if mode == "" {
		mode = tenancy.UserAccessInherit
	}
	return tenancy.UserPolicy{AccessMode: mode, UnclaimedPolicy: unclaimed}, nil
}

func validateGroupRole(role tenancy.Role) error {
	if role == tenancy.RoleNone || role == tenancy.RoleViewer || role == tenancy.RoleEditor {
		return nil
	}
	return ErrGroupRoleInvalid
}

func (s *SQLACLStore) ListUserGroups(ctx context.Context) ([]UserGroupInfo, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT group_id, name, description, created_at_ms, updated_at_ms FROM user_groups ORDER BY created_at_ms ASC, group_id ASC`)
	if err != nil {
		return nil, err
	}
	out := make([]UserGroupInfo, 0)
	for rows.Next() {
		var g UserGroupInfo
		if err := rows.Scan(&g.GroupID, &g.Name, &g.Description, &g.CreatedAtMs, &g.UpdatedAtMs); err != nil {
			rows.Close()
			return nil, err
		}
		g.MemberUserIDs = []string{}
		out = append(out, g)
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	memRows, err := s.db.QueryContext(ctx, `SELECT group_id, user_id FROM user_group_members ORDER BY user_id ASC`)
	if err != nil {
		return nil, err
	}
	defer memRows.Close()
	byID := make(map[string]int, len(out))
	for i := range out {
		byID[out[i].GroupID] = i
	}
	for memRows.Next() {
		var gid, uid string
		if err := memRows.Scan(&gid, &uid); err != nil {
			return nil, err
		}
		if idx, ok := byID[gid]; ok {
			out[idx].MemberUserIDs = append(out[idx].MemberUserIDs, uid)
		}
	}
	return out, memRows.Err()
}

func (s *SQLACLStore) GetUserGroup(ctx context.Context, groupID string) (UserGroupInfo, error) {
	groups, err := s.ListUserGroups(ctx)
	if err != nil {
		return UserGroupInfo{}, err
	}
	for _, g := range groups {
		if g.GroupID == groupID {
			return g, nil
		}
	}
	return UserGroupInfo{}, ErrGroupNotFound
}

func (s *SQLACLStore) groupNameTaken(ctx context.Context, q bun.IDB, name, excludeGroupID string) (bool, error) {
	var one int
	var err error
	if excludeGroupID != "" {
		err = q.QueryRowContext(ctx, `SELECT 1 FROM user_groups WHERE name = ? AND group_id <> ?`, name, excludeGroupID).Scan(&one)
	} else {
		err = q.QueryRowContext(ctx, `SELECT 1 FROM user_groups WHERE name = ?`, name).Scan(&one)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

func (s *SQLACLStore) CreateUserGroup(ctx context.Context, groupID, name, description string, nowMs int64) (UserGroupInfo, error) {
	name = strings.TrimSpace(name)
	if groupID == "" || name == "" {
		return UserGroupInfo{}, errors.New("store: group id and name are required")
	}
	var out UserGroupInfo
	err := s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		taken, err := s.groupNameTaken(ctx, tx, name, "")
		if err != nil {
			return err
		}
		if taken {
			return ErrGroupNameTaken
		}
		_, err = tx.ExecContext(ctx,
			`INSERT INTO user_groups (group_id, name, description, created_at_ms, updated_at_ms) VALUES (?, ?, ?, ?, ?)`,
			groupID, name, description, nowMs, nowMs)
		if err != nil {
			return err
		}
		out = UserGroupInfo{
			GroupID: groupID, Name: name, Description: description,
			MemberUserIDs: []string{}, CreatedAtMs: nowMs, UpdatedAtMs: nowMs,
		}
		return nil
	})
	return out, err
}

func (s *SQLACLStore) UpdateUserGroup(ctx context.Context, groupID, name, description string, nowMs int64) (UserGroupInfo, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return UserGroupInfo{}, errors.New("store: group name is required")
	}
	err := s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		var exists int
		err := tx.QueryRowContext(ctx, `SELECT 1 FROM user_groups WHERE group_id = ?`, groupID).Scan(&exists)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrGroupNotFound
		}
		if err != nil {
			return err
		}
		taken, err := s.groupNameTaken(ctx, tx, name, groupID)
		if err != nil {
			return err
		}
		if taken {
			return ErrGroupNameTaken
		}
		_, err = tx.ExecContext(ctx,
			`UPDATE user_groups SET name = ?, description = ?, updated_at_ms = ? WHERE group_id = ?`,
			name, description, nowMs, groupID)
		return err
	})
	if err != nil {
		return UserGroupInfo{}, err
	}
	return s.GetUserGroup(ctx, groupID)
}

// DeleteUserGroup atomically removes the group, its members and all group ACL
// grants across projects and sessions.
func (s *SQLACLStore) DeleteUserGroup(ctx context.Context, groupID string) error {
	return s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		res, err := tx.ExecContext(ctx, `DELETE FROM user_groups WHERE group_id = ?`, groupID)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return ErrGroupNotFound
		}
		for _, stmt := range []string{
			`DELETE FROM user_group_members WHERE group_id = ?`,
			`DELETE FROM project_group_acl WHERE group_id = ?`,
			`DELETE FROM session_group_acl WHERE group_id = ?`,
		} {
			if _, err := tx.ExecContext(ctx, stmt, groupID); err != nil {
				return err
			}
		}
		return nil
	})
}

// ReplaceGroupMembers atomically replaces group membership; every target user
// must exist in users (all-or-nothing, never partially applied).
func (s *SQLACLStore) ReplaceGroupMembers(ctx context.Context, groupID string, userIDs []string, nowMs int64) (UserGroupInfo, error) {
	dedup := make([]string, 0, len(userIDs))
	seen := make(map[string]bool, len(userIDs))
	for _, uid := range userIDs {
		uid = strings.TrimSpace(uid)
		if uid == "" || seen[uid] {
			continue
		}
		seen[uid] = true
		dedup = append(dedup, uid)
	}
	err := s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		var exists int
		err := tx.QueryRowContext(ctx, `SELECT 1 FROM user_groups WHERE group_id = ?`, groupID).Scan(&exists)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrGroupNotFound
		}
		if err != nil {
			return err
		}
		known := make(map[string]bool)
		urows, err := tx.QueryContext(ctx, `SELECT user_id FROM users`)
		if err != nil {
			return err
		}
		for urows.Next() {
			var uid string
			if err := urows.Scan(&uid); err != nil {
				urows.Close()
				return err
			}
			known[uid] = true
		}
		urows.Close()
		for _, uid := range dedup {
			if !known[uid] {
				return fmt.Errorf("%w: %s", ErrGroupUserInvalid, uid)
			}
		}

		current := map[string]bool{}
		crows, err := tx.QueryContext(ctx, `SELECT user_id FROM user_group_members WHERE group_id = ?`, groupID)
		if err != nil {
			return err
		}
		for crows.Next() {
			var uid string
			if err := crows.Scan(&uid); err != nil {
				crows.Close()
				return err
			}
			current[uid] = true
		}
		crows.Close()

		for uid := range current {
			if !seen[uid] {
				if _, err := tx.ExecContext(ctx, `DELETE FROM user_group_members WHERE group_id = ? AND user_id = ?`, groupID, uid); err != nil {
					return err
				}
			}
		}
		for _, uid := range dedup {
			if !current[uid] {
				if _, err := tx.ExecContext(ctx,
					`INSERT INTO user_group_members (group_id, user_id, created_at_ms) VALUES (?, ?, ?)
					 ON CONFLICT (group_id, user_id) DO NOTHING`,
					groupID, uid, nowMs); err != nil {
					return err
				}
			}
		}
		_, err = tx.ExecContext(ctx, `UPDATE user_groups SET updated_at_ms = ? WHERE group_id = ?`, nowMs, groupID)
		return err
	})
	if err != nil {
		return UserGroupInfo{}, err
	}
	return s.GetUserGroup(ctx, groupID)
}

func (s *SQLACLStore) SetGroupProjectRole(ctx context.Context, groupID, workspaceID string, role tenancy.Role, nowMs int64) error {
	if workspaceID == "" || groupID == "" {
		return ErrGroupRoleInvalid
	}
	if err := validateGroupRole(role); err != nil {
		return err
	}
	return s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		var exists int
		err := tx.QueryRowContext(ctx, `SELECT 1 FROM user_groups WHERE group_id = ?`, groupID).Scan(&exists)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrGroupNotFound
		}
		if err != nil {
			return err
		}
		if role == tenancy.RoleNone {
			_, err = tx.ExecContext(ctx, `DELETE FROM project_group_acl WHERE workspace_id = ? AND group_id = ?`, workspaceID, groupID)
			return err
		}
		_, err = tx.ExecContext(ctx,
			`INSERT INTO project_group_acl (workspace_id, group_id, role, created_at_ms, updated_at_ms)
			 VALUES (?, ?, ?, ?, ?)
			 ON CONFLICT (workspace_id, group_id) DO UPDATE SET role = excluded.role, updated_at_ms = excluded.updated_at_ms`,
			workspaceID, groupID, string(role), nowMs, nowMs)
		return err
	})
}

func (s *SQLACLStore) SetGroupSessionRole(ctx context.Context, groupID, sessionID string, role tenancy.Role, nowMs int64) error {
	if sessionID == "" || groupID == "" {
		return ErrGroupRoleInvalid
	}
	if err := validateGroupRole(role); err != nil {
		return err
	}
	return s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		var exists int
		err := tx.QueryRowContext(ctx, `SELECT 1 FROM user_groups WHERE group_id = ?`, groupID).Scan(&exists)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrGroupNotFound
		}
		if err != nil {
			return err
		}
		if role == tenancy.RoleNone {
			_, err = tx.ExecContext(ctx, `DELETE FROM session_group_acl WHERE session_id = ? AND group_id = ?`, sessionID, groupID)
			return err
		}
		_, err = tx.ExecContext(ctx,
			`INSERT INTO session_group_acl (session_id, group_id, role, created_at_ms, updated_at_ms)
			 VALUES (?, ?, ?, ?, ?)
			 ON CONFLICT (session_id, group_id) DO UPDATE SET role = excluded.role, updated_at_ms = excluded.updated_at_ms`,
			sessionID, groupID, string(role), nowMs, nowMs)
		return err
	})
}

func validateUserPolicyValues(p tenancy.UserPolicy) error {
	switch p.AccessMode {
	case "", tenancy.UserAccessInherit, tenancy.UserAccessReadOnly, tenancy.UserAccessDenied:
	default:
		return ErrUserPolicyInvalid
	}
	switch p.UnclaimedPolicy {
	case "", "admin_only", "viewer", "open", "editor":
	default:
		return ErrUserPolicyInvalid
	}
	return nil
}

func (s *SQLACLStore) SetUserPolicy(ctx context.Context, userID string, p tenancy.UserPolicy, nowMs int64) (tenancy.UserPolicy, error) {
	if strings.TrimSpace(userID) == "" {
		return tenancy.UserPolicy{}, ErrPolicyUserNotFound
	}
	p.AccessMode = strings.TrimSpace(p.AccessMode)
	if p.AccessMode == "" {
		p.AccessMode = tenancy.UserAccessInherit
	}
	p.UnclaimedPolicy = strings.TrimSpace(p.UnclaimedPolicy)
	if err := validateUserPolicyValues(p); err != nil {
		return tenancy.UserPolicy{}, err
	}
	err := s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		var exists int
		err := tx.QueryRowContext(ctx, `SELECT 1 FROM users WHERE user_id = ?`, userID).Scan(&exists)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrPolicyUserNotFound
		}
		if err != nil {
			return err
		}
		if p.AccessMode == tenancy.UserAccessInherit && p.UnclaimedPolicy == "" {
			_, err = tx.ExecContext(ctx, `DELETE FROM user_access_policies WHERE user_id = ?`, userID)
			return err
		}
		_, err = tx.ExecContext(ctx,
			`INSERT INTO user_access_policies (user_id, access_mode, unclaimed_policy, updated_at_ms)
			 VALUES (?, ?, ?, ?)
			 ON CONFLICT (user_id) DO UPDATE SET access_mode = excluded.access_mode, unclaimed_policy = excluded.unclaimed_policy, updated_at_ms = excluded.updated_at_ms`,
			userID, p.AccessMode, p.UnclaimedPolicy, nowMs)
		return err
	})
	if err != nil {
		return tenancy.UserPolicy{}, err
	}
	return s.UserPolicyForUser(ctx, userID)
}

func (s *SQLACLStore) GetInstancePolicy(ctx context.Context) (string, error) {
	var value string
	err := s.db.QueryRowContext(ctx, `SELECT value FROM instance_policy_kv WHERE key = 'unclaimed_policy'`).Scan(&value)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return value, err
}

func (s *SQLACLStore) SetInstancePolicy(ctx context.Context, policy string, nowMs int64) error {
	if strings.TrimSpace(policy) == "" {
		return tenancy.ErrInvalidUnclaimedPolicy
	}
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO instance_policy_kv (key, value, updated_at_ms) VALUES ('unclaimed_policy', ?, ?)
		 ON CONFLICT (key) DO UPDATE SET value = excluded.value, updated_at_ms = excluded.updated_at_ms`,
		policy, nowMs)
	return err
}

func (s *SQLACLStore) GetPermissionOverview(ctx context.Context) (PermissionOverview, error) {
	groups, err := s.ListUserGroups(ctx)
	if err != nil {
		return PermissionOverview{}, err
	}
	out := PermissionOverview{
		Groups:            groups,
		UserPolicies:      make(map[string]tenancy.UserPolicy),
		UserProjectRoles:  []UserProjectRoleRow{},
		GroupProjectRoles: []GroupProjectRoleRow{},
		WorkspaceIDs:      []string{},
		WorkspaceNames:    make(map[string]string),
	}
	prows, err := s.db.QueryContext(ctx, `SELECT user_id, access_mode, unclaimed_policy FROM user_access_policies`)
	if err != nil {
		return PermissionOverview{}, err
	}
	for prows.Next() {
		var uid string
		var p tenancy.UserPolicy
		if err := prows.Scan(&uid, &p.AccessMode, &p.UnclaimedPolicy); err != nil {
			prows.Close()
			return PermissionOverview{}, err
		}
		out.UserPolicies[uid] = p
	}
	prows.Close()

	rows, err := s.db.QueryContext(ctx, `SELECT workspace_id, user_id, role FROM project_members ORDER BY workspace_id, user_id`)
	if err != nil {
		return PermissionOverview{}, err
	}
	wsSet := make(map[string]bool)
	for rows.Next() {
		var r UserProjectRoleRow
		if err := rows.Scan(&r.WorkspaceID, &r.UserID, &r.Role); err != nil {
			rows.Close()
			return PermissionOverview{}, err
		}
		out.UserProjectRoles = append(out.UserProjectRoles, r)
		wsSet[r.WorkspaceID] = true
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return PermissionOverview{}, err
	}

	grows, err := s.db.QueryContext(ctx, `SELECT workspace_id, group_id, role FROM project_group_acl ORDER BY workspace_id, group_id`)
	if err != nil {
		return PermissionOverview{}, err
	}
	for grows.Next() {
		var r GroupProjectRoleRow
		if err := grows.Scan(&r.WorkspaceID, &r.GroupID, &r.Role); err != nil {
			grows.Close()
			return PermissionOverview{}, err
		}
		out.GroupProjectRoles = append(out.GroupProjectRoles, r)
		wsSet[r.WorkspaceID] = true
	}
	grows.Close()
	if err := grows.Err(); err != nil {
		return PermissionOverview{}, err
	}

	mrows, err := s.db.QueryContext(ctx, `SELECT workspace_id, custom_name FROM project_meta`)
	if err != nil {
		return PermissionOverview{}, err
	}
	for mrows.Next() {
		var ws string
		var custom sql.NullString
		if err := mrows.Scan(&ws, &custom); err != nil {
			mrows.Close()
			return PermissionOverview{}, err
		}
		wsSet[ws] = true
		if custom.Valid && strings.TrimSpace(custom.String) != "" {
			out.WorkspaceNames[ws] = custom.String
		}
	}
	mrows.Close()
	for ws := range wsSet {
		if ws != "" {
			out.WorkspaceIDs = append(out.WorkspaceIDs, ws)
		}
	}
	sort.Strings(out.WorkspaceIDs)
	if v, err := s.GetInstancePolicy(ctx); err == nil {
		out.UnclaimedPolicy = v
	}
	return out, nil
}
