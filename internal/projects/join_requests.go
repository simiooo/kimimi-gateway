package projects

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/oklog/ulid/v2"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/uptrace/bun"
)

var errConcurrentDecision = errors.New("projects: concurrent join request decision")

func parseJoinRequestedRole(raw string) (tenancy.Role, error) {
	raw = strings.ToLower(strings.TrimSpace(raw))
	switch raw {
	case "":
		return tenancy.RoleViewer, nil
	case string(tenancy.RoleViewer):
		return tenancy.RoleViewer, nil
	case string(tenancy.RoleEditor):
		return tenancy.RoleEditor, nil
	case string(tenancy.RoleOwner):
		return tenancy.RoleNone, invalidInputf("requested_role cannot be owner")
	default:
		return tenancy.RoleNone, invalidInputf("requested_role must be viewer or editor")
	}
}

func parseStoredRequestedRole(raw string) tenancy.Role {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case string(tenancy.RoleEditor):
		return tenancy.RoleEditor
	default:
		// Stored requests can never grant owner; default to viewer.
		return tenancy.RoleViewer
	}
}

// CreateJoinRequest creates a pending join request for a claimed project. A
// user who already holds the requested role (or higher) gets ErrAlreadyMember.
// Non-admins cannot request membership of an unclaimed project (§22.16(A)).
// Duplicate pending requests are idempotent: the partial unique index on
// (workspace_id, requester_user_id) WHERE status='pending' guarantees at most
// one row and the existing row is returned.
func (s *Service) CreateJoinRequest(ctx context.Context, requester tenancy.Principal, workspaceID, requestedRole, message, idempotencyKey string) (*JoinRequest, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	workspaceID = strings.TrimSpace(workspaceID)
	if workspaceID == "" {
		return nil, invalidInputf("workspace_id is required")
	}
	if strings.TrimSpace(requester.UserID) == "" {
		return nil, invalidInputf("requester user id is required")
	}
	role, err := parseJoinRequestedRole(requestedRole)
	if err != nil {
		return nil, err
	}
	var currentRole string
	err = s.db.QueryRowContext(ctx,
		`SELECT role FROM project_members WHERE workspace_id = ? AND user_id = ?`,
		workspaceID, requester.UserID).Scan(&currentRole)
	if err == nil {
		if tenancy.Role(currentRole).Level() >= role.Level() {
			return nil, fmt.Errorf("%w: role %s already grants %s", ErrAlreadyMember, currentRole, role)
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	// Verify the project is claimed (has at least one member row).
	var dummy int
	err = s.db.QueryRowContext(ctx,
		`SELECT 1 FROM project_members WHERE workspace_id = ? LIMIT 1`, workspaceID).Scan(&dummy)
	if errors.Is(err, sql.ErrNoRows) {
		if !requester.IsAdmin() {
			return nil, fmt.Errorf("%w: %s", ErrUnclaimedProject, workspaceID)
		}
	} else if err != nil {
		return nil, err
	}
	message = strings.TrimSpace(message)
	key := strings.TrimSpace(idempotencyKey)
	hash := hashParts("join-request", workspaceID, requester.UserID, string(role), message)
	return idempotentJSON(ctx, s, requester.UserID, key, "POST /api/v1/projects/"+workspaceID+"/join-requests", hash, func() (*JoinRequest, error) {
		nowMs := s.nowMs()
		id := ulid.Make().String()
		var msgArg any
		if message != "" {
			msgArg = message
		}
		res, ierr := s.db.ExecContext(ctx,
			`INSERT INTO join_requests
			     (id, workspace_id, requester_user_id, requested_role, message, status, created_at_ms, updated_at_ms)
			 VALUES (?, ?, ?, ?, ?, 'pending', ?, ?)
			 ON CONFLICT DO NOTHING`,
			id, workspaceID, requester.UserID, string(role), msgArg, nowMs, nowMs)
		if ierr != nil {
			return nil, ierr
		}
		affected, aerr := res.RowsAffected()
		if aerr != nil {
			return nil, aerr
		}
		if affected == 1 {
			jr := &JoinRequest{
				ID:              id,
				WorkspaceID:     workspaceID,
				RequesterUserID: requester.UserID,
				RequestedRole:   string(role),
				Message:         message,
				Status:          "pending",
				CreatedAtMs:     nowMs,
				UpdatedAtMs:     nowMs,
			}
			if username, uerr := s.lookupUsername(ctx, requester.UserID); uerr == nil {
				jr.Username = username
			}
			return jr, nil
		}
		existing, qerr := s.queryJoinRequest(ctx, s.db, `workspace_id = ? AND requester_user_id = ? AND status = 'pending'`, workspaceID, requester.UserID)
		if qerr != nil {
			return nil, qerr
		}
		return existing, nil
	})
}

// ListJoinRequests lists join requests of a project for its owner/admin,
// optionally filtered by status (pending|approved|rejected|cancelled).
func (s *Service) ListJoinRequests(ctx context.Context, actor tenancy.Principal, workspaceID, status string) (*JoinRequestList, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, err := s.requireManageACL(ctx, actor, workspaceID); err != nil {
		return nil, err
	}
	status = strings.ToLower(strings.TrimSpace(status))
	switch status {
	case "", "pending", "approved", "rejected", "cancelled":
	default:
		return nil, invalidInputf("invalid status filter %q", status)
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT jr.id, jr.workspace_id, jr.requester_user_id,
		        COALESCE((SELECT username FROM users WHERE users.user_id = jr.requester_user_id), ''),
		        jr.requested_role, jr.message, jr.status, jr.decided_by_user_id, jr.decided_at_ms,
		        jr.created_at_ms, jr.updated_at_ms
		 FROM join_requests jr
		 WHERE jr.workspace_id = ? AND (? = '' OR jr.status = ?)
		 ORDER BY jr.created_at_ms DESC, jr.id DESC`, workspaceID, status, status)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	requests := make([]JoinRequest, 0)
	for rows.Next() {
		req, serr := scanJoinRequest(rows)
		if serr != nil {
			return nil, serr
		}
		requests = append(requests, *req)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return &JoinRequestList{WorkspaceID: workspaceID, Requests: requests}, nil
}

// ListMyJoinRequests returns all join requests created by p.
func (s *Service) ListMyJoinRequests(ctx context.Context, p tenancy.Principal) ([]JoinRequest, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(p.UserID) == "" {
		return nil, invalidInputf("user id is required")
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT jr.id, jr.workspace_id, jr.requester_user_id,
		        COALESCE((SELECT username FROM users WHERE users.user_id = jr.requester_user_id), ''),
		        jr.requested_role, jr.message, jr.status, jr.decided_by_user_id, jr.decided_at_ms,
		        jr.created_at_ms, jr.updated_at_ms
		 FROM join_requests jr
		 WHERE jr.requester_user_id = ?
		 ORDER BY jr.created_at_ms DESC, jr.id DESC`, p.UserID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]JoinRequest, 0)
	for rows.Next() {
		req, serr := scanJoinRequest(rows)
		if serr != nil {
			return nil, serr
		}
		out = append(out, *req)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// ApproveJoinRequest approves a pending join request: within one Bun write
// transaction it verifies the pending status, atomically updates the row
// (WHERE status='pending', checking RowsAffected), and adds the requester to
// project_members without ever downgrading a higher existing role. Repeating
// the same decision is idempotent; the opposite decision conflicts.
func (s *Service) ApproveJoinRequest(ctx context.Context, actor tenancy.Principal, reqID string) (*JoinRequest, error) {
	return s.decideJoinRequest(ctx, actor, reqID, true)
}

// RejectJoinRequest rejects a pending join request.
func (s *Service) RejectJoinRequest(ctx context.Context, actor tenancy.Principal, reqID string) (*JoinRequest, error) {
	return s.decideJoinRequest(ctx, actor, reqID, false)
}

func (s *Service) decideJoinRequest(ctx context.Context, actor tenancy.Principal, reqID string, approve bool) (*JoinRequest, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	reqID = strings.TrimSpace(reqID)
	if reqID == "" {
		return nil, invalidInputf("req_id is required")
	}
	existing, err := s.queryJoinRequest(ctx, s.db, `id = ?`, reqID)
	if err != nil {
		return nil, err
	}
	if _, err := s.requireManageACL(ctx, actor, existing.WorkspaceID); err != nil {
		return nil, err
	}
	newStatus := "rejected"
	if approve {
		newStatus = "approved"
	}
	var result *JoinRequest
	var memberChanged bool
	var memberRole tenancy.Role
	err = s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		row, qerr := s.queryJoinRequest(ctx, tx, `id = ?`, reqID)
		if qerr != nil {
			return qerr
		}
		if row.Status != "pending" {
			if row.Status == newStatus {
				result = row
				return nil
			}
			return fmt.Errorf("%w: status=%s", ErrJoinRequestAlreadyDecided, row.Status)
		}
		nowMs := s.nowMs()
		res, uerr := tx.ExecContext(ctx,
			`UPDATE join_requests
			 SET status = ?, decided_by_user_id = ?, decided_at_ms = ?, updated_at_ms = ?
			 WHERE id = ? AND status = 'pending'`,
			newStatus, actor.UserID, nowMs, nowMs, reqID)
		if uerr != nil {
			return uerr
		}
		affected, aerr := res.RowsAffected()
		if aerr != nil {
			return aerr
		}
		if affected != 1 {
			return errConcurrentDecision
		}
		row.Status = newStatus
		row.DecidedBy = actor.UserID
		decidedAt := nowMs
		row.DecidedAtMs = &decidedAt
		row.UpdatedAtMs = nowMs
		if approve {
			role := parseStoredRequestedRole(row.RequestedRole)
			_, changed, merr := upsertMemberUpgradeTx(ctx, tx, row.WorkspaceID, row.RequesterUserID, role, nowMs)
			if merr != nil {
				return merr
			}
			memberChanged = changed
			memberRole = role
		}
		result = row
		return nil
	})
	if errors.Is(err, errConcurrentDecision) {
		row, qerr := s.queryJoinRequest(ctx, s.db, `id = ?`, reqID)
		if qerr != nil {
			return nil, qerr
		}
		if row.Status == newStatus {
			return row, nil
		}
		return nil, fmt.Errorf("%w: status=%s", ErrJoinRequestAlreadyDecided, row.Status)
	}
	if err != nil {
		return nil, err
	}
	if approve && memberChanged && s.onAdded != nil {
		s.onAdded(result.RequesterUserID, result.WorkspaceID, memberRole)
	}
	return result, nil
}

// ClaimWorkspace lets a system admin claim an unclaimed workspace (no
// project_members rows) in one transaction, granting ownerUserID (default the
// admin) the owner role plus optional initial members. Concurrent claims of
// the same workspace atomically yield exactly one success.
func (s *Service) ClaimWorkspace(ctx context.Context, adminPrincipal tenancy.Principal, workspaceID, ownerUserID string, initialMembers map[string]tenancy.Role) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !adminPrincipal.IsAdmin() {
		return forbidden("admin required")
	}
	workspaceID = strings.TrimSpace(workspaceID)
	if workspaceID == "" {
		return invalidInputf("workspace_id is required")
	}
	ownerUserID = strings.TrimSpace(ownerUserID)
	if ownerUserID == "" {
		ownerUserID = adminPrincipal.UserID
	}
	if ownerUserID == "" {
		return invalidInputf("owner user id is required")
	}
	grants := make(map[string]tenancy.Role, len(initialMembers)+1)
	for uid, role := range initialMembers {
		uid = strings.TrimSpace(uid)
		if uid == "" {
			return invalidInputf("member user_id must not be empty")
		}
		if !role.Valid() {
			return fmt.Errorf("%w: %q", tenancy.ErrInvalidRole, role)
		}
		grants[uid] = role
	}
	grants[ownerUserID] = tenancy.RoleOwner
	nowMs := s.nowMs()
	err := s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		if s.isPostgres() {
			if _, lerr := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtext(?))`, "projects:claim:"+workspaceID); lerr != nil {
				return lerr
			}
		}
		var count int
		if cerr := tx.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM project_members WHERE workspace_id = ?`, workspaceID).Scan(&count); cerr != nil {
			return cerr
		}
		if count > 0 {
			return ErrAlreadyClaimed
		}
		for uid, role := range grants {
			if _, ierr := tx.ExecContext(ctx,
				`INSERT INTO project_members (workspace_id, user_id, role, created_at_ms, updated_at_ms)
				 VALUES (?, ?, ?, ?, ?)`,
				workspaceID, uid, string(role), nowMs, nowMs); ierr != nil {
				if isUniqueViolation(ierr) {
					return ErrAlreadyClaimed
				}
				return ierr
			}
		}
		return nil
	})
	if err != nil {
		if isUniqueViolation(err) {
			return ErrAlreadyClaimed
		}
		return err
	}
	return nil
}

type joinRowScanner interface {
	Scan(dest ...any) error
}

func scanJoinRequest(sc joinRowScanner) (*JoinRequest, error) {
	var jr JoinRequest
	var message, decidedBy sql.NullString
	var decidedAt sql.NullInt64
	if err := sc.Scan(
		&jr.ID, &jr.WorkspaceID, &jr.RequesterUserID, &jr.Username,
		&jr.RequestedRole, &message, &jr.Status, &decidedBy, &decidedAt,
		&jr.CreatedAtMs, &jr.UpdatedAtMs,
	); err != nil {
		return nil, err
	}
	if message.Valid {
		jr.Message = message.String
	}
	if decidedBy.Valid {
		jr.DecidedBy = decidedBy.String
	}
	if decidedAt.Valid {
		v := decidedAt.Int64
		jr.DecidedAtMs = &v
	}
	return &jr, nil
}

type queryRower interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func (s *Service) queryJoinRequest(ctx context.Context, q queryRower, where string, args ...any) (*JoinRequest, error) {
	row := q.QueryRowContext(ctx,
		`SELECT jr.id, jr.workspace_id, jr.requester_user_id,
		        COALESCE((SELECT username FROM users WHERE users.user_id = jr.requester_user_id), ''),
		        jr.requested_role, jr.message, jr.status, jr.decided_by_user_id, jr.decided_at_ms,
		        jr.created_at_ms, jr.updated_at_ms
		 FROM join_requests jr WHERE `+where+` LIMIT 1`, args...)
	jr, err := scanJoinRequest(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrJoinRequestNotFound
	}
	if err != nil {
		return nil, err
	}
	return jr, nil
}

func isUniqueViolation(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "unique constraint") ||
		strings.Contains(msg, "duplicate key") ||
		strings.Contains(msg, "sqlite_constraint") ||
		strings.Contains(msg, "constraint failed")
}
