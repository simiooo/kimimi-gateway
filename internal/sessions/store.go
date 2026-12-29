package sessions

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"github.com/uptrace/bun"
)

func (s *Service) upsertInheritedACL(ctx context.Context, sessionID, workspaceID string, nowMs int64) error {
	if sessionID == "" || workspaceID == "" {
		return nil
	}
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO session_acl (session_id, workspace_id, mode, created_at_ms, updated_at_ms)
		 VALUES (?, ?, 'inherited', ?, ?)
		 ON CONFLICT (session_id) DO NOTHING`,
		sessionID, workspaceID, nowMs, nowMs)
	return err
}

type aclRow struct {
	Mode        string
	WorkspaceID string
	UpdatedAtMs int64
	Found       bool
}

func (s *Service) getSessionACLRow(ctx context.Context, sessionID string) (aclRow, error) {
	var r aclRow
	err := s.db.QueryRowContext(ctx,
		`SELECT mode, workspace_id, updated_at_ms FROM session_acl WHERE session_id = ?`,
		sessionID).Scan(&r.Mode, &r.WorkspaceID, &r.UpdatedAtMs)
	if errors.Is(err, sql.ErrNoRows) {
		return aclRow{}, nil
	}
	if err != nil {
		return aclRow{}, err
	}
	r.Found = true
	return r, nil
}

func (s *Service) loadSessionMembers(ctx context.Context, sessionID string) ([]SessionAclMember, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT sm.user_id, sm.role, COALESCE(u.username, '')
		 FROM session_members sm
		 LEFT JOIN users u ON u.user_id = sm.user_id
		 WHERE sm.session_id = ?
		 ORDER BY sm.user_id ASC`, sessionID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]SessionAclMember, 0)
	for rows.Next() {
		var m SessionAclMember
		if err := rows.Scan(&m.UserID, &m.Role, &m.Username); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

func (s *Service) putSessionACL(ctx context.Context, sessionID, workspaceID, mode string, members []SessionAclMember, nowMs int64) error {
	return s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO session_acl (session_id, workspace_id, mode, created_at_ms, updated_at_ms)
			 VALUES (?, ?, ?, ?, ?)
			 ON CONFLICT (session_id) DO UPDATE SET
			     workspace_id = excluded.workspace_id,
			     mode = excluded.mode,
			     updated_at_ms = excluded.updated_at_ms`,
			sessionID, workspaceID, mode, nowMs, nowMs); err != nil {
			return err
		}
		// Preserve explicit session owner rows so membership replacement never
		// strips session owners (clients only submit viewer/editor in PUT payloads).
		if _, err := tx.ExecContext(ctx, `DELETE FROM session_members WHERE session_id = ? AND role <> 'owner'`, sessionID); err != nil {
			return err
		}
		if mode == "members" {
			for _, m := range members {
				if _, err := tx.ExecContext(ctx,
					`INSERT INTO session_members (session_id, user_id, role) VALUES (?, ?, ?)
					 ON CONFLICT (session_id, user_id) DO UPDATE SET role = excluded.role`,
					sessionID, m.UserID, m.Role); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

// copySessionACL copies the source session's ACL mode and members to dst. A
// missing source ACL row yields an inherited dst row.
func (s *Service) copySessionACL(ctx context.Context, srcSessionID, dstSessionID, fallbackWorkspaceID string, nowMs int64) error {
	src, err := s.getSessionACLRow(ctx, srcSessionID)
	if err != nil {
		return err
	}
	workspaceID := src.WorkspaceID
	if workspaceID == "" {
		workspaceID = fallbackWorkspaceID
	}
	if workspaceID == "" {
		return errors.New("sessions: cannot copy session ACL without workspace_id")
	}
	mode := src.Mode
	if !src.Found || mode == "" {
		mode = "inherited"
	}
	return s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO session_acl (session_id, workspace_id, mode, created_at_ms, updated_at_ms)
			 VALUES (?, ?, ?, ?, ?)
			 ON CONFLICT (session_id) DO UPDATE SET
			     workspace_id = excluded.workspace_id,
			     updated_at_ms = excluded.updated_at_ms`,
			dstSessionID, workspaceID, mode, nowMs, nowMs); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM session_members WHERE session_id = ?`, dstSessionID); err != nil {
			return err
		}
		if mode == "members" && src.Found {
			if _, err := tx.ExecContext(ctx,
				`INSERT INTO session_members (session_id, user_id, role)
				 SELECT ?, user_id, role FROM session_members WHERE session_id = ?`,
				dstSessionID, srcSessionID); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Service) deleteSessionLocal(ctx context.Context, sessionID string) error {
	return s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		for _, q := range []string{
			`DELETE FROM session_members WHERE session_id = ?`,
			`DELETE FROM session_acl WHERE session_id = ?`,
			`DELETE FROM session_read_states WHERE session_id = ?`,
			`DELETE FROM side_chat_bindings WHERE session_id = ?`,
			`DELETE FROM session_gateway_flags WHERE session_id = ?`,
			`DELETE FROM session_meta_ext WHERE session_id = ?`,
		} {
			if _, err := tx.ExecContext(ctx, q, sessionID); err != nil {
				return err
			}
		}
		return nil
	})
}

// --- read states ---

func (s *Service) getReadState(ctx context.Context, userID, sessionID string) (readState, bool, error) {
	var st readState
	err := s.db.QueryRowContext(ctx,
		`SELECT last_read_seq, last_read_at_ms FROM session_read_states WHERE user_id = ? AND session_id = ?`,
		userID, sessionID).Scan(&st.LastReadSeq, &st.LastReadAtMs)
	if errors.Is(err, sql.ErrNoRows) {
		return readState{}, false, nil
	}
	if err != nil {
		return readState{}, false, err
	}
	st.UserID = userID
	st.SessionID = sessionID
	return st, true, nil
}

func (s *Service) upsertReadState(ctx context.Context, userID, sessionID string, seq, readAtMs, nowMs int64) (readState, error) {
	cur, found, err := s.getReadState(ctx, userID, sessionID)
	if err != nil {
		return readState{}, err
	}
	if found {
		if seq < cur.LastReadSeq {
			seq = cur.LastReadSeq
		}
		if readAtMs < cur.LastReadAtMs {
			readAtMs = cur.LastReadAtMs
		}
	}
	_, err = s.db.ExecContext(ctx,
		`INSERT INTO session_read_states (user_id, session_id, last_read_seq, last_read_at_ms, created_at_ms, updated_at_ms)
		 VALUES (?, ?, ?, ?, ?, ?)
		 ON CONFLICT (user_id, session_id) DO UPDATE SET
		     last_read_seq = excluded.last_read_seq,
		     last_read_at_ms = excluded.last_read_at_ms,
		     updated_at_ms = excluded.updated_at_ms`,
		userID, sessionID, seq, readAtMs, nowMs, nowMs)
	if err != nil {
		return readState{}, err
	}
	return readState{UserID: userID, SessionID: sessionID, LastReadSeq: seq, LastReadAtMs: readAtMs}, nil
}

func (s *Service) batchReadStates(ctx context.Context, userID string, sessionIDs []string) (map[string]readState, error) {
	out := make(map[string]readState, len(sessionIDs))
	if len(sessionIDs) == 0 {
		return out, nil
	}
	placeholders := make([]string, len(sessionIDs))
	args := make([]any, 0, len(sessionIDs)+1)
	args = append(args, userID)
	for i, id := range sessionIDs {
		placeholders[i] = "?"
		args = append(args, id)
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT session_id, last_read_seq, last_read_at_ms
		 FROM session_read_states
		 WHERE user_id = ? AND session_id IN (`+strings.Join(placeholders, ",")+`)`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var st readState
		if err := rows.Scan(&st.SessionID, &st.LastReadSeq, &st.LastReadAtMs); err != nil {
			return nil, err
		}
		st.UserID = userID
		out[st.SessionID] = st
	}
	return out, rows.Err()
}

// --- gateway flags ---

func (s *Service) getFlags(ctx context.Context, sessionID string) (gatewayFlags, bool, error) {
	var f gatewayFlags
	err := s.db.QueryRowContext(ctx,
		`SELECT session_id, archived_by_gateway, upstream_archived, preparing_fork, preparing_until_ms, metadata_rev, updated_at_ms
		 FROM session_gateway_flags WHERE session_id = ?`, sessionID).
		Scan(&f.SessionID, &f.ArchivedByGateway, &f.UpstreamArchived, &f.PreparingFork, &f.PreparingUntilMs, &f.MetadataRev, &f.UpdatedAtMs)
	if errors.Is(err, sql.ErrNoRows) {
		return gatewayFlags{}, false, nil
	}
	if err != nil {
		return gatewayFlags{}, false, err
	}
	return f, true, nil
}

func (s *Service) setArchivedByGateway(ctx context.Context, sessionID string, archived bool, nowMs int64) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO session_gateway_flags (session_id, archived_by_gateway, updated_at_ms)
		 VALUES (?, ?, ?)
		 ON CONFLICT (session_id) DO UPDATE SET
		     archived_by_gateway = excluded.archived_by_gateway,
		     updated_at_ms = excluded.updated_at_ms`,
		sessionID, archived, nowMs)
	return err
}

func (s *Service) setUpstreamArchived(ctx context.Context, sessionID string, archived bool, nowMs int64) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO session_gateway_flags (session_id, upstream_archived, updated_at_ms)
		 VALUES (?, ?, ?)
		 ON CONFLICT (session_id) DO UPDATE SET
		     upstream_archived = excluded.upstream_archived,
		     updated_at_ms = excluded.updated_at_ms`,
		sessionID, archived, nowMs)
	return err
}

func (s *Service) setPreparingFork(ctx context.Context, sessionID string, preparing bool, untilMs, nowMs int64) error {
	if _, err := s.db.ExecContext(ctx,
		`INSERT INTO session_gateway_flags (session_id, preparing_fork, preparing_until_ms, updated_at_ms)
		 VALUES (?, ?, ?, ?)
		 ON CONFLICT (session_id) DO UPDATE SET
		     preparing_fork = excluded.preparing_fork,
		     preparing_until_ms = excluded.preparing_until_ms,
		     updated_at_ms = excluded.updated_at_ms`,
		sessionID, preparing, untilMs, nowMs); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO session_meta_ext (session_id, preparing_fork, updated_at_ms)
		 VALUES (?, ?, ?)
		 ON CONFLICT (session_id) DO UPDATE SET
		     preparing_fork = excluded.preparing_fork,
		     updated_at_ms = excluded.updated_at_ms`,
		sessionID, preparing, nowMs)
	return err
}

func (s *Service) setForkMeta(ctx context.Context, dstSessionID, parentSessionID, forkedFromTurnID string, nowMs int64) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO session_meta_ext (session_id, parent_session_id, forked_from_turn_id, preparing_fork, updated_at_ms)
		 VALUES (?, ?, ?, ?, ?)
		 ON CONFLICT (session_id) DO UPDATE SET
		     parent_session_id = excluded.parent_session_id,
		     forked_from_turn_id = excluded.forked_from_turn_id,
		     preparing_fork = excluded.preparing_fork,
		     updated_at_ms = excluded.updated_at_ms`,
		dstSessionID, nullIfEmpty(parentSessionID), nullIfEmpty(forkedFromTurnID), false, nowMs)
	return err
}

func (s *Service) getSessionMetaExt(ctx context.Context, sessionID string) (parentSessionID, forkedFromTurnID string, preparing bool, found bool, err error) {
	var parent, forked sql.NullString
	err = s.db.QueryRowContext(ctx,
		`SELECT parent_session_id, forked_from_turn_id, preparing_fork FROM session_meta_ext WHERE session_id = ?`,
		sessionID).Scan(&parent, &forked, &preparing)
	if errors.Is(err, sql.ErrNoRows) {
		return "", "", false, false, nil
	}
	if err != nil {
		return "", "", false, false, err
	}
	return parent.String, forked.String, preparing, true, nil
}

func (s *Service) bumpMetadataRev(ctx context.Context, sessionID string, nowMs int64) (int64, error) {
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO session_gateway_flags (session_id, metadata_rev, updated_at_ms)
		 VALUES (?, 1, ?)
		 ON CONFLICT (session_id) DO UPDATE SET
		     metadata_rev = session_gateway_flags.metadata_rev + 1,
		     updated_at_ms = excluded.updated_at_ms`,
		sessionID, nowMs)
	if err != nil {
		return 0, err
	}
	f, _, err := s.getFlags(ctx, sessionID)
	if err != nil {
		return 0, err
	}
	return f.MetadataRev, nil
}

// --- draft_session_bindings ---

const draftColumns = `user_id, draft_ulid, COALESCE(idempotency_key, ''), request_hash, state, COALESCE(session_id, ''), COALESCE(workspace_id, ''), job_id, COALESCE(response_json, ''), COALESCE(error_code, 0), COALESCE(error_msg, ''), created_at_ms, updated_at_ms`

func scanDraftBinding(sc interface{ Scan(...any) error }) (draftBinding, error) {
	var b draftBinding
	err := sc.Scan(&b.UserID, &b.DraftULID, &b.IdempotencyKey, &b.RequestHash, &b.State,
		&b.SessionID, &b.WorkspaceID, &b.JobID, &b.ResponseJSON, &b.ErrorCode, &b.ErrorMessage,
		&b.CreatedAtMs, &b.UpdatedAtMs)
	return b, err
}

func (s *Service) getDraftBindingByDraft(ctx context.Context, userID, draftULID string) (draftBinding, bool, error) {
	row := s.db.QueryRowContext(ctx,
		`SELECT `+draftColumns+` FROM draft_session_bindings WHERE user_id = ? AND draft_ulid = ?`,
		userID, draftULID)
	b, err := scanDraftBinding(row)
	if errors.Is(err, sql.ErrNoRows) {
		return draftBinding{}, false, nil
	}
	if err != nil {
		return draftBinding{}, false, err
	}
	return b, true, nil
}

func (s *Service) getDraftBindingByKey(ctx context.Context, userID, idemKey string) (draftBinding, bool, error) {
	row := s.db.QueryRowContext(ctx,
		`SELECT `+draftColumns+` FROM draft_session_bindings WHERE user_id = ? AND idempotency_key = ?`,
		userID, idemKey)
	b, err := scanDraftBinding(row)
	if errors.Is(err, sql.ErrNoRows) {
		return draftBinding{}, false, nil
	}
	if err != nil {
		return draftBinding{}, false, err
	}
	return b, true, nil
}

func (s *Service) insertDraftBinding(ctx context.Context, b draftBinding) (bool, error) {
	res, err := s.db.ExecContext(ctx,
		`INSERT INTO draft_session_bindings
		     (user_id, draft_ulid, idempotency_key, request_hash, state, session_id, workspace_id, job_id, response_json, error_code, error_msg, created_at_ms, updated_at_ms)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT DO NOTHING`,
		b.UserID, b.DraftULID, nullIfEmpty(b.IdempotencyKey), b.RequestHash, b.State,
		nullIfEmpty(b.SessionID), nullIfEmpty(b.WorkspaceID), b.JobID, nullIfEmpty(b.ResponseJSON),
		nullIfZero(b.ErrorCode), nullIfEmpty(b.ErrorMessage), b.CreatedAtMs, b.UpdatedAtMs)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

func (s *Service) casDraftRetry(ctx context.Context, userID, draftULID, jobID string, nowMs int64) (bool, error) {
	res, err := s.db.ExecContext(ctx,
		`UPDATE draft_session_bindings
		 SET state = 'creating', job_id = ?, error_code = NULL, error_msg = NULL, updated_at_ms = ?
		 WHERE user_id = ? AND draft_ulid = ? AND state = 'failed'`,
		jobID, nowMs, userID, draftULID)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

func (s *Service) markDraftReady(ctx context.Context, userID, draftULID, sessionID, workspaceID, responseJSON string, nowMs int64) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE draft_session_bindings
		 SET state = 'ready', session_id = ?, workspace_id = ?, response_json = ?, error_code = NULL, error_msg = NULL, updated_at_ms = ?
		 WHERE user_id = ? AND draft_ulid = ? AND state = 'creating'`,
		sessionID, workspaceID, responseJSON, nowMs, userID, draftULID)
	return err
}

func (s *Service) markDraftFailed(ctx context.Context, userID, draftULID string, code int, msg string, nowMs int64) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE draft_session_bindings
		 SET state = 'failed', error_code = ?, error_msg = ?, updated_at_ms = ?
		 WHERE user_id = ? AND draft_ulid = ? AND state = 'creating'`,
		code, msg, nowMs, userID, draftULID)
	return err
}

// --- session_action_idempotency ---

func (s *Service) getActionRow(ctx context.Context, userID, key string) (actionIdemRow, bool, error) {
	var r actionIdemRow
	err := s.db.QueryRowContext(ctx,
		`SELECT user_id, idem_key, endpoint, request_hash, state, COALESCE(owner_token, ''), COALESCE(response_json, ''), COALESCE(error_code, 0), COALESCE(error_msg, ''), updated_at_ms
		 FROM session_action_idempotency WHERE user_id = ? AND idem_key = ?`, userID, key).
		Scan(&r.UserID, &r.IdemKey, &r.Endpoint, &r.RequestHash, &r.State, &r.OwnerToken, &r.ResponseJSON, &r.ErrorCode, &r.ErrorMessage, &r.UpdatedAtMs)
	if errors.Is(err, sql.ErrNoRows) {
		return actionIdemRow{}, false, nil
	}
	if err != nil {
		return actionIdemRow{}, false, err
	}
	return r, true, nil
}

func (s *Service) insertActionRow(ctx context.Context, r actionIdemRow) (bool, error) {
	res, err := s.db.ExecContext(ctx,
		`INSERT INTO session_action_idempotency
		     (user_id, idem_key, endpoint, request_hash, state, owner_token, response_json, error_code, error_msg, created_at_ms, updated_at_ms)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT (user_id, idem_key) DO NOTHING`,
		r.UserID, r.IdemKey, r.Endpoint, r.RequestHash, r.State, nullIfEmpty(r.OwnerToken),
		nullIfEmpty(r.ResponseJSON), nullIfZero(r.ErrorCode), nullIfEmpty(r.ErrorMessage), r.UpdatedAtMs, r.UpdatedAtMs)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

func (s *Service) completeActionRow(ctx context.Context, userID, key, ownerToken, responseJSON string, nowMs int64) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE session_action_idempotency
		 SET state = 'done', response_json = ?, owner_token = NULL, updated_at_ms = ?
		 WHERE user_id = ? AND idem_key = ? AND state = 'in_flight' AND owner_token = ?`,
		responseJSON, nowMs, userID, key, ownerToken)
	return err
}

func (s *Service) deleteActionRow(ctx context.Context, userID, key, ownerToken string) error {
	_, err := s.db.ExecContext(ctx,
		`DELETE FROM session_action_idempotency
		 WHERE user_id = ? AND idem_key = ? AND state = 'in_flight' AND owner_token = ?`,
		userID, key, ownerToken)
	return err
}

// --- side_chat_bindings ---

func (s *Service) getSideChat(ctx context.Context, userID, sessionID, clientRequestID string) (sideChatRow, bool, error) {
	var r sideChatRow
	err := s.db.QueryRowContext(ctx,
		`SELECT user_id, session_id, client_request_id, state, COALESCE(agent_id, ''), COALESCE(title, ''), COALESCE(response_json, ''), COALESCE(error_code, 0), COALESCE(error_msg, ''), updated_at_ms
		 FROM side_chat_bindings WHERE user_id = ? AND session_id = ? AND client_request_id = ?`,
		userID, sessionID, clientRequestID).
		Scan(&r.UserID, &r.SessionID, &r.ClientRequestID, &r.State, &r.AgentID, &r.Title, &r.ResponseJSON, &r.ErrorCode, &r.ErrorMessage, &r.UpdatedAtMs)
	if errors.Is(err, sql.ErrNoRows) {
		return sideChatRow{}, false, nil
	}
	if err != nil {
		return sideChatRow{}, false, err
	}
	return r, true, nil
}

func (s *Service) insertSideChat(ctx context.Context, r sideChatRow, nowMs int64) (bool, error) {
	res, err := s.db.ExecContext(ctx,
		`INSERT INTO side_chat_bindings
		     (user_id, session_id, client_request_id, state, agent_id, title, response_json, error_code, error_msg, created_at_ms, updated_at_ms)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT (user_id, session_id, client_request_id) DO NOTHING`,
		r.UserID, r.SessionID, r.ClientRequestID, r.State, r.AgentID,
		nullIfEmpty(r.Title), nullIfEmpty(r.ResponseJSON), nullIfZero(r.ErrorCode), nullIfEmpty(r.ErrorMessage), nowMs, nowMs)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

func (s *Service) markSideChatReady(ctx context.Context, userID, sessionID, clientRequestID, agentID, responseJSON string, nowMs int64) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE side_chat_bindings
		 SET state = 'ready', agent_id = ?, response_json = ?, error_code = NULL, error_msg = NULL, updated_at_ms = ?
		 WHERE user_id = ? AND session_id = ? AND client_request_id = ? AND state = 'creating'`,
		agentID, responseJSON, nowMs, userID, sessionID, clientRequestID)
	return err
}

func (s *Service) markSideChatFailed(ctx context.Context, userID, sessionID, clientRequestID string, code int, msg string, nowMs int64) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE side_chat_bindings
		 SET state = 'failed', error_code = ?, error_msg = ?, updated_at_ms = ?
		 WHERE user_id = ? AND session_id = ? AND client_request_id = ? AND state = 'creating'`,
		code, msg, nowMs, userID, sessionID, clientRequestID)
	return err
}

func (s *Service) casSideChatRetry(ctx context.Context, userID, sessionID, clientRequestID string, nowMs int64) (bool, error) {
	res, err := s.db.ExecContext(ctx,
		`UPDATE side_chat_bindings
		 SET state = 'creating', error_code = NULL, error_msg = NULL, updated_at_ms = ?
		 WHERE user_id = ? AND session_id = ? AND client_request_id = ? AND state = 'failed'`,
		nowMs, userID, sessionID, clientRequestID)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

func (s *Service) sideChatCounts(ctx context.Context, sessionIDs []string) (map[string]int, error) {
	out := make(map[string]int, len(sessionIDs))
	if len(sessionIDs) == 0 {
		return out, nil
	}
	placeholders := make([]string, len(sessionIDs))
	args := make([]any, len(sessionIDs))
	for i, id := range sessionIDs {
		placeholders[i] = "?"
		args[i] = id
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT session_id, COUNT(*) FROM side_chat_bindings
		 WHERE state = 'ready' AND session_id IN (`+strings.Join(placeholders, ",")+`)
		 GROUP BY session_id`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var sid string
		var n int
		if err := rows.Scan(&sid, &n); err != nil {
			return nil, err
		}
		out[sid] = n
	}
	return out, rows.Err()
}

// --- fork_operations ---

const forkColumns = `user_id, idempotency_key, request_hash, source_session_id, mode, COALESCE(turn_id, ''), turn_index, COALESCE(title, ''), COALESCE(workspace_id, ''), COALESCE(new_session_id, ''), step, state, trimmed, COALESCE(seed_text, ''), seed_applied, COALESCE(response_json, ''), job_id, COALESCE(forked_from_turn_id, ''), COALESCE(new_turn_id, ''), COALESCE(driver_token, ''), COALESCE(driver_until_ms, 0), COALESCE(error_code, 0), COALESCE(error_msg, ''), COALESCE(last_error, ''), created_at_ms, updated_at_ms`

func scanForkOp(sc interface{ Scan(...any) error }) (forkOp, error) {
	var f forkOp
	var turnIndex sql.NullInt64
	err := sc.Scan(&f.UserID, &f.IdempotencyKey, &f.RequestHash, &f.SourceSessionID, &f.Mode,
		&f.TurnID, &turnIndex, &f.Title, &f.WorkspaceID, &f.NewSessionID, &f.Step, &f.State,
		&f.Trimmed, &f.SeedText, &f.SeedApplied, &f.ResponseJSON, &f.JobID, &f.ForkedFromTurnID,
		&f.NewTurnID, &f.DriverToken, &f.DriverUntilMs, &f.ErrorCode, &f.ErrorMessage, &f.LastError,
		&f.CreatedAtMs, &f.UpdatedAtMs)
	if err != nil {
		return forkOp{}, err
	}
	if turnIndex.Valid {
		v := turnIndex.Int64
		f.TurnIndex = &v
	}
	return f, nil
}

func (s *Service) getForkOp(ctx context.Context, userID, key string) (forkOp, bool, error) {
	row := s.db.QueryRowContext(ctx,
		`SELECT `+forkColumns+` FROM fork_operations WHERE user_id = ? AND idempotency_key = ?`, userID, key)
	f, err := scanForkOp(row)
	if errors.Is(err, sql.ErrNoRows) {
		return forkOp{}, false, nil
	}
	if err != nil {
		return forkOp{}, false, err
	}
	return f, true, nil
}

func (s *Service) insertForkOp(ctx context.Context, f forkOp) (bool, error) {
	var turnIndex any
	if f.TurnIndex != nil {
		turnIndex = *f.TurnIndex
	}
	res, err := s.db.ExecContext(ctx,
		`INSERT INTO fork_operations
		     (user_id, idempotency_key, request_hash, source_session_id, mode, turn_id, turn_index, title, workspace_id, new_session_id, step, state, trimmed, seed_text, seed_applied, response_json, job_id, forked_from_turn_id, new_turn_id, driver_token, driver_until_ms, error_code, error_msg, last_error, created_at_ms, updated_at_ms)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT DO NOTHING`,
		f.UserID, f.IdempotencyKey, f.RequestHash, f.SourceSessionID, f.Mode,
		nullIfEmpty(f.TurnID), turnIndex, nullIfEmpty(f.Title), nullIfEmpty(f.WorkspaceID),
		nullIfEmpty(f.NewSessionID), f.Step, f.State, f.Trimmed, nullIfEmpty(f.SeedText),
		f.SeedApplied, nullIfEmpty(f.ResponseJSON), f.JobID, nullIfEmpty(f.ForkedFromTurnID),
		nullIfEmpty(f.NewTurnID), nullIfEmpty(f.DriverToken), nullIfZero(f.DriverUntilMs),
		nullIfZero(f.ErrorCode), nullIfEmpty(f.ErrorMessage), nullIfEmpty(f.LastError),
		f.CreatedAtMs, f.UpdatedAtMs)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

func (s *Service) casForkRetry(ctx context.Context, userID, key, token string, nowMs, untilMs int64) (bool, error) {
	res, err := s.db.ExecContext(ctx,
		`UPDATE fork_operations
		 SET state = 'running', driver_token = ?, driver_until_ms = ?, error_code = NULL, error_msg = NULL, last_error = NULL, updated_at_ms = ?
		 WHERE user_id = ? AND idempotency_key = ? AND state = 'failed'`,
		token, untilMs, nowMs, userID, key)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

func (s *Service) forceClaimForkDriver(ctx context.Context, userID, key, token string, nowMs, untilMs int64) (bool, error) {
	res, err := s.db.ExecContext(ctx,
		`UPDATE fork_operations
		 SET state = 'running', driver_token = ?, driver_until_ms = ?, updated_at_ms = ?
		 WHERE user_id = ? AND idempotency_key = ? AND state NOT IN ('done', 'failed')`,
		token, untilMs, nowMs, userID, key)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

func (s *Service) claimForkDriver(ctx context.Context, userID, key, token string, nowMs, untilMs int64) (bool, error) {
	res, err := s.db.ExecContext(ctx,
		`UPDATE fork_operations
		 SET driver_token = ?, driver_until_ms = ?, state = 'running', updated_at_ms = ?
		 WHERE user_id = ? AND idempotency_key = ? AND state NOT IN ('done', 'failed')
		   AND (driver_token IS NULL OR driver_token = '' OR driver_until_ms IS NULL OR driver_until_ms < ?)`,
		token, untilMs, nowMs, userID, key, nowMs)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

func (s *Service) updateForkReserved(ctx context.Context, userID, key, token, workspaceID string, turnIndex int64, hasTurnIndex bool, seedText string, step string, nowMs, untilMs int64) (bool, error) {
	var ti any
	if hasTurnIndex {
		ti = turnIndex
	}
	res, err := s.db.ExecContext(ctx,
		`UPDATE fork_operations
		 SET workspace_id = ?, turn_index = ?, seed_text = ?, step = ?, driver_until_ms = ?, updated_at_ms = ?
		 WHERE user_id = ? AND idempotency_key = ? AND driver_token = ? AND state = 'running'`,
		nullIfEmpty(workspaceID), ti, nullIfEmpty(seedText), step, untilMs, nowMs, userID, key, token)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

func (s *Service) setForkStep(ctx context.Context, userID, key, token, step string, nowMs, untilMs int64) (bool, error) {
	res, err := s.db.ExecContext(ctx,
		`UPDATE fork_operations
		 SET step = ?, driver_until_ms = ?, updated_at_ms = ?
		 WHERE user_id = ? AND idempotency_key = ? AND driver_token = ? AND state = 'running'`,
		step, untilMs, nowMs, userID, key, token)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

func (s *Service) setForkNewSession(ctx context.Context, userID, key, token, newSessionID, step string, nowMs, untilMs int64) (bool, error) {
	res, err := s.db.ExecContext(ctx,
		`UPDATE fork_operations
		 SET new_session_id = ?, step = ?, driver_until_ms = ?, updated_at_ms = ?
		 WHERE user_id = ? AND idempotency_key = ? AND driver_token = ? AND state = 'running'`,
		newSessionID, step, untilMs, nowMs, userID, key, token)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

func (s *Service) setForkTrimmed(ctx context.Context, userID, key, token string, trimmed bool, step string, nowMs, untilMs int64) (bool, error) {
	res, err := s.db.ExecContext(ctx,
		`UPDATE fork_operations
		 SET trimmed = ?, step = ?, driver_until_ms = ?, updated_at_ms = ?
		 WHERE user_id = ? AND idempotency_key = ? AND driver_token = ? AND state = 'running'`,
		trimmed, step, untilMs, nowMs, userID, key, token)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

func (s *Service) setForkSeedApplied(ctx context.Context, userID, key, token string, applied bool, step string, nowMs, untilMs int64) (bool, error) {
	res, err := s.db.ExecContext(ctx,
		`UPDATE fork_operations
		 SET seed_applied = ?, step = ?, driver_until_ms = ?, updated_at_ms = ?
		 WHERE user_id = ? AND idempotency_key = ? AND driver_token = ? AND state = 'running'`,
		applied, step, untilMs, nowMs, userID, key, token)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

func (s *Service) finishForkOp(ctx context.Context, userID, key, token, responseJSON string, nowMs int64) (bool, error) {
	res, err := s.db.ExecContext(ctx,
		`UPDATE fork_operations
		 SET state = 'done', step = 'done', response_json = ?, driver_token = NULL, driver_until_ms = NULL, error_code = NULL, error_msg = NULL, last_error = NULL, updated_at_ms = ?
		 WHERE user_id = ? AND idempotency_key = ? AND driver_token = ? AND state = 'running'`,
		responseJSON, nowMs, userID, key, token)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

func (s *Service) failForkOp(ctx context.Context, userID, key, token string, code int, msg, step string, nowMs int64) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE fork_operations
		 SET state = 'failed', error_code = ?, error_msg = ?, last_error = ?, driver_token = NULL, driver_until_ms = NULL, updated_at_ms = ?
		 WHERE user_id = ? AND idempotency_key = ? AND driver_token = ? AND state = 'running'`,
		code, msg, msg, nowMs, userID, key, token)
	return err
}

func (s *Service) releaseForkDriver(ctx context.Context, userID, key, token string) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE fork_operations
		 SET driver_token = NULL, driver_until_ms = NULL, updated_at_ms = ?
		 WHERE user_id = ? AND idempotency_key = ? AND driver_token = ?`,
		s.nowMs(), userID, key, token)
	return err
}

func (s *Service) scanPendingForkOps(ctx context.Context) ([]forkOp, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT `+forkColumns+` FROM fork_operations WHERE state NOT IN ('done', 'failed') ORDER BY created_at_ms ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []forkOp
	for rows.Next() {
		f, err := scanForkOp(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, rows.Err()
}
