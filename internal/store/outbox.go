package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/uptrace/bun"
)

// Outbox delivery states (docs/PLAN.md §22.17(D)).
const (
	OutboxStatePending           = "pending"
	OutboxStateDispatching       = "dispatching"
	OutboxStateWithdrawRequested = "withdraw_requested"
	OutboxStateWithdrawn         = "withdrawn"
	OutboxStateSubmitted         = "submitted"
	OutboxStateExpiredToDraft    = "expired_to_draft"
	OutboxStateFailed            = "failed"
)

// ErrOutboxNotFound is returned when an outbox prompt row does not exist.
var ErrOutboxNotFound = errors.New("store: outbox prompt not found")

const outboxColumns = `prompt_id, upstream_prompt_id, session_id, agent_id, user_id, draft_id,
	delivery_seq, delivery_state, attachments_ready, body_json, body_rev, attempt_count,
	intent_ttl_ms, first_attempt_upstream_server_id, accepted_as, last_error_code,
	created_at_ms, updated_at_ms`

// OutboxPrompt mirrors one outbox_prompts row.
type OutboxPrompt struct {
	PromptID                     string
	UpstreamPromptID             string
	SessionID                    string
	AgentID                      string
	UserID                       string
	DraftID                      *string
	DeliverySeq                  int64
	DeliveryState                string
	AttachmentsReady             bool
	BodyJSON                     string
	BodyRev                      int64
	AttemptCount                 int64
	IntentTTLMs                  int64
	FirstAttemptUpstreamServerID *string
	AcceptedAs                   *string
	LastErrorCode                *int
	CreatedAtMs                  int64
	UpdatedAtMs                  int64
}

// NewOutboxPrompt is the input for InsertOutboxTx. DeliverySeq, DeliveryState,
// BodyRev and AttemptCount are assigned by the store.
type NewOutboxPrompt struct {
	PromptID                     string
	UpstreamPromptID             string
	SessionID                    string
	AgentID                      string
	UserID                       string
	DraftID                      *string
	AttachmentsReady             bool
	BodyJSON                     string
	IntentTTLMs                  int64
	FirstAttemptUpstreamServerID *string
	CreatedAtMs                  int64
	UpdatedAtMs                  int64
}

func scanOutboxPrompt(scanner interface{ Scan(dest ...any) error }) (*OutboxPrompt, error) {
	var p OutboxPrompt
	var draftID, firstServer, acceptedAs sql.NullString
	var lastErr sql.NullInt64
	if err := scanner.Scan(
		&p.PromptID,
		&p.UpstreamPromptID,
		&p.SessionID,
		&p.AgentID,
		&p.UserID,
		&draftID,
		&p.DeliverySeq,
		&p.DeliveryState,
		&p.AttachmentsReady,
		&p.BodyJSON,
		&p.BodyRev,
		&p.AttemptCount,
		&p.IntentTTLMs,
		&firstServer,
		&acceptedAs,
		&lastErr,
		&p.CreatedAtMs,
		&p.UpdatedAtMs,
	); err != nil {
		return nil, err
	}
	if draftID.Valid {
		v := draftID.String
		p.DraftID = &v
	}
	if firstServer.Valid {
		v := firstServer.String
		p.FirstAttemptUpstreamServerID = &v
	}
	if acceptedAs.Valid {
		v := acceptedAs.String
		p.AcceptedAs = &v
	}
	if lastErr.Valid {
		v := int(lastErr.Int64)
		p.LastErrorCode = &v
	}
	return &p, nil
}

func nullableStringArg(v *string) any {
	if v == nil {
		return nil
	}
	return *v
}

// InsertOutboxTx inserts a pending outbox prompt inside tx, assigning the next
// per-(session_id, agent_id) delivery_seq = COALESCE(MAX(delivery_seq),0)+1.
// body_rev starts at 1 and attempt_count at 0.
func InsertOutboxTx(ctx context.Context, tx bun.Tx, in NewOutboxPrompt) (*OutboxPrompt, error) {
	if in.PromptID == "" || in.SessionID == "" || in.AgentID == "" || in.UserID == "" {
		return nil, errors.New("store: prompt_id, session_id, agent_id and user_id are required")
	}
	upstreamID := in.UpstreamPromptID
	if upstreamID == "" {
		upstreamID = in.PromptID
	}
	createdAt := in.CreatedAtMs
	updatedAt := in.UpdatedAtMs
	if createdAt <= 0 {
		createdAt = time.Now().UnixMilli()
	}
	if updatedAt <= 0 {
		updatedAt = createdAt
	}
	var seq int64
	if err := tx.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(delivery_seq), 0) + 1 FROM outbox_prompts WHERE session_id = ? AND agent_id = ?`,
		in.SessionID, in.AgentID).Scan(&seq); err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO outbox_prompts (
		     prompt_id, upstream_prompt_id, session_id, agent_id, user_id, draft_id,
		     delivery_seq, delivery_state, attachments_ready, body_json, body_rev, attempt_count,
		     intent_ttl_ms, first_attempt_upstream_server_id, accepted_as, last_error_code,
		     created_at_ms, updated_at_ms
		 ) VALUES (?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?, 1, 0, ?, ?, NULL, NULL, ?, ?)`,
		in.PromptID, upstreamID, in.SessionID, in.AgentID, in.UserID, nullableStringArg(in.DraftID),
		seq, in.AttachmentsReady, in.BodyJSON, in.IntentTTLMs,
		nullableStringArg(in.FirstAttemptUpstreamServerID), createdAt, updatedAt); err != nil {
		return nil, err
	}
	return GetOutbox(ctx, tx, in.PromptID)
}

// GetOutbox fetches one outbox prompt by prompt_id.
func GetOutbox(ctx context.Context, db bun.IDB, promptID string) (*OutboxPrompt, error) {
	row := db.QueryRowContext(ctx,
		`SELECT `+outboxColumns+` FROM outbox_prompts WHERE prompt_id = ?`, promptID)
	p, err := scanOutboxPrompt(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: %s", ErrOutboxNotFound, promptID)
	}
	if err != nil {
		return nil, err
	}
	return p, nil
}

// SetOutboxStateCAS performs an optimistic state transition. It returns true
// only when the row was in fromState and has been updated to toState.
func SetOutboxStateCAS(ctx context.Context, db bun.IDB, promptID, fromState, toState string, nowMs int64) (bool, error) {
	res, err := db.ExecContext(ctx,
		`UPDATE outbox_prompts SET delivery_state = ?, updated_at_ms = ? WHERE prompt_id = ? AND delivery_state = ?`,
		toState, nowMs, promptID, fromState)
	if err != nil {
		return false, err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return affected > 0, nil
}

// WithdrawResult is the outcome of RequestWithdraw.
type WithdrawResult struct {
	State   string
	Changed bool
}

// RequestWithdraw applies the user-cancellation rules: pending -> withdrawn,
// dispatching -> withdraw_requested, terminal/withdraw_requested unchanged.
func RequestWithdraw(ctx context.Context, tx bun.Tx, promptID string, nowMs int64) (WithdrawResult, error) {
	var state string
	err := tx.QueryRowContext(ctx,
		`SELECT delivery_state FROM outbox_prompts WHERE prompt_id = ?`, promptID).Scan(&state)
	if errors.Is(err, sql.ErrNoRows) {
		return WithdrawResult{}, fmt.Errorf("%w: %s", ErrOutboxNotFound, promptID)
	}
	if err != nil {
		return WithdrawResult{}, err
	}
	switch state {
	case OutboxStatePending:
		changed, err := SetOutboxStateCAS(ctx, tx, promptID, OutboxStatePending, OutboxStateWithdrawn, nowMs)
		if err != nil {
			return WithdrawResult{}, err
		}
		if changed {
			return WithdrawResult{State: OutboxStateWithdrawn, Changed: true}, nil
		}
	case OutboxStateDispatching:
		changed, err := SetOutboxStateCAS(ctx, tx, promptID, OutboxStateDispatching, OutboxStateWithdrawRequested, nowMs)
		if err != nil {
			return WithdrawResult{}, err
		}
		if changed {
			return WithdrawResult{State: OutboxStateWithdrawRequested, Changed: true}, nil
		}
	case OutboxStateWithdrawRequested, OutboxStateWithdrawn, OutboxStateSubmitted, OutboxStateExpiredToDraft, OutboxStateFailed:
		return WithdrawResult{State: state, Changed: false}, nil
	default:
		return WithdrawResult{}, fmt.Errorf("store: unknown outbox delivery_state %q", state)
	}
	var latest string
	if err := tx.QueryRowContext(ctx,
		`SELECT delivery_state FROM outbox_prompts WHERE prompt_id = ?`, promptID).Scan(&latest); err != nil {
		return WithdrawResult{}, err
	}
	return WithdrawResult{State: latest, Changed: false}, nil
}

// ExpireDueOutbox finds pending rows past their intent TTL (created_at_ms +
// intent_ttl_ms <= nowMs) and CAS-transitions them to expired_to_draft. The
// returned rows are the ones actually expired; callers perform CRDT draft
// compensation outside the transaction.
func ExpireDueOutbox(ctx context.Context, tx bun.Tx, nowMs int64) ([]OutboxPrompt, error) {
	rows, err := tx.QueryContext(ctx,
		`SELECT `+outboxColumns+` FROM outbox_prompts
		 WHERE delivery_state = 'pending' AND created_at_ms + intent_ttl_ms <= ?
		 ORDER BY delivery_seq ASC`, nowMs)
	if err != nil {
		return nil, err
	}
	var candidates []*OutboxPrompt
	for rows.Next() {
		p, err := scanOutboxPrompt(rows)
		if err != nil {
			_ = rows.Close()
			return nil, err
		}
		candidates = append(candidates, p)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	expired := make([]OutboxPrompt, 0, len(candidates))
	for _, p := range candidates {
		changed, err := SetOutboxStateCAS(ctx, tx, p.PromptID, OutboxStatePending, OutboxStateExpiredToDraft, nowMs)
		if err != nil {
			return nil, err
		}
		if !changed {
			continue
		}
		p.DeliveryState = OutboxStateExpiredToDraft
		p.UpdatedAtMs = nowMs
		expired = append(expired, *p)
	}
	return expired, nil
}
