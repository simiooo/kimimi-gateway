package jobs

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/riverqueue/river"
	"github.com/uptrace/bun"
)

func isActiveDeliveryState(state string) bool {
	return state == "pending" || state == "dispatching" || state == "withdraw_requested"
}

func isTerminalDeliveryState(state string) bool {
	return state == "withdrawn" || state == "submitted" || state == "expired_to_draft" || state == "failed"
}

func isActiveRiverState(state string) bool {
	return state == "available" || state == "pending" || state == "running" || state == "retryable" || state == "scheduled"
}

// AdvanceLaneTx advances the single-in-flight delivery lane for
// (sessionID, agentID). It MUST be called inside the Bun write transaction tx;
// never use non-transactional db handles inside tx (single-connection SQLite
// pool self-deadlock rule). See docs/PLAN.md §22.17(E).
func AdvanceLaneTx(ctx context.Context, tx bun.Tx, riverClient *river.Client[*sql.Tx], sessionID, agentID string) error {
	if riverClient == nil {
		return errors.New("jobs: nil river client")
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO delivery_lanes (session_id, agent_id, active_prompt_id, active_river_job_id) VALUES (?, ?, NULL, NULL)
		 ON CONFLICT (session_id, agent_id) DO NOTHING`, sessionID, agentID); err != nil {
		return err
	}
	var activePrompt sql.NullString
	var activeJobID sql.NullInt64
	if err := tx.QueryRowContext(ctx,
		`SELECT active_prompt_id, active_river_job_id FROM delivery_lanes WHERE session_id = ? AND agent_id = ?`,
		sessionID, agentID).Scan(&activePrompt, &activeJobID); err != nil {
		return err
	}
	if activePrompt.Valid && activePrompt.String != "" {
		var state string
		err := tx.QueryRowContext(ctx,
			`SELECT delivery_state FROM outbox_prompts WHERE prompt_id = ?`, activePrompt.String).Scan(&state)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		outboxActive := err == nil && isActiveDeliveryState(state)
		if outboxActive {
			jobActive := false
			if activeJobID.Valid {
				var riverState string
				jobErr := tx.QueryRowContext(ctx,
					`SELECT state FROM river_job WHERE id = ?`, activeJobID.Int64).Scan(&riverState)
				if jobErr != nil && !errors.Is(jobErr, sql.ErrNoRows) {
					return jobErr
				}
				if jobErr == nil && isActiveRiverState(riverState) {
					jobActive = true
				}
			}
			if jobActive {
				return nil // previous delivery is genuinely in flight; keep waiting
			}
		}
	}
	// Self-heal orphaned dispatching rows (outbox still dispatching but the
	// tracked River job is missing/terminal, or the lane row was lost). Unique
	// insertion below guarantees no duplicate active River job is created.
	if _, err := tx.ExecContext(ctx,
		`UPDATE outbox_prompts SET delivery_state = 'pending', updated_at_ms = ?
		 WHERE session_id = ? AND agent_id = ? AND delivery_state = 'dispatching'`,
		time.Now().UnixMilli(), sessionID, agentID); err != nil {
		return err
	}
	var cand string
	var ready bool
	err := tx.QueryRowContext(ctx,
		`SELECT prompt_id, attachments_ready FROM outbox_prompts
		 WHERE session_id = ? AND agent_id = ? AND delivery_state = 'pending'
		 ORDER BY delivery_seq ASC LIMIT 1`, sessionID, agentID).Scan(&cand, &ready)
	if errors.Is(err, sql.ErrNoRows) {
		_, err = tx.ExecContext(ctx,
			`UPDATE delivery_lanes SET active_prompt_id = NULL, active_river_job_id = NULL WHERE session_id = ? AND agent_id = ?`,
			sessionID, agentID)
		return err
	}
	if err != nil {
		return err
	}
	if !ready {
		// Strict head-of-line ordering: head waits for attachment transfer. Keep
		// the lane idle until an attachment-complete event wakes it again.
		_, err = tx.ExecContext(ctx,
			`UPDATE delivery_lanes SET active_prompt_id = NULL, active_river_job_id = NULL WHERE session_id = ? AND agent_id = ?`,
			sessionID, agentID)
		return err
	}
	res, err := InsertPromptDeliveryRiverTx(ctx, riverClient, tx.Tx, cand)
	if err != nil {
		return err
	}
	if res == nil || res.Job == nil {
		return errors.New("jobs: river insert returned nil job")
	}
	if res.UniqueSkippedAsDuplicate {
		// res.Job.ID is the pre-existing active job's ID. Args only carry
		// prompt_id, so that job belongs to cand; keep the lane pointer aligned
		// with the job we are actually chaining.
		slog.Default().WarnContext(ctx, "prompt delivery lane insert deduplicated",
			"session_id", sessionID,
			"agent_id", agentID,
			"prompt_id", cand,
			"previous_active_prompt_id", activePrompt.String,
			"river_job_id", res.Job.ID,
		)
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE delivery_lanes SET active_prompt_id = ?, active_river_job_id = ? WHERE session_id = ? AND agent_id = ?`,
		cand, res.Job.ID, sessionID, agentID); err != nil {
		return err
	}
	return nil
}

// RecoverAllLanes scans every lane with a non-terminal outbox row and advances
// it once. It is intended to run after migrations and before/around
// riverClient.Start to heal orphaned lanes after a crash or external job
// cancellation.
func RecoverAllLanes(ctx context.Context, bunDB *bun.DB, riverClient *river.Client[*sql.Tx]) error {
	if bunDB == nil {
		return errors.New("jobs: nil bun db")
	}
	if riverClient == nil {
		return errors.New("jobs: nil river client")
	}
	rows, err := bunDB.QueryContext(ctx,
		`SELECT DISTINCT session_id, agent_id FROM outbox_prompts
		 WHERE delivery_state IN ('pending', 'dispatching', 'withdraw_requested')
		 ORDER BY session_id ASC, agent_id ASC`)
	if err != nil {
		return err
	}
	type laneKey struct {
		sessionID string
		agentID   string
	}
	var keys []laneKey
	for rows.Next() {
		var k laneKey
		if err := rows.Scan(&k.sessionID, &k.agentID); err != nil {
			_ = rows.Close()
			return err
		}
		keys = append(keys, k)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for _, k := range keys {
		if err := bunDB.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
			return AdvanceLaneTx(ctx, tx, riverClient, k.sessionID, k.agentID)
		}); err != nil {
			return fmt.Errorf("jobs: recover lane %s/%s: %w", k.sessionID, k.agentID, err)
		}
	}
	return nil
}
