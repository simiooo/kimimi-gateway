package delivery

import (
	"context"
	"errors"
	"fmt"

	"github.com/simiooo/kimimi-gateway/internal/jobs"
	"github.com/simiooo/kimimi-gateway/internal/store"
)

// CancelResult is the outcome of RequestCancel.
type CancelResult struct {
	PromptID     string
	State        string
	Changed      bool
	LateDelivery bool
}

// RequestCancel applies the §21.2 cancellation matrix for a single outbox row:
//   - pending -> withdrawn (guaranteed never sent upstream) + draft compensation
//   - dispatching -> withdraw_requested, then reconcile + best-effort :abort
//   - withdraw_requested -> converge via reconcile/abort
//   - terminal states are left unchanged
func (o *Orchestrator) RequestCancel(ctx context.Context, promptID string) (CancelResult, error) {
	if o == nil || o.db == nil {
		return CancelResult{}, errors.New("delivery: orchestrator is not configured")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	for i := 0; i < 4; i++ {
		row, err := store.GetOutbox(ctx, o.db, promptID)
		if err != nil {
			if errors.Is(err, store.ErrOutboxNotFound) {
				return CancelResult{PromptID: promptID}, fmt.Errorf("%w: %s", store.ErrOutboxNotFound, promptID)
			}
			return CancelResult{}, err
		}
		nowMs := o.cfg.NowMs()
		switch row.DeliveryState {
		case store.OutboxStatePending:
			claimed, err := o.claimTransition(ctx, promptID,
				[]string{store.OutboxStatePending}, store.OutboxStateWithdrawn, nil, nil, nowMs)
			if err != nil {
				return CancelResult{}, err
			}
			if !claimed {
				continue
			}
			snap := *row
			snap.DeliveryState = store.OutboxStateWithdrawn
			snap.UpdatedAtMs = nowMs
			o.compensate(ctx, &snap, CompensateReasonWithdrawn)
			o.publish(ctx, o.makeEvent(&snap, EventStateWithdrawn, "", row.AttemptCount, 0, ""))
			return CancelResult{PromptID: promptID, State: store.OutboxStateWithdrawn, Changed: true}, nil

		case store.OutboxStateDispatching:
			claimed, err := o.claimTransition(ctx, promptID,
				[]string{store.OutboxStateDispatching}, store.OutboxStateWithdrawRequested, nil, nil, nowMs)
			if err != nil {
				return CancelResult{}, err
			}
			if !claimed {
				continue
			}
			snap := *row
			snap.DeliveryState = store.OutboxStateWithdrawRequested
			snap.UpdatedAtMs = nowMs
			o.publish(ctx, o.makeEvent(&snap, EventStateWithdrawRequested, "", row.AttemptCount, 0, ""))
			cres, cerr := o.convergeWithdrawRequested(ctx, &snap, false)
			if cerr != nil {
				o.logger.WarnContext(ctx, "delivery: converge during cancel failed",
					"prompt_id", promptID, "error", cerr)
				return CancelResult{PromptID: promptID, State: store.OutboxStateWithdrawRequested, Changed: true}, nil
			}
			switch cres.State {
			case store.OutboxStateWithdrawn:
				return CancelResult{PromptID: promptID, State: store.OutboxStateWithdrawn, Changed: true}, nil
			case store.OutboxStateSubmitted:
				return CancelResult{PromptID: promptID, State: store.OutboxStateSubmitted, Changed: true, LateDelivery: true}, nil
			case store.OutboxStateFailed, store.OutboxStateExpiredToDraft:
				return CancelResult{PromptID: promptID, State: cres.State, Changed: true}, nil
			default:
				return CancelResult{PromptID: promptID, State: store.OutboxStateWithdrawRequested, Changed: true}, nil
			}

		case store.OutboxStateWithdrawRequested:
			cres, cerr := o.convergeWithdrawRequested(ctx, row, false)
			if cerr != nil {
				o.logger.WarnContext(ctx, "delivery: converge during cancel failed",
					"prompt_id", promptID, "error", cerr)
				return CancelResult{PromptID: promptID, State: row.DeliveryState, Changed: false}, nil
			}
			switch cres.State {
			case store.OutboxStateWithdrawn:
				return CancelResult{PromptID: promptID, State: store.OutboxStateWithdrawn, Changed: true}, nil
			case store.OutboxStateSubmitted:
				return CancelResult{PromptID: promptID, State: store.OutboxStateSubmitted, Changed: true, LateDelivery: true}, nil
			default:
				return CancelResult{PromptID: promptID, State: row.DeliveryState, Changed: false}, nil
			}

		default:
			return CancelResult{PromptID: promptID, State: row.DeliveryState, Changed: false}, nil
		}
	}
	latest, err := store.GetOutbox(ctx, o.db, promptID)
	if err != nil {
		if errors.Is(err, store.ErrOutboxNotFound) {
			return CancelResult{PromptID: promptID}, fmt.Errorf("%w: %s", store.ErrOutboxNotFound, promptID)
		}
		return CancelResult{}, err
	}
	return CancelResult{PromptID: promptID, State: latest.DeliveryState}, nil
}

// SweepExpiredIntents finds pending outbox rows past their intent TTL and
// CAS-transitions them to expired_to_draft, invoking draft compensation exactly
// once per row. It returns the number of rows expired by this call.
func (o *Orchestrator) SweepExpiredIntents(ctx context.Context, batchLimit int) (int, error) {
	if o == nil || o.db == nil {
		return 0, errors.New("delivery: orchestrator is not configured")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if batchLimit <= 0 {
		batchLimit = 100
	}
	nowMs := o.cfg.NowMs()
	rows, err := o.db.QueryContext(ctx,
		`SELECT prompt_id FROM outbox_prompts
		 WHERE delivery_state = 'pending'
		   AND (CASE WHEN intent_ttl_ms > 0 THEN created_at_ms + intent_ttl_ms
		             ELSE created_at_ms + ? END) <= ?
		 ORDER BY delivery_seq ASC
		 LIMIT ?`,
		o.cfg.IntentTTLDefaultMs, nowMs, batchLimit)
	if err != nil {
		return 0, err
	}
	var ids []string
	for rows.Next() {
		var id string
		if scanErr := rows.Scan(&id); scanErr != nil {
			_ = rows.Close()
			return 0, scanErr
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return 0, err
	}
	if err := rows.Close(); err != nil {
		return 0, err
	}

	processed := 0
	for _, id := range ids {
		row, gerr := store.GetOutbox(ctx, o.db, id)
		if gerr != nil {
			if errors.Is(gerr, store.ErrOutboxNotFound) {
				continue
			}
			return processed, gerr
		}
		if row.DeliveryState != store.OutboxStatePending {
			continue
		}
		if !o.isExpired(row, nowMs) {
			continue
		}
		claimed, cerr := o.claimTransition(ctx, id,
			[]string{store.OutboxStatePending}, store.OutboxStateExpiredToDraft, nil, nil, nowMs)
		if cerr != nil {
			return processed, cerr
		}
		if !claimed {
			continue
		}
		snap := *row
		snap.DeliveryState = store.OutboxStateExpiredToDraft
		snap.UpdatedAtMs = nowMs
		o.compensate(ctx, &snap, CompensateReasonExpiredToDraft)
		o.publish(ctx, o.makeEvent(&snap, EventStateExpiredToDraft, "", row.AttemptCount, 0, ""))
		processed++
	}
	return processed, nil
}

// Compile-time assertion that the orchestrator satisfies the jobs contract.
var _ jobs.PromptDeliverer = (*Orchestrator)(nil)
