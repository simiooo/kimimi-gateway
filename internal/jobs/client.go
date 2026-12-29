package jobs

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverdatabasesql"
	"github.com/riverqueue/river/riverdriver/riversqlite"
	storepkg "github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/uptrace/bun"
)

// DefaultQueueConfigs returns the per-queue worker quotas from §17.4:
// cross-session prompt delivery concurrency is bounded per queue while each
// (session_id, agent_id) lane stays single-in-flight.
func DefaultQueueConfigs() map[string]river.QueueConfig {
	return map[string]river.QueueConfig{
		QueuePromptDelivery: {MaxWorkers: 32},
		QueueAttachment:     {MaxWorkers: 8},
		QueueSessionOps:     {MaxWorkers: 8},
		QueueMaintenance:    {MaxWorkers: 2},
	}
}

// DefaultRiverConfig builds a River config with the standard queues and
// soft-stop timeout. Callers should set Workers.
func DefaultRiverConfig(workers *river.Workers) *river.Config {
	return &river.Config{
		Queues:          DefaultQueueConfigs(),
		Workers:         workers,
		SoftStopTimeout: 10 * time.Second,
	}
}

// NewRiverClient constructs the typed *river.Client[*sql.Tx] shared by SQLite
// (riversqlite) and Postgres (riverdatabasesql, which shares *sql.Tx with Bun).
func NewRiverClient(driverName string, sqldb *sql.DB, cfg *river.Config) (*river.Client[*sql.Tx], error) {
	if sqldb == nil {
		return nil, errors.New("jobs: nil sql db")
	}
	if cfg == nil {
		cfg = &river.Config{}
	}
	switch strings.ToLower(strings.TrimSpace(driverName)) {
	case "", "sqlite":
		return river.NewClient(riversqlite.New(sqldb), cfg)
	case "postgres":
		return river.NewClient(riverdatabasesql.New(sqldb), cfg)
	default:
		return nil, fmt.Errorf("jobs: unsupported river driver %q", driverName)
	}
}

// StopAndWait gracefully stops a River client and waits for Stopped() to close
// (or ctx to expire). It must be called before closing the database pool.
func StopAndWait(ctx context.Context, client *river.Client[*sql.Tx]) error {
	if client == nil {
		return nil
	}
	stopDone := make(chan error, 1)
	go func() {
		stopDone <- client.Stop(ctx)
	}()
	select {
	case err := <-stopDone:
		if err != nil {
			return err
		}
		stopped := client.Stopped()
		if stopped == nil {
			return nil
		}
		select {
		case <-stopped:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	case <-ctx.Done():
		return ctx.Err()
	}
}

// DeliveryOutcome is the business result returned by a PromptDeliverer after
// attempting the upstream PUT.
type DeliveryOutcome string

const (
	DeliveryOutcomeSubmitted      DeliveryOutcome = "submitted"
	DeliveryOutcomeWithdrawn      DeliveryOutcome = "withdrawn"
	DeliveryOutcomeExpiredToDraft DeliveryOutcome = "expired_to_draft"
	DeliveryOutcomeFailed         DeliveryOutcome = "failed"
	DeliveryOutcomeRetry          DeliveryOutcome = "retry"
)

// PromptDeliverResult is returned by PromptDeliverer.DeliverPrompt.
type PromptDeliverResult struct {
	Outcome DeliveryOutcome
}

// PromptDeliverer decouples River scheduling from the upstream HTTP PUT. The
// callback performs network I/O outside any DB transaction and reports the
// resulting business state; PromptDeliveryWorker then records it and advances
// the delivery lane in one short transaction.
type PromptDeliverer interface {
	DeliverPrompt(ctx context.Context, promptID string) (PromptDeliverResult, error)
}

// ErrDeliveryRetry signals River to retry a job without changing outbox state.
var ErrDeliveryRetry = errors.New("jobs: prompt delivery requested retry")

// PromptDeliveryWorker implements river.Worker[PromptDeliveryArgs].
type PromptDeliveryWorker struct {
	river.WorkerDefaults[PromptDeliveryArgs]

	DB          *bun.DB
	RiverClient *river.Client[*sql.Tx]
	Deliverer   PromptDeliverer
}

var _ river.Worker[PromptDeliveryArgs] = (*PromptDeliveryWorker)(nil)

// NextRetry customizes prompt delivery backoff (2s/5s/15s/30s).
func (w *PromptDeliveryWorker) NextRetry(job *river.Job[PromptDeliveryArgs]) time.Time {
	schedule := []time.Duration{2 * time.Second, 5 * time.Second, 15 * time.Second, 30 * time.Second}
	idx := job.Attempt - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(schedule) {
		idx = len(schedule) - 1
	}
	return time.Now().Add(schedule[idx])
}

// Work invokes the PromptDeliverer outside a transaction, then persists the
// terminal outcome and advances the lane in a single Bun transaction.
func (w *PromptDeliveryWorker) Work(ctx context.Context, job *river.Job[PromptDeliveryArgs]) error {
	if w == nil || w.DB == nil || w.RiverClient == nil {
		return errors.New("jobs: prompt delivery worker not configured")
	}
	if w.Deliverer == nil {
		return errors.New("jobs: prompt deliverer is nil")
	}
	promptID := job.Args.PromptID
	result, err := w.Deliverer.DeliverPrompt(ctx, promptID)
	if err != nil {
		return err
	}
	switch result.Outcome {
	case DeliveryOutcomeSubmitted, DeliveryOutcomeWithdrawn, DeliveryOutcomeExpiredToDraft, DeliveryOutcomeFailed:
		targetState := string(result.Outcome)
		nowMs := time.Now().UnixMilli()
		return w.DB.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
			var sessionID, agentID, currentState string
			err := tx.QueryRowContext(ctx,
				`SELECT session_id, agent_id, delivery_state FROM outbox_prompts WHERE prompt_id = ?`,
				promptID).Scan(&sessionID, &agentID, &currentState)
			if errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("%w: %s", storepkg.ErrOutboxNotFound, promptID)
			}
			if err != nil {
				return err
			}
			if !isTerminalDeliveryState(currentState) {
				changed, err := storepkg.SetOutboxStateCAS(ctx, tx, promptID, currentState, targetState, nowMs)
				if err != nil {
					return err
				}
				if !changed {
					var latest string
					if err := tx.QueryRowContext(ctx,
						`SELECT delivery_state FROM outbox_prompts WHERE prompt_id = ?`, promptID).Scan(&latest); err != nil {
						return err
					}
					if !isTerminalDeliveryState(latest) {
						return fmt.Errorf("jobs: outbox %s state changed concurrently (%s -> %s)", promptID, currentState, targetState)
					}
				}
			}
			return AdvanceLaneTx(ctx, tx, w.RiverClient, sessionID, agentID)
		})
	case DeliveryOutcomeRetry:
		return ErrDeliveryRetry
	case "":
		return errors.New("jobs: deliverer returned empty outcome")
	default:
		return fmt.Errorf("jobs: unknown delivery outcome %q", result.Outcome)
	}
}
