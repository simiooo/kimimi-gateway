package jobs

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	storepkg "github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/stretchr/testify/require"
	"github.com/uptrace/bun"
)

func newTestStore(t *testing.T) *storepkg.Store {
	t.Helper()
	ctx := context.Background()
	st, err := storepkg.Open(ctx, storepkg.Config{Driver: "sqlite", DataDir: t.TempDir()})
	require.NoError(t, err)
	require.NoError(t, storepkg.RunMigrations(ctx, st))
	t.Cleanup(func() {
		require.NoError(t, st.Close())
	})
	return st
}

func waitFor(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func insertOutbox(t *testing.T, st *storepkg.Store, promptID, sessionID, agentID string, ready bool) {
	t.Helper()
	ctx := context.Background()
	err := st.Bun().RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		_, err := storepkg.InsertOutboxTx(ctx, tx, storepkg.NewOutboxPrompt{
			PromptID:         promptID,
			SessionID:        sessionID,
			AgentID:          agentID,
			UserID:           "user-1",
			AttachmentsReady: ready,
			BodyJSON:         `{"prompt_id":"` + promptID + `"}`,
			IntentTTLMs:      60000,
			CreatedAtMs:      1000,
			UpdatedAtMs:      1000,
		})
		return err
	})
	require.NoError(t, err)
}

func advanceLane(t *testing.T, st *storepkg.Store, client *river.Client[*sql.Tx], sessionID, agentID string) {
	t.Helper()
	ctx := context.Background()
	err := st.Bun().RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		return AdvanceLaneTx(ctx, tx, client, sessionID, agentID)
	})
	require.NoError(t, err)
}

type laneRow struct {
	activePrompt sql.NullString
	activeJobID  sql.NullInt64
}

func getLane(t *testing.T, st *storepkg.Store, sessionID, agentID string) laneRow {
	t.Helper()
	var row laneRow
	err := st.SQLDB().QueryRowContext(context.Background(),
		`SELECT active_prompt_id, active_river_job_id FROM delivery_lanes WHERE session_id = ? AND agent_id = ?`,
		sessionID, agentID).Scan(&row.activePrompt, &row.activeJobID)
	if errors.Is(err, sql.ErrNoRows) {
		return laneRow{}
	}
	require.NoError(t, err)
	return row
}

func riverPromptIDs(t *testing.T, st *storepkg.Store) []string {
	t.Helper()
	rows, err := st.SQLDB().QueryContext(context.Background(),
		`SELECT json(args) FROM river_job WHERE kind = ? ORDER BY id ASC`, PromptDeliveryArgs{PromptID: "x"}.Kind())
	require.NoError(t, err)
	defer rows.Close()
	var out []string
	for rows.Next() {
		var raw string
		require.NoError(t, rows.Scan(&raw))
		var args PromptDeliveryArgs
		require.NoError(t, json.Unmarshal([]byte(raw), &args))
		out = append(out, args.PromptID)
	}
	require.NoError(t, rows.Err())
	return out
}

func getRiverJobState(t *testing.T, st *storepkg.Store, jobID int64) string {
	t.Helper()
	var state string
	require.NoError(t, st.SQLDB().QueryRowContext(context.Background(),
		`SELECT state FROM river_job WHERE id = ?`, jobID).Scan(&state))
	return state
}

func getOutboxState(t *testing.T, st *storepkg.Store, promptID string) string {
	t.Helper()
	p, err := storepkg.GetOutbox(context.Background(), st.Bun(), promptID)
	require.NoError(t, err)
	return p.DeliveryState
}

func workingRiverConfig(workers *river.Workers) *river.Config {
	cfg := DefaultRiverConfig(workers)
	cfg.FetchCooldown = 5 * time.Millisecond
	cfg.FetchPollInterval = 25 * time.Millisecond
	cfg.SoftStopTimeout = 2 * time.Second
	return cfg
}

func startRiverClient(t *testing.T, client *river.Client[*sql.Tx]) {
	t.Helper()
	require.NoError(t, client.Start(context.Background()))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, StopAndWait(ctx, client))
	})
}

type fakeDeliverer struct {
	mu       sync.Mutex
	outcomes map[string]DeliveryOutcome
	gates    map[string]chan struct{}
	calls    map[string]int
	entered  chan string
}

func newFakeDeliverer(outcomes map[string]DeliveryOutcome, gated map[string]chan struct{}) *fakeDeliverer {
	return &fakeDeliverer{
		outcomes: outcomes,
		gates:    gated,
		calls:    make(map[string]int),
		entered:  make(chan string, 64),
	}
}

func (f *fakeDeliverer) DeliverPrompt(ctx context.Context, promptID string) (PromptDeliverResult, error) {
	f.mu.Lock()
	f.calls[promptID]++
	outcome := f.outcomes[promptID]
	gate := f.gates[promptID]
	f.mu.Unlock()

	select {
	case f.entered <- promptID:
	default:
	}
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return PromptDeliverResult{}, ctx.Err()
		}
	}
	return PromptDeliverResult{Outcome: outcome}, nil
}

func (f *fakeDeliverer) callCount(promptID string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[promptID]
}

func waitEntered(t *testing.T, ch <-chan string, want string) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case got := <-ch:
			if got == want {
				return
			}
		case <-deadline:
			t.Fatalf("timed out waiting for deliverer to enter %s", want)
		}
	}
}

func TestAdvanceLaneChain(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	const sessionID = "sess-lane"
	const agentID = "main"

	insertOutbox(t, st, "p1", sessionID, agentID, true)
	insertOutbox(t, st, "p2", sessionID, agentID, false)
	insertOutbox(t, st, "p3", sessionID, agentID, true)
	insertOutbox(t, st, "p4", sessionID, agentID, true)

	p2Gate := make(chan struct{})
	deliverer := newFakeDeliverer(map[string]DeliveryOutcome{
		"p1": DeliveryOutcomeSubmitted,
		"p2": DeliveryOutcomeWithdrawn,
		"p3": DeliveryOutcomeFailed,
		"p4": DeliveryOutcomeSubmitted,
	}, map[string]chan struct{}{"p2": p2Gate})
	worker := &PromptDeliveryWorker{DB: st.Bun(), Deliverer: deliverer}
	workers := river.NewWorkers()
	river.AddWorker(workers, worker)
	client, err := NewRiverClient("sqlite", st.SQLDB(), workingRiverConfig(workers))
	require.NoError(t, err)
	worker.RiverClient = client

	// Initial advance: only p1 is enqueued even though p3/p4 are ready.
	advanceLane(t, st, client, sessionID, agentID)
	require.Equal(t, []string{"p1"}, riverPromptIDs(t, st))
	lane := getLane(t, st, sessionID, agentID)
	require.True(t, lane.activePrompt.Valid)
	require.Equal(t, "p1", lane.activePrompt.String)
	require.True(t, lane.activeJobID.Valid)

	startRiverClient(t, client)

	// p1 completes; p2 (head) is not attachment-ready, so the lane idles and
	// p3 MUST NOT jump the queue.
	waitFor(t, 5*time.Second, "p1 submitted and lane idle", func() bool {
		if getOutboxState(t, st, "p1") != storepkg.OutboxStateSubmitted {
			return false
		}
		lane = getLane(t, st, sessionID, agentID)
		return !lane.activePrompt.Valid && !lane.activeJobID.Valid
	})
	require.Equal(t, []string{"p1"}, riverPromptIDs(t, st))
	require.Equal(t, storepkg.OutboxStatePending, getOutboxState(t, st, "p2"))
	require.Equal(t, storepkg.OutboxStatePending, getOutboxState(t, st, "p3"))

	// Attachment transfer completes for p2: wake the lane and enqueue exactly p2.
	_, err = st.SQLDB().ExecContext(ctx, `UPDATE outbox_prompts SET attachments_ready = ?, updated_at_ms = ? WHERE prompt_id = ?`, true, 2000, "p2")
	require.NoError(t, err)
	advanceLane(t, st, client, sessionID, agentID)
	require.Equal(t, []string{"p1", "p2"}, riverPromptIDs(t, st))
	lane = getLane(t, st, sessionID, agentID)
	require.True(t, lane.activePrompt.Valid)
	require.Equal(t, "p2", lane.activePrompt.String)

	// Wait until p2 is actually being delivered, then mark it dispatching and
	// withdraw it while it is in flight.
	waitEntered(t, deliverer.entered, "p2")
	err = st.Bun().RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		ok, err := storepkg.SetOutboxStateCAS(ctx, tx, "p2", storepkg.OutboxStatePending, storepkg.OutboxStateDispatching, 3000)
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("p2 was not pending")
		}
		res, err := storepkg.RequestWithdraw(ctx, tx, "p2", 3100)
		if err != nil {
			return err
		}
		if res.State != storepkg.OutboxStateWithdrawRequested || !res.Changed {
			return fmt.Errorf("unexpected withdraw result %+v", res)
		}
		return nil
	})
	require.NoError(t, err)
	close(p2Gate)

	// p2 withdrawn -> p3 failed -> p4 submitted; failed is also terminal and
	// releases the lane for the next prompt.
	waitFor(t, 5*time.Second, "p3 failed, p4 submitted, lane idle", func() bool {
		if getOutboxState(t, st, "p3") != storepkg.OutboxStateFailed {
			return false
		}
		if getOutboxState(t, st, "p4") != storepkg.OutboxStateSubmitted {
			return false
		}
		lane = getLane(t, st, sessionID, agentID)
		return !lane.activePrompt.Valid && !lane.activeJobID.Valid
	})
	require.Equal(t, []string{"p1", "p2", "p3", "p4"}, riverPromptIDs(t, st))
	require.Equal(t, storepkg.OutboxStateSubmitted, getOutboxState(t, st, "p1"))
	require.Equal(t, storepkg.OutboxStateWithdrawn, getOutboxState(t, st, "p2"))
	require.Equal(t, storepkg.OutboxStateFailed, getOutboxState(t, st, "p3"))
	require.Equal(t, storepkg.OutboxStateSubmitted, getOutboxState(t, st, "p4"))
	for _, id := range []string{"p1", "p2", "p3", "p4"} {
		require.Equalf(t, 1, deliverer.callCount(id), "prompt %s delivery call count", id)
	}
}

func waitForJobState(t *testing.T, st *storepkg.Store, jobID int64, want string) {
	t.Helper()
	waitFor(t, 5*time.Second, fmt.Sprintf("river job %d state %s", jobID, want), func() bool {
		return getRiverJobState(t, st, jobID) == want
	})
}

func TestActiveUniqueStates(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	workers := river.NewWorkers()
	river.AddWorker(workers, river.WorkFunc(func(ctx context.Context, job *river.Job[PromptDeliveryArgs]) error {
		return nil
	}))
	client, err := NewRiverClient("sqlite", st.SQLDB(), workingRiverConfig(workers))
	require.NoError(t, err)
	startRiverClient(t, client)

	// Legacy insertion with default ByArgs (default ByState includes completed).
	res1, err := client.Insert(ctx, PromptDeliveryArgs{PromptID: "default-block"}, &river.InsertOpts{
		Queue:      QueuePromptDelivery,
		UniqueOpts: river.UniqueOpts{ByArgs: true},
	})
	require.NoError(t, err)
	require.False(t, res1.UniqueSkippedAsDuplicate)
	waitForJobState(t, st, res1.Job.ID, string(rivertype.JobStateCompleted))

	// A subsequent insert with ActiveUniqueStates is still swallowed by the
	// completed job that retained the completed bit in unique_states.
	res2, err := InsertPromptDeliveryRiver(ctx, client, "default-block")
	require.NoError(t, err)
	require.True(t, res2.UniqueSkippedAsDuplicate)
	require.Equal(t, res1.Job.ID, res2.Job.ID)

	// Using ActiveUniqueStates from the very first insert releases the unique
	// slot as soon as the job completes, allowing a fresh re-enqueue.
	res3, err := InsertPromptDeliveryRiver(ctx, client, "active-ok")
	require.NoError(t, err)
	require.False(t, res3.UniqueSkippedAsDuplicate)
	waitForJobState(t, st, res3.Job.ID, string(rivertype.JobStateCompleted))

	res4, err := InsertPromptDeliveryRiver(ctx, client, "active-ok")
	require.NoError(t, err)
	require.False(t, res4.UniqueSkippedAsDuplicate)
	require.NotEqual(t, res3.Job.ID, res4.Job.ID)
	waitForJobState(t, st, res4.Job.ID, string(rivertype.JobStateCompleted))
}

func TestRecoverAllLanes(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	const sessionID = "sess-recover"
	const agentID = "main"

	insertOutbox(t, st, "p1", sessionID, agentID, true)

	insertOnly, err := NewRiverClient("sqlite", st.SQLDB(), &river.Config{})
	require.NoError(t, err)

	advanceLane(t, st, insertOnly, sessionID, agentID)
	require.Equal(t, []string{"p1"}, riverPromptIDs(t, st))
	lane := getLane(t, st, sessionID, agentID)
	require.True(t, lane.activePrompt.Valid)
	require.Equal(t, "p1", lane.activePrompt.String)
	require.True(t, lane.activeJobID.Valid)
	firstJobID := lane.activeJobID.Int64

	// Simulate the River job being cancelled externally while the outbox row
	// was caught mid-dispatching (orphaned lane).
	cancelled, err := insertOnly.JobCancel(ctx, firstJobID)
	require.NoError(t, err)
	require.Equal(t, rivertype.JobStateCancelled, cancelled.State)
	ok, err := storepkg.SetOutboxStateCAS(ctx, st.Bun(), "p1", storepkg.OutboxStatePending, storepkg.OutboxStateDispatching, 2000)
	require.NoError(t, err)
	require.True(t, ok)

	require.NoError(t, RecoverAllLanes(ctx, st.Bun(), insertOnly))

	ids := riverPromptIDs(t, st)
	require.Equal(t, []string{"p1", "p1"}, ids)
	require.Equal(t, storepkg.OutboxStatePending, getOutboxState(t, st, "p1"))
	lane = getLane(t, st, sessionID, agentID)
	require.True(t, lane.activePrompt.Valid)
	require.Equal(t, "p1", lane.activePrompt.String)
	require.True(t, lane.activeJobID.Valid)
	secondJobID := lane.activeJobID.Int64
	require.NotEqual(t, firstJobID, secondJobID)
	require.Equal(t, string(rivertype.JobStateCancelled), getRiverJobState(t, st, firstJobID))
	require.Equal(t, string(rivertype.JobStateAvailable), getRiverJobState(t, st, secondJobID))

	// Recovery is idempotent while the new job is active.
	require.NoError(t, RecoverAllLanes(ctx, st.Bun(), insertOnly))
	require.Equal(t, []string{"p1", "p1"}, riverPromptIDs(t, st))
	lane = getLane(t, st, sessionID, agentID)
	require.Equal(t, secondJobID, lane.activeJobID.Int64)

	// A real working client now drains the recovered job exactly once; the
	// cancelled first job must never be delivered.
	deliverer := newFakeDeliverer(map[string]DeliveryOutcome{"p1": DeliveryOutcomeSubmitted}, nil)
	worker := &PromptDeliveryWorker{DB: st.Bun(), Deliverer: deliverer}
	workers := river.NewWorkers()
	river.AddWorker(workers, worker)
	working, err := NewRiverClient("sqlite", st.SQLDB(), workingRiverConfig(workers))
	require.NoError(t, err)
	worker.RiverClient = working
	startRiverClient(t, working)

	waitFor(t, 5*time.Second, "p1 delivered after recovery", func() bool {
		if getOutboxState(t, st, "p1") != storepkg.OutboxStateSubmitted {
			return false
		}
		lane = getLane(t, st, sessionID, agentID)
		return !lane.activePrompt.Valid && !lane.activeJobID.Valid
	})
	require.Equal(t, 1, deliverer.callCount("p1"))
}

func TestAdvanceLaneDedupKeepsJobConsistent(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	const sessionID = "sess-dedup"
	const agentID = "main"

	insertOnly, err := NewRiverClient("sqlite", st.SQLDB(), &river.Config{})
	require.NoError(t, err)

	// Pre-existing active job for the same prompt_id (e.g. crash after insert
	// but before lane pointer update, or duplicate recovery call).
	existing, err := InsertPromptDeliveryRiver(ctx, insertOnly, "p-dedup")
	require.NoError(t, err)
	require.False(t, existing.UniqueSkippedAsDuplicate)

	insertOutbox(t, st, "p-dedup", sessionID, agentID, true)
	advanceLane(t, st, insertOnly, sessionID, agentID)

	// Dedup hit: lane must point at the existing active job, not insert a second one.
	require.Equal(t, []string{"p-dedup"}, riverPromptIDs(t, st))
	lane := getLane(t, st, sessionID, agentID)
	require.True(t, lane.activePrompt.Valid)
	require.Equal(t, "p-dedup", lane.activePrompt.String)
	require.True(t, lane.activeJobID.Valid)
	require.Equal(t, existing.Job.ID, lane.activeJobID.Int64)

	// A second advance while the job is still active is a no-op.
	advanceLane(t, st, insertOnly, sessionID, agentID)
	require.Equal(t, []string{"p-dedup"}, riverPromptIDs(t, st))
	lane = getLane(t, st, sessionID, agentID)
	require.Equal(t, existing.Job.ID, lane.activeJobID.Int64)
}
