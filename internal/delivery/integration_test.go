package delivery

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/riverqueue/river"
	"github.com/simiooo/kimimi-gateway/internal/jobs"
	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/stretchr/testify/require"
	"github.com/uptrace/bun"
)

func laneIsIdle(t *testing.T, st *store.Store, sessionID, agentID string) bool {
	t.Helper()
	var activePrompt sql.NullString
	var activeJob sql.NullInt64
	err := st.SQLDB().QueryRowContext(context.Background(),
		`SELECT active_prompt_id, active_river_job_id FROM delivery_lanes WHERE session_id = ? AND agent_id = ?`,
		sessionID, agentID).Scan(&activePrompt, &activeJob)
	if errors.Is(err, sql.ErrNoRows) {
		return true
	}
	require.NoError(t, err)
	return !activePrompt.Valid && !activeJob.Valid
}

func TestOrchestratorWithRealRiverClientEndToEnd(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	up := newFakeUpstream()
	comp := &fakeCompensator{}
	pub := &fakePublisher{}
	up.putFn = func(ctx context.Context, sessionID, upstreamID string, body []byte, n int) (UpstreamCallResult, error) {
		return ackSubmitted("queue"), nil
	}
	orch := NewOrchestrator(st.Bun(), up, defaultTestConfig(),
		WithDraftCompensator(comp), WithEventPublisher(pub))

	seedOutbox(t, st, outboxSeed{
		PromptID:  "p1",
		SessionID: "sess-river",
		AgentID:   "main",
		BodyJSON:  `{"prompt_id":"p1","content":[{"type":"text","text":"one"}]}`,
	})
	seedOutbox(t, st, outboxSeed{
		PromptID:  "p2",
		SessionID: "sess-river",
		AgentID:   "main",
		BodyJSON:  `{"prompt_id":"p2","content":[{"type":"text","text":"two"}]}`,
	})

	worker := &jobs.PromptDeliveryWorker{DB: st.Bun(), Deliverer: orch}
	client := newRiverTestClient(t, st, worker)

	err := st.Bun().RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		return jobs.AdvanceLaneTx(ctx, tx, client, "sess-river", "main")
	})
	require.NoError(t, err)

	require.NoError(t, client.Start(ctx))
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, jobs.StopAndWait(stopCtx, client))
	})

	waitForCondition(t, 8*time.Second, "p1+p2 submitted and lane idle", func() bool {
		p1, err1 := store.GetOutbox(ctx, st.Bun(), "p1")
		p2, err2 := store.GetOutbox(ctx, st.Bun(), "p2")
		if err1 != nil || err2 != nil {
			return false
		}
		return p1.DeliveryState == store.OutboxStateSubmitted &&
			p2.DeliveryState == store.OutboxStateSubmitted &&
			laneIsIdle(t, st, "sess-river", "main")
	})

	puts := up.putCalls()
	require.Len(t, puts, 2)
	require.Equal(t, "p1", puts[0].UpstreamPromptID)
	require.Equal(t, "p2", puts[1].UpstreamPromptID)
	require.Equal(t, `{"prompt_id":"p1","content":[{"type":"text","text":"one"}]}`, string(puts[0].Body))
	require.Equal(t, `{"prompt_id":"p2","content":[{"type":"text","text":"two"}]}`, string(puts[1].Body))
	require.Equal(t, 0, comp.count())

	evs := pub.all()
	require.Len(t, evs, 2)
	require.Equal(t, "p1", evs[0].PromptID)
	require.Equal(t, "p2", evs[1].PromptID)
	require.Equal(t, EventStateSubmitted, evs[0].State)
	require.Equal(t, EventStateSubmitted, evs[1].State)
	require.Equal(t, "queue", evs[1].AcceptedAs)

	waitForCondition(t, 5*time.Second, "river jobs completed", func() bool {
		var completed int
		if err := st.SQLDB().QueryRowContext(ctx,
			`SELECT COUNT(*) FROM river_job WHERE kind = 'prompt_delivery' AND state = 'completed'`).Scan(&completed); err != nil {
			return false
		}
		return completed == 2
	})
}

func TestPromptDeliveryWorkerRetryOutcomeLeavesStateAndLaneUntouched(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, defaultTestConfig())
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-worker-retry"})
	h.up.putFn = func(ctx context.Context, sessionID, upstreamID string, body []byte, n int) (UpstreamCallResult, error) {
		return errEnvelope(503, 0, "service unavailable"), nil
	}
	worker := &jobs.PromptDeliveryWorker{DB: h.st.Bun(), Deliverer: h.orch}
	client, err := jobs.NewRiverClient("sqlite", h.st.SQLDB(), &river.Config{})
	require.NoError(t, err)
	worker.RiverClient = client

	err = worker.Work(ctx, &river.Job[jobs.PromptDeliveryArgs]{
		Args: jobs.PromptDeliveryArgs{PromptID: "p-worker-retry"},
	})
	require.Error(t, err)
	require.True(t, errors.Is(err, jobs.ErrDeliveryRetry), "worker must surface retry as ErrDeliveryRetry: %v", err)
	require.Equal(t, 1, h.up.putCount())
	row := getRow(t, h.st, "p-worker-retry")
	require.Equal(t, store.OutboxStateDispatching, row.DeliveryState)
	require.Equal(t, int64(1), row.AttemptCount)
	require.Equal(t, 0, h.comp.count())
	var laneRows int
	require.NoError(t, h.st.SQLDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM delivery_lanes`).Scan(&laneRows))
	require.Equal(t, 0, laneRows, "retry outcome must not advance or create a lane")
}

func TestPromptDeliveryWorkerTerminalWithdrawnAdvancesLane(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	up := newFakeUpstream()
	orch := NewOrchestrator(st.Bun(), up, defaultTestConfig())
	seedOutbox(t, st, outboxSeed{PromptID: "p-withdrawn-pre", SessionID: "sess-term", DeliveryState: store.OutboxStateWithdrawn})
	seedOutbox(t, st, outboxSeed{PromptID: "p-next", SessionID: "sess-term"})

	worker := &jobs.PromptDeliveryWorker{DB: st.Bun(), Deliverer: orch}
	client := newRiverTestClient(t, st, worker)
	err := st.Bun().RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		return jobs.AdvanceLaneTx(ctx, tx, client, "sess-term", "main")
	})
	require.NoError(t, err)
	require.NoError(t, client.Start(ctx))
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, jobs.StopAndWait(stopCtx, client))
	})
	waitForCondition(t, 8*time.Second, "p-next submitted and lane idle", func() bool {
		row, err := store.GetOutbox(ctx, st.Bun(), "p-next")
		return err == nil && row.DeliveryState == store.OutboxStateSubmitted && laneIsIdle(t, st, "sess-term", "main")
	})
	puts := up.putCalls()
	require.Len(t, puts, 1)
	require.Equal(t, "p-next", puts[0].UpstreamPromptID)
	require.Equal(t, store.OutboxStateWithdrawn, getState(t, st, "p-withdrawn-pre"))
}
