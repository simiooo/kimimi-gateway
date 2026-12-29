package collab

import (
	"context"
	"database/sql"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/riverqueue/river"
	"github.com/simiooo/kimimi-gateway/internal/jobs"
	storepkg "github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/stretchr/testify/require"
)

type fakeDeliverer struct {
	mu       sync.Mutex
	outcomes map[string]jobs.DeliveryOutcome
	calls    map[string]int
}

func (f *fakeDeliverer) DeliverPrompt(_ context.Context, promptID string) (jobs.PromptDeliverResult, error) {
	f.mu.Lock()
	f.calls[promptID]++
	outcome := f.outcomes[promptID]
	f.mu.Unlock()
	return jobs.PromptDeliverResult{Outcome: outcome}, nil
}

func (f *fakeDeliverer) callCount(promptID string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[promptID]
}

func waitForCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", desc)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func TestCommitSendWithRiverClientEnqueuesJob(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()

	insertOnly, err := jobs.NewRiverClient("sqlite", st.SQLDB(), &river.Config{})
	require.NoError(t, err)
	mgr := newTestManagerWithRiver(t, st, newConfig(clock), insertOnly)

	seedRoom(t, mgr, testRoomKey, seedSpec{text: "投递正文"})
	res, err := mgr.CommitSend(ctx, baseCommitInput("river-p1"))
	require.NoError(t, err)
	require.Equal(t, "pending", res.OutboxState)
	require.Equal(t, int64(1), res.DeliverySeq)

	// One River prompt_delivery job exists and is available.
	rows, err := st.SQLDB().QueryContext(ctx,
		`SELECT id, kind, state, json(args) FROM river_job ORDER BY id ASC`)
	require.NoError(t, err)
	type jobRow struct {
		id    int64
		kind  string
		state string
		args  string
	}
	var jobList []jobRow
	for rows.Next() {
		var j jobRow
		require.NoError(t, rows.Scan(&j.id, &j.kind, &j.state, &j.args))
		jobList = append(jobList, j)
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	require.Len(t, jobList, 1)
	require.Equal(t, jobs.PromptDeliveryArgs{PromptID: "river-p1"}.Kind(), jobList[0].kind)
	require.Equal(t, "available", jobList[0].state)
	var args jobs.PromptDeliveryArgs
	require.NoError(t, json.Unmarshal([]byte(jobList[0].args), &args))
	require.Equal(t, "river-p1", args.PromptID)

	// delivery_lanes points at the active job.
	var activePrompt sql.NullString
	var activeJob sql.NullInt64
	require.NoError(t, st.SQLDB().QueryRowContext(ctx,
		`SELECT active_prompt_id, active_river_job_id FROM delivery_lanes WHERE session_id = ? AND agent_id = ?`,
		testSessionID, DefaultAgentID).Scan(&activePrompt, &activeJob))
	require.True(t, activePrompt.Valid)
	require.Equal(t, "river-p1", activePrompt.String)
	require.True(t, activeJob.Valid)
	require.Equal(t, jobList[0].id, activeJob.Int64)

	// fixed_payload on another session also enqueues a River job.
	fixed := baseCommitInput("river-fixed")
	fixed.PayloadSource = PayloadSourceFixedPayload
	fixed.SessionID = "sess-fixed"
	fixed.FixedContent = []map[string]any{{"type": "text", "text": "fixed"}}
	_, err = mgr.CommitSend(ctx, fixed)
	require.NoError(t, err)
	require.NoError(t, st.SQLDB().QueryRowContext(ctx,
		`SELECT active_prompt_id FROM delivery_lanes WHERE session_id = ? AND agent_id = ?`,
		"sess-fixed", DefaultAgentID).Scan(&activePrompt))
	require.Equal(t, "river-fixed", activePrompt.String)
	require.Equal(t, 2, countRows(t, st, `SELECT COUNT(*) FROM river_job WHERE kind = ?`, jobs.PromptDeliveryArgs{PromptID: "x"}.Kind()))
}

func TestCommitSendWithRunningRiverDeliversAndChains(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()

	deliverer := &fakeDeliverer{
		outcomes: map[string]jobs.DeliveryOutcome{
			"chain-p1": jobs.DeliveryOutcomeSubmitted,
			"chain-p2": jobs.DeliveryOutcomeSubmitted,
		},
		calls: make(map[string]int),
	}
	worker := &jobs.PromptDeliveryWorker{DB: st.Bun(), Deliverer: deliverer}
	workers := river.NewWorkers()
	river.AddWorker(workers, worker)
	cfg := jobs.DefaultRiverConfig(workers)
	cfg.FetchCooldown = 5 * time.Millisecond
	cfg.FetchPollInterval = 25 * time.Millisecond
	cfg.SoftStopTimeout = 2 * time.Second
	client, err := jobs.NewRiverClient("sqlite", st.SQLDB(), cfg)
	require.NoError(t, err)
	worker.RiverClient = client

	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, jobs.StopAndWait(stopCtx, client))
	})
	require.NoError(t, client.Start(context.Background()))

	mgr := newTestManagerWithRiver(t, st, newConfig(clock), client)

	seedRoom(t, mgr, testRoomKey, seedSpec{text: "one"})
	_, err = mgr.CommitSend(ctx, baseCommitInput("chain-p1"))
	require.NoError(t, err)

	waitForCondition(t, 5*time.Second, "chain-p1 submitted", func() bool {
		p, gerr := storepkg.GetOutbox(ctx, st.Bun(), "chain-p1")
		if gerr != nil || p.DeliveryState != storepkg.OutboxStateSubmitted {
			return false
		}
		var active sql.NullString
		qerr := st.SQLDB().QueryRowContext(ctx,
			`SELECT active_prompt_id FROM delivery_lanes WHERE session_id = ? AND agent_id = ?`,
			testSessionID, DefaultAgentID).Scan(&active)
		return qerr == nil && !active.Valid
	})

	upd := clientUpdateAppendText(t, mgr, testRoomKey, 9501, "two")
	require.NoError(t, mgr.ApplySyncUpdate(ctx, testRoomKey, upd, ""))
	_, err = mgr.CommitSend(ctx, baseCommitInput("chain-p2"))
	require.NoError(t, err)

	waitForCondition(t, 5*time.Second, "chain-p2 submitted", func() bool {
		p, gerr := storepkg.GetOutbox(ctx, st.Bun(), "chain-p2")
		return gerr == nil && p.DeliveryState == storepkg.OutboxStateSubmitted
	})

	require.Equal(t, 1, deliverer.callCount("chain-p1"))
	require.Equal(t, 1, deliverer.callCount("chain-p2"))
	waitForCondition(t, 5*time.Second, "both river jobs completed", func() bool {
		return countRows(t, st, `SELECT COUNT(*) FROM river_job WHERE kind = ? AND state = 'completed'`,
			jobs.PromptDeliveryArgs{PromptID: "x"}.Kind()) == 2
	})

	p1, err := storepkg.GetOutbox(ctx, st.Bun(), "chain-p1")
	require.NoError(t, err)
	require.Contains(t, p1.BodyJSON, `"text":"one"`)
	p2, err := storepkg.GetOutbox(ctx, st.Bun(), "chain-p2")
	require.NoError(t, err)
	require.Contains(t, p2.BodyJSON, `"text":"two"`)
}
