package delivery

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/simiooo/kimimi-gateway/internal/jobs"
	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/stretchr/testify/require"
)

func TestRequestCancelPendingWithdrawnNoDuplicateCompensation(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-cancel"})
	res, err := h.orch.RequestCancel(context.Background(), "p-cancel")
	require.NoError(t, err)
	require.Equal(t, "p-cancel", res.PromptID)
	require.Equal(t, store.OutboxStateWithdrawn, res.State)
	require.True(t, res.Changed)
	require.False(t, res.LateDelivery)
	h.requireState(t, "p-cancel", store.OutboxStateWithdrawn)
	require.Equal(t, 1, h.comp.count())
	rec := h.comp.records()[0]
	require.Equal(t, CompensateReasonWithdrawn, rec.Reason)
	require.Equal(t, store.OutboxStateWithdrawn, rec.State)
	require.Equal(t, []string{EventStateWithdrawn}, h.pub.states())

	// Idempotent second cancel: no extra compensation or notification.
	res, err = h.orch.RequestCancel(context.Background(), "p-cancel")
	require.NoError(t, err)
	require.Equal(t, store.OutboxStateWithdrawn, res.State)
	require.False(t, res.Changed)
	require.Equal(t, 1, h.comp.count())
	require.Len(t, h.pub.all(), 1)
	require.Equal(t, 0, h.up.putCount())
}

func TestRequestCancelNotFound(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	_, err := h.orch.RequestCancel(context.Background(), "nope")
	require.Error(t, err)
	require.True(t, errors.Is(err, store.ErrOutboxNotFound))
}

func TestRequestCancelTerminalStatesUnchanged(t *testing.T) {
	for _, state := range []string{
		store.OutboxStateSubmitted,
		store.OutboxStateFailed,
		store.OutboxStateExpiredToDraft,
	} {
		t.Run(state, func(t *testing.T) {
			h := newHarness(t, defaultTestConfig())
			seedOutbox(t, h.st, outboxSeed{PromptID: "p-term", DeliveryState: state})
			res, err := h.orch.RequestCancel(context.Background(), "p-term")
			require.NoError(t, err)
			require.Equal(t, state, res.State)
			require.False(t, res.Changed)
			require.Equal(t, 0, h.comp.count())
			require.Empty(t, h.pub.all())
		})
	}
}

func TestRequestCancelDispatchingAbortQueued(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-disp-abort", DeliveryState: store.OutboxStateDispatching})
	setAttemptCount(t, h.st, "p-disp-abort", 1)
	h.up.getPromptsF = func(ctx context.Context, sessionID string) (UpstreamCallResult, error) {
		return promptsResult("", []string{"p-disp-abort"}), nil
	}
	h.up.abortFn = func(ctx context.Context, sessionID, upstreamID string) (UpstreamCallResult, error) {
		return okEnvelope(map[string]any{"aborted": true}), nil
	}
	res, err := h.orch.RequestCancel(context.Background(), "p-disp-abort")
	require.NoError(t, err)
	require.Equal(t, store.OutboxStateWithdrawn, res.State)
	require.True(t, res.Changed)
	require.Equal(t, 1, h.up.abortCount())
	require.Equal(t, "p-disp-abort", h.up.abortCalls()[0].UpstreamPromptID)
	h.requireState(t, "p-disp-abort", store.OutboxStateWithdrawn)
	require.Equal(t, 1, h.comp.count())
	require.Equal(t, CompensateReasonWithdrawn, h.comp.records()[0].Reason)
	require.Equal(t, []string{EventStateWithdrawRequested, EventStateWithdrawn}, h.pub.states())
	require.Equal(t, 0, h.up.putCount())
}

func TestRequestCancelDispatchingAbortFailsStaysWithdrawRequested(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-disp-fail", DeliveryState: store.OutboxStateDispatching})
	h.up.getPromptsF = func(ctx context.Context, sessionID string) (UpstreamCallResult, error) {
		return promptsResult("", []string{"p-disp-fail"}), nil
	}
	h.up.abortFn = func(ctx context.Context, sessionID, upstreamID string) (UpstreamCallResult, error) {
		return errEnvelope(404, 40402, "prompt already dequeued"), nil
	}
	res, err := h.orch.RequestCancel(context.Background(), "p-disp-fail")
	require.NoError(t, err)
	require.Equal(t, store.OutboxStateWithdrawRequested, res.State)
	require.True(t, res.Changed)
	require.Equal(t, 1, h.up.abortCount())
	h.requireState(t, "p-disp-fail", store.OutboxStateWithdrawRequested)
	require.Equal(t, 0, h.comp.count())
	require.Equal(t, []string{EventStateWithdrawRequested}, h.pub.states())
}

func TestRequestCancelDispatchingNotFoundStaysWithdrawRequested(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-disp-nf", DeliveryState: store.OutboxStateDispatching})
	res, err := h.orch.RequestCancel(context.Background(), "p-disp-nf")
	require.NoError(t, err)
	require.Equal(t, store.OutboxStateWithdrawRequested, res.State)
	require.True(t, res.Changed)
	require.Equal(t, 1, h.up.abortCount())
	h.requireState(t, "p-disp-nf", store.OutboxStateWithdrawRequested)
	require.Equal(t, 0, h.comp.count())
}

func TestRequestCancelDispatchingActiveTurnLateDelivery(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-disp-active", DeliveryState: store.OutboxStateDispatching})
	h.up.getPromptsF = func(ctx context.Context, sessionID string) (UpstreamCallResult, error) {
		return promptsResult("p-disp-active", nil), nil
	}
	res, err := h.orch.RequestCancel(context.Background(), "p-disp-active")
	require.NoError(t, err)
	require.Equal(t, store.OutboxStateSubmitted, res.State)
	require.True(t, res.Changed)
	require.True(t, res.LateDelivery)
	require.Equal(t, 0, h.up.abortCount())
	require.Equal(t, 0, h.comp.count())
	row := getRow(t, h.st, "p-disp-active")
	require.Equal(t, store.OutboxStateSubmitted, row.DeliveryState)
	require.NotNil(t, row.AcceptedAs)
	require.Equal(t, "turn", *row.AcceptedAs)
	ev := h.pub.last()
	require.Equal(t, EventStateSubmitted, ev.State)
	require.True(t, ev.LateDelivery)
}

func TestRequestCancelDispatchingTurnPageLateDelivery(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-disp-turn", DeliveryState: store.OutboxStateDispatching})
	h.up.getTurnsF = func(ctx context.Context, sessionID, agentID string, pageSize int) (UpstreamCallResult, error) {
		return turnsResult("turn-7", []string{"p-disp-turn"}), nil
	}
	res, err := h.orch.RequestCancel(context.Background(), "p-disp-turn")
	require.NoError(t, err)
	require.Equal(t, store.OutboxStateSubmitted, res.State)
	require.True(t, res.LateDelivery)
	require.True(t, h.pub.last().LateDelivery)
	require.Equal(t, "turn", *getRow(t, h.st, "p-disp-turn").AcceptedAs)
}

func TestRequestCancelDispatchingNotFoundAbortSucceedsIntake(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-intake", DeliveryState: store.OutboxStateDispatching})
	h.up.abortFn = func(ctx context.Context, sessionID, upstreamID string) (UpstreamCallResult, error) {
		return okEnvelope(map[string]any{"aborted": true}), nil
	}
	res, err := h.orch.RequestCancel(context.Background(), "p-intake")
	require.NoError(t, err)
	require.Equal(t, store.OutboxStateWithdrawn, res.State)
	require.True(t, res.Changed)
	require.Equal(t, 1, h.comp.count())
	require.Equal(t, EventStateWithdrawn, h.pub.last().State)
}

func TestRequestCancelDispatchingReconcileErrorStaysWithdrawRequested(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-disp-rerr", DeliveryState: store.OutboxStateDispatching})
	h.up.getPromptsF = func(ctx context.Context, sessionID string) (UpstreamCallResult, error) {
		return UpstreamCallResult{}, errors.New("reconcile timeout")
	}
	res, err := h.orch.RequestCancel(context.Background(), "p-disp-rerr")
	require.NoError(t, err)
	require.Equal(t, store.OutboxStateWithdrawRequested, res.State)
	require.True(t, res.Changed)
	require.Equal(t, 0, h.up.abortCount())
	require.Equal(t, 0, h.comp.count())
}

func TestRequestCancelDispatchingAbortedFalseStaysWithdrawRequested(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-ab-false", DeliveryState: store.OutboxStateDispatching})
	h.up.getPromptsF = func(ctx context.Context, sessionID string) (UpstreamCallResult, error) {
		return promptsResult("", []string{"p-ab-false"}), nil
	}
	h.up.abortFn = func(ctx context.Context, sessionID, upstreamID string) (UpstreamCallResult, error) {
		return okEnvelope(map[string]any{"aborted": false}), nil
	}
	res, err := h.orch.RequestCancel(context.Background(), "p-ab-false")
	require.NoError(t, err)
	require.Equal(t, store.OutboxStateWithdrawRequested, res.State)
	require.Equal(t, 1, h.up.abortCount())
	require.Equal(t, 0, h.comp.count())
}

func TestRequestCancelWithdrawRequestedConvergeLater(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-wr-conv", DeliveryState: store.OutboxStateWithdrawRequested})
	// First converge cannot reach upstream -> stays withdraw_requested.
	h.up.getPromptsF = func(ctx context.Context, sessionID string) (UpstreamCallResult, error) {
		return UpstreamCallResult{}, errors.New("upstream booting")
	}
	res, err := h.orch.RequestCancel(context.Background(), "p-wr-conv")
	require.NoError(t, err)
	require.Equal(t, store.OutboxStateWithdrawRequested, res.State)
	require.False(t, res.Changed)

	// Upstream comes back and queue contains the prompt -> abort succeeds.
	h.up.getPromptsF = func(ctx context.Context, sessionID string) (UpstreamCallResult, error) {
		return promptsResult("", []string{"p-wr-conv"}), nil
	}
	h.up.abortFn = func(ctx context.Context, sessionID, upstreamID string) (UpstreamCallResult, error) {
		return okEnvelope(map[string]any{"aborted": true}), nil
	}
	res, err = h.orch.RequestCancel(context.Background(), "p-wr-conv")
	require.NoError(t, err)
	require.Equal(t, store.OutboxStateWithdrawn, res.State)
	require.True(t, res.Changed)
	require.Equal(t, 1, h.comp.count())
}

func TestRequestCancelWithdrawRequestedDeliverPromptConvergesToSubmittedLate(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-wr-turn", DeliveryState: store.OutboxStateWithdrawRequested})
	h.up.getTurnsF = func(ctx context.Context, sessionID, agentID string, pageSize int) (UpstreamCallResult, error) {
		return turnsResult("turn-3", []string{"p-wr-turn"}), nil
	}
	res, err := h.orch.DeliverPrompt(context.Background(), "p-wr-turn")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeSubmitted, res.Outcome)
	require.Equal(t, 0, h.up.putCount())
	require.Equal(t, 0, h.comp.count())
	row := getRow(t, h.st, "p-wr-turn")
	require.Equal(t, store.OutboxStateSubmitted, row.DeliveryState)
	require.True(t, h.pub.last().LateDelivery)
}

func TestSweepExpiredIntentsProcessesEachRowOnceConcurrently(t *testing.T) {
	cfg := defaultTestConfig()
	cfg.NowMs = func() int64 { return 100000 }
	h := newHarness(t, cfg)
	for _, id := range []string{"exp-1", "exp-2", "exp-3"} {
		seedOutbox(t, h.st, outboxSeed{PromptID: id, IntentTTLMs: 1000, CreatedAtMs: 1000})
	}
	seedOutbox(t, h.st, outboxSeed{PromptID: "fresh-1", IntentTTLMs: 60000, CreatedAtMs: 99000})

	const workers = 10
	var wg sync.WaitGroup
	var mu sync.Mutex
	total := 0
	errs := make(chan error, workers)
	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			n, err := h.orch.SweepExpiredIntents(context.Background(), 10)
			if err != nil {
				errs <- err
				return
			}
			mu.Lock()
			total += n
			mu.Unlock()
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.Equal(t, 3, total)
	require.Equal(t, 3, h.comp.count())
	for _, rec := range h.comp.records() {
		require.Equal(t, CompensateReasonExpiredToDraft, rec.Reason)
		require.Equal(t, store.OutboxStateExpiredToDraft, rec.State)
	}
	for _, id := range []string{"exp-1", "exp-2", "exp-3"} {
		h.requireState(t, id, store.OutboxStateExpiredToDraft)
	}
	h.requireState(t, "fresh-1", store.OutboxStatePending)
	require.Equal(t, 0, h.up.putCount())
	require.Len(t, h.pub.all(), 3)
}

func TestSweepExpiredIntentsSingleRowTenGoroutines(t *testing.T) {
	cfg := defaultTestConfig()
	cfg.NowMs = func() int64 { return 100000 }
	h := newHarness(t, cfg)
	seedOutbox(t, h.st, outboxSeed{PromptID: "exp-single", IntentTTLMs: 1000, CreatedAtMs: 1000})
	var wg sync.WaitGroup
	var mu sync.Mutex
	total := 0
	start := make(chan struct{})
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			n, err := h.orch.SweepExpiredIntents(context.Background(), 10)
			require.NoError(t, err)
			mu.Lock()
			total += n
			mu.Unlock()
		}()
	}
	close(start)
	wg.Wait()
	require.Equal(t, 1, total)
	require.Equal(t, 1, h.comp.count())
	require.Equal(t, 0, h.up.putCount())
	require.Len(t, h.pub.all(), 1)
}

func TestSweepExpiredIntentsBatchLimit(t *testing.T) {
	cfg := defaultTestConfig()
	cfg.NowMs = func() int64 { return 100000 }
	h := newHarness(t, cfg)
	for _, id := range []string{"b-1", "b-2", "b-3"} {
		seedOutbox(t, h.st, outboxSeed{PromptID: id, IntentTTLMs: 1000, CreatedAtMs: 1000})
	}
	n, err := h.orch.SweepExpiredIntents(context.Background(), 2)
	require.NoError(t, err)
	require.Equal(t, 2, n)
	n, err = h.orch.SweepExpiredIntents(context.Background(), 2)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Equal(t, 3, h.comp.count())
}
