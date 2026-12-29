package delivery

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/simiooo/kimimi-gateway/internal/jobs"
	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/stretchr/testify/require"
)

func TestDeliverPromptLateAckWithdrawRequestedAbortFailsRecordsSubmittedLate(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-late-fail"})
	h.up.putFn = func(ctx context.Context, sessionID, upstreamID string, body []byte, n int) (UpstreamCallResult, error) {
		setDeliveryState(t, h.st, "p-late-fail", store.OutboxStateWithdrawRequested)
		return ackSubmitted("turn"), nil
	}
	h.up.abortFn = func(ctx context.Context, sessionID, upstreamID string) (UpstreamCallResult, error) {
		return errEnvelope(404, 40402, "already started"), nil
	}
	res, err := h.orch.DeliverPrompt(context.Background(), "p-late-fail")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeSubmitted, res.Outcome)
	row := getRow(t, h.st, "p-late-fail")
	require.Equal(t, store.OutboxStateSubmitted, row.DeliveryState)
	require.NotNil(t, row.AcceptedAs)
	require.Equal(t, "turn", *row.AcceptedAs)
	require.Equal(t, 1, h.up.abortCount())
	require.Equal(t, 0, h.comp.count())
	ev := h.pub.last()
	require.Equal(t, EventStateSubmitted, ev.State)
	require.True(t, ev.LateDelivery)
	require.Equal(t, "turn", ev.AcceptedAs)
}

func TestDeliverPromptLateAckWithdrawRequestedAbortSucceedsBecomesWithdrawn(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-late-abort"})
	h.up.putFn = func(ctx context.Context, sessionID, upstreamID string, body []byte, n int) (UpstreamCallResult, error) {
		setDeliveryState(t, h.st, "p-late-abort", store.OutboxStateWithdrawRequested)
		return ackSubmitted("queue"), nil
	}
	h.up.abortFn = func(ctx context.Context, sessionID, upstreamID string) (UpstreamCallResult, error) {
		return okEnvelope(map[string]any{"aborted": true}), nil
	}
	res, err := h.orch.DeliverPrompt(context.Background(), "p-late-abort")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeWithdrawn, res.Outcome)
	row := getRow(t, h.st, "p-late-abort")
	require.Equal(t, store.OutboxStateWithdrawn, row.DeliveryState)
	require.Equal(t, 1, h.up.abortCount())
	require.Equal(t, 1, h.comp.count())
	require.Equal(t, CompensateReasonWithdrawn, h.comp.records()[0].Reason)
	require.Equal(t, EventStateWithdrawn, h.pub.last().State)
	require.Equal(t, 1, h.up.putCount())
}

func TestDeliverPromptPermanentErrorWhileWithdrawRequestedBecomesWithdrawn(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-perm-wd"})
	h.up.putFn = func(ctx context.Context, sessionID, upstreamID string, body []byte, n int) (UpstreamCallResult, error) {
		setDeliveryState(t, h.st, "p-perm-wd", store.OutboxStateWithdrawRequested)
		return errEnvelope(400, 40113, "model not configured"), nil
	}
	res, err := h.orch.DeliverPrompt(context.Background(), "p-perm-wd")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeWithdrawn, res.Outcome)
	h.requireState(t, "p-perm-wd", store.OutboxStateWithdrawn)
	require.Equal(t, 1, h.comp.count())
	require.Equal(t, CompensateReasonWithdrawn, h.comp.records()[0].Reason)
	require.Equal(t, EventStateWithdrawn, h.pub.last().State)
}

func TestDeliverPromptRetryableErrorWhileWithdrawRequestedConverges(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-retry-wd"})
	h.up.putFn = func(ctx context.Context, sessionID, upstreamID string, body []byte, n int) (UpstreamCallResult, error) {
		setDeliveryState(t, h.st, "p-retry-wd", store.OutboxStateWithdrawRequested)
		return UpstreamCallResult{}, context.DeadlineExceeded
	}
	h.up.abortFn = func(ctx context.Context, sessionID, upstreamID string) (UpstreamCallResult, error) {
		return okEnvelope(map[string]any{"aborted": true}), nil
	}
	res, err := h.orch.DeliverPrompt(context.Background(), "p-retry-wd")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeWithdrawn, res.Outcome)
	h.requireState(t, "p-retry-wd", store.OutboxStateWithdrawn)
	require.Equal(t, 1, h.comp.count())
}

func TestDeliverPromptAndCancelConcurrentRaceConsistency(t *testing.T) {
	h := newHarness(t, defaultTestConfig())

	var fakeMu sync.Mutex
	accepted := map[string]bool{}
	h.up.putFn = func(ctx context.Context, sessionID, upstreamID string, body []byte, n int) (UpstreamCallResult, error) {
		fakeMu.Lock()
		accepted[upstreamID] = true
		fakeMu.Unlock()
		time.Sleep(time.Millisecond)
		return ackSubmitted("queue"), nil
	}
	h.up.getPromptsF = func(ctx context.Context, sessionID string) (UpstreamCallResult, error) {
		fakeMu.Lock()
		defer fakeMu.Unlock()
		queued := make([]string, 0, len(accepted))
		for id := range accepted {
			queued = append(queued, id)
		}
		return promptsResult("", queued), nil
	}
	h.up.abortFn = func(ctx context.Context, sessionID, upstreamID string) (UpstreamCallResult, error) {
		fakeMu.Lock()
		defer fakeMu.Unlock()
		if accepted[upstreamID] {
			delete(accepted, upstreamID)
			return okEnvelope(map[string]any{"aborted": true}), nil
		}
		return errEnvelope(404, 40402, "prompt not found"), nil
	}

	for i := 0; i < 12; i++ {
		promptID := fmt.Sprintf("p-race-%02d", i)
		seedOutbox(t, h.st, outboxSeed{PromptID: promptID, SessionID: "sess-race"})
		fakeMu.Lock()
		accepted = map[string]bool{}
		fakeMu.Unlock()

		start := make(chan struct{})
		var wg sync.WaitGroup
		var deliverRes jobs.PromptDeliverResult
		var deliverErr error
		var cancelRes CancelResult
		var cancelErr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			deliverRes, deliverErr = h.orch.DeliverPrompt(context.Background(), promptID)
		}()
		go func() {
			defer wg.Done()
			<-start
			cancelRes, cancelErr = h.orch.RequestCancel(context.Background(), promptID)
		}()
		close(start)
		wg.Wait()
		require.NoError(t, deliverErr)
		require.NoError(t, cancelErr)
		_ = deliverRes
		_ = cancelRes

		row := getRow(t, h.st, promptID)
		putCount := 0
		for _, pc := range h.up.putCalls() {
			if pc.UpstreamPromptID == promptID {
				putCount++
			}
		}
		fakeMu.Lock()
		stillAccepted := accepted[promptID]
		fakeMu.Unlock()
		switch row.DeliveryState {
		case store.OutboxStateWithdrawn:
			require.False(t, stillAccepted, "withdrawn prompt must not remain accepted upstream")
		case store.OutboxStateSubmitted:
			require.True(t, stillAccepted, "submitted prompt must exist upstream")
			require.Equal(t, 1, putCount)
		default:
			t.Fatalf("iteration %d: unexpected final state %q", i, row.DeliveryState)
		}
		if putCount == 0 {
			require.Equal(t, store.OutboxStateWithdrawn, row.DeliveryState)
		}
	}
}

func TestDeliverPromptInFlightCancelBlockedPutLateAck(t *testing.T) {
	for _, abortOK := range []bool{false, true} {
		name := "ack_late_abort_fails_submitted"
		if abortOK {
			name = "ack_late_abort_succeeds_withdrawn"
		}
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, defaultTestConfig())
			promptID := "p-inflight"
			seedOutbox(t, h.st, outboxSeed{PromptID: promptID})

			entered := make(chan struct{})
			release := make(chan struct{})
			var mu sync.Mutex
			accepted := false

			h.up.putFn = func(ctx context.Context, sessionID, upstreamID string, body []byte, n int) (UpstreamCallResult, error) {
				close(entered)
				select {
				case <-release:
				case <-ctx.Done():
					return UpstreamCallResult{}, ctx.Err()
				}
				mu.Lock()
				accepted = true
				mu.Unlock()
				return ackSubmitted("queue"), nil
			}
			h.up.getPromptsF = func(ctx context.Context, sessionID string) (UpstreamCallResult, error) {
				mu.Lock()
				acc := accepted
				mu.Unlock()
				if acc {
					return promptsResult("", []string{promptID}), nil
				}
				return promptsResult("", nil), nil
			}
			h.up.abortFn = func(ctx context.Context, sessionID, upstreamID string) (UpstreamCallResult, error) {
				mu.Lock()
				defer mu.Unlock()
				if accepted && abortOK {
					accepted = false
					return okEnvelope(map[string]any{"aborted": true}), nil
				}
				return errEnvelope(404, 40402, "already started"), nil
			}

			type deliverResult struct {
				res jobs.PromptDeliverResult
				err error
			}
			done := make(chan deliverResult, 1)
			go func() {
				res, err := h.orch.DeliverPrompt(context.Background(), promptID)
				done <- deliverResult{res: res, err: err}
			}()

			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for PutPrompt to be entered")
			}

			cancelRes, err := h.orch.RequestCancel(context.Background(), promptID)
			require.NoError(t, err)
			require.Equal(t, store.OutboxStateWithdrawRequested, cancelRes.State)
			close(release)

			var dr deliverResult
			select {
			case dr = <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for DeliverPrompt")
			}
			require.NoError(t, dr.err)
			row := getRow(t, h.st, promptID)
			mu.Lock()
			stillAccepted := accepted
			mu.Unlock()
			if abortOK {
				require.Equal(t, jobs.DeliveryOutcomeWithdrawn, dr.res.Outcome)
				require.Equal(t, store.OutboxStateWithdrawn, row.DeliveryState)
				require.False(t, stillAccepted)
				require.Equal(t, 1, h.comp.count())
				require.Equal(t, EventStateWithdrawn, h.pub.last().State)
			} else {
				require.Equal(t, jobs.DeliveryOutcomeSubmitted, dr.res.Outcome)
				require.Equal(t, store.OutboxStateSubmitted, row.DeliveryState)
				require.True(t, stillAccepted)
				require.Equal(t, 0, h.comp.count())
				last := h.pub.last()
				require.Equal(t, EventStateSubmitted, last.State)
				require.True(t, last.LateDelivery)
			}
		})
	}
}
