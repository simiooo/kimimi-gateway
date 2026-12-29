package delivery

import (
	"context"
	"errors"
	"testing"

	"github.com/simiooo/kimimi-gateway/internal/jobs"
	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/stretchr/testify/require"
)

func TestDeliverPromptPreflightRefreshChangesBodyBeforeFirstPut(t *testing.T) {
	oldBody := `{"prompt_id":"p-ref","content":[{"type":"image","source":{"kind":"file","file_id":"f-old"}}]}`
	h := newHarness(t, defaultTestConfig())
	ref := &fakeRefresher{fn: func(body []byte) ([]byte, bool, error) {
		newBody, err := ReplaceFileIDInBody(body, "f-old", "f-new")
		return newBody, true, err
	}}
	h.orch.refresher = ref
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-ref", BodyJSON: oldBody})
	res, err := h.orch.DeliverPrompt(context.Background(), "p-ref")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeSubmitted, res.Outcome)
	require.Equal(t, 1, ref.callCount())
	puts := h.up.putCalls()
	require.Len(t, puts, 1)
	require.Contains(t, string(puts[0].Body), "f-new")
	require.NotContains(t, string(puts[0].Body), "f-old")
	row := getRow(t, h.st, "p-ref")
	require.Equal(t, int64(2), row.BodyRev)
	require.Contains(t, row.BodyJSON, "f-new")
	require.Equal(t, store.OutboxStateSubmitted, row.DeliveryState)
}

func TestDeliverPromptPreflightRefreshNotCalledOnRetryAndErrorRetries(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	ref := &fakeRefresher{fn: func(body []byte) ([]byte, bool, error) {
		return nil, false, errors.New("attachment service down")
	}}
	h.orch.refresher = ref
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-ref-err"})
	res, err := h.orch.DeliverPrompt(context.Background(), "p-ref-err")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeRetry, res.Outcome)
	require.Equal(t, 0, h.up.putCount())
	require.Equal(t, 1, ref.callCount())
	require.Equal(t, int64(1), getRow(t, h.st, "p-ref-err").AttemptCount)
	h.requireState(t, "p-ref-err", store.OutboxStateDispatching)
	require.Equal(t, []string{EventStateRetrying}, h.pub.states())

	// Second attempt is no longer a first attempt: refresher must not be called.
	res, err = h.orch.DeliverPrompt(context.Background(), "p-ref-err")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeSubmitted, res.Outcome)
	require.Equal(t, 1, ref.callCount())
	require.Equal(t, 1, h.up.putCount())
	require.Equal(t, int64(1), getRow(t, h.st, "p-ref-err").BodyRev)
}

func TestDeliverPromptPreflightRefreshThenRetryKeepsNewBody(t *testing.T) {
	oldBody := `{"prompt_id":"p-ref-retry","content":[{"type":"file","file_id":"f1"}]}`
	h := newHarness(t, defaultTestConfig())
	ref := &fakeRefresher{fn: func(body []byte) ([]byte, bool, error) {
		newBody, err := ReplaceFileIDInBody(body, "f1", "f2")
		return newBody, true, err
	}}
	h.orch.refresher = ref
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-ref-retry", BodyJSON: oldBody})
	h.up.putFn = func(ctx context.Context, sessionID, upstreamID string, body []byte, n int) (UpstreamCallResult, error) {
		if n == 1 {
			return errEnvelope(503, 0, "service unavailable"), nil
		}
		return ackSubmitted("turn"), nil
	}
	res, err := h.orch.DeliverPrompt(context.Background(), "p-ref-retry")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeRetry, res.Outcome)
	require.Equal(t, int64(2), getRow(t, h.st, "p-ref-retry").BodyRev)
	require.Equal(t, 1, ref.callCount())

	res, err = h.orch.DeliverPrompt(context.Background(), "p-ref-retry")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeSubmitted, res.Outcome)
	require.Equal(t, 1, ref.callCount(), "refresher only runs on first attempt")
	puts := h.up.putCalls()
	require.Len(t, puts, 2)
	require.Equal(t, puts[0].Body, puts[1].Body)
	require.Contains(t, string(puts[1].Body), "f2")
	require.Equal(t, int64(2), getRow(t, h.st, "p-ref-retry").BodyRev)
}

func TestDeliverPromptPreflightRefreshNoChangeKeepsBody(t *testing.T) {
	body := `{"prompt_id":"p-ref-noop","content":[]}`
	h := newHarness(t, defaultTestConfig())
	ref := &fakeRefresher{fn: func(b []byte) ([]byte, bool, error) {
		return b, false, nil
	}}
	h.orch.refresher = ref
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-ref-noop", BodyJSON: body})
	res, err := h.orch.DeliverPrompt(context.Background(), "p-ref-noop")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeSubmitted, res.Outcome)
	require.Equal(t, 1, ref.callCount())
	puts := h.up.putCalls()
	require.Len(t, puts, 1)
	require.Equal(t, body, string(puts[0].Body))
	require.Equal(t, int64(1), getRow(t, h.st, "p-ref-noop").BodyRev)
}

func TestDeliverPromptPreflightRefreshEqualBytesNoBump(t *testing.T) {
	body := `{"prompt_id":"p-ref-eq","content":[]}`
	h := newHarness(t, defaultTestConfig())
	ref := &fakeRefresher{fn: func(b []byte) ([]byte, bool, error) {
		return append([]byte(nil), b...), true, nil
	}}
	h.orch.refresher = ref
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-ref-eq", BodyJSON: body})
	res, err := h.orch.DeliverPrompt(context.Background(), "p-ref-eq")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeSubmitted, res.Outcome)
	require.Equal(t, int64(1), getRow(t, h.st, "p-ref-eq").BodyRev)
}

func TestDeliverPromptPreflightRefreshErrorAtMaxAttemptsFails(t *testing.T) {
	cfg := defaultTestConfig()
	cfg.MaxAttempts = 1
	h := newHarness(t, cfg)
	ref := &fakeRefresher{fn: func(b []byte) ([]byte, bool, error) {
		return nil, false, errors.New("refresh failed")
	}}
	h.orch.refresher = ref
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-ref-max"})
	res, err := h.orch.DeliverPrompt(context.Background(), "p-ref-max")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeFailed, res.Outcome)
	require.Equal(t, 0, h.up.putCount())
	require.Equal(t, 1, h.comp.count())
	h.requireState(t, "p-ref-max", store.OutboxStateFailed)
	require.Equal(t, EventStateFailed, h.pub.last().State)
}
