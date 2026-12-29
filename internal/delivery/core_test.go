package delivery

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/simiooo/kimimi-gateway/internal/jobs"
	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/stretchr/testify/require"
)

func TestDeliverPromptCheckpoint1TerminalStates(t *testing.T) {
	cases := []struct {
		state   string
		outcome jobs.DeliveryOutcome
	}{
		{store.OutboxStateWithdrawn, jobs.DeliveryOutcomeWithdrawn},
		{store.OutboxStateSubmitted, jobs.DeliveryOutcomeSubmitted},
		{store.OutboxStateExpiredToDraft, jobs.DeliveryOutcomeExpiredToDraft},
		{store.OutboxStateFailed, jobs.DeliveryOutcomeFailed},
	}
	for _, tc := range cases {
		t.Run(tc.state, func(t *testing.T) {
			h := newHarness(t, defaultTestConfig())
			seedOutbox(t, h.st, outboxSeed{PromptID: "p1", DeliveryState: tc.state})
			res, err := h.orch.DeliverPrompt(context.Background(), "p1")
			require.NoError(t, err)
			require.Equal(t, tc.outcome, res.Outcome)
			require.Equal(t, 0, h.up.putCount())
			require.Equal(t, 0, h.comp.count())
			require.Empty(t, h.pub.all())
		})
	}
}

func TestDeliverPromptCheckpoint1WithdrawnNoUpstreamCall(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-withdrawn", DeliveryState: store.OutboxStateWithdrawn})
	res, err := h.orch.DeliverPrompt(context.Background(), "p-withdrawn")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeWithdrawn, res.Outcome)
	require.Equal(t, 0, h.up.putCount())
	prompts, turns := h.up.counts()
	require.Equal(t, 0, prompts)
	require.Equal(t, 0, turns)
}

func TestDeliverPromptNotFoundReturnsNoRetryOutcome(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	res, err := h.orch.DeliverPrompt(context.Background(), "missing")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeWithdrawn, res.Outcome)
	require.Equal(t, 0, h.up.putCount())
}

func TestDeliverPromptSuccessFirstAttempt(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	seedOutbox(t, h.st, outboxSeed{PromptID: "p1", BodyJSON: `{"prompt_id":"p1","content":[]}`})
	h.up.putFn = func(ctx context.Context, sessionID, upstreamID string, body []byte, n int) (UpstreamCallResult, error) {
		return ackSubmitted("turn"), nil
	}
	res, err := h.orch.DeliverPrompt(context.Background(), "p1")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeSubmitted, res.Outcome)

	row := getRow(t, h.st, "p1")
	require.Equal(t, store.OutboxStateSubmitted, row.DeliveryState)
	require.NotNil(t, row.AcceptedAs)
	require.Equal(t, "turn", *row.AcceptedAs)
	require.Equal(t, int64(1), row.AttemptCount)

	puts := h.up.putCalls()
	require.Len(t, puts, 1)
	require.Equal(t, "sess-1", puts[0].SessionID)
	require.Equal(t, "p1", puts[0].UpstreamPromptID)
	require.Equal(t, `{"prompt_id":"p1","content":[]}`, string(puts[0].Body))
	require.Equal(t, 0, h.comp.count())

	ev := h.pub.last()
	require.Equal(t, "p1", ev.PromptID)
	require.Equal(t, "sess-1", ev.SessionID)
	require.Equal(t, "main", ev.AgentID)
	require.Equal(t, EventStateSubmitted, ev.State)
	require.Equal(t, "turn", ev.AcceptedAs)
	require.Equal(t, 1, ev.Attempt)
	require.Equal(t, 5, ev.MaxAttempts)
	require.False(t, ev.LateDelivery)
}

func TestDeliverPromptUsesSeparateUpstreamPromptID(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	seedOutbox(t, h.st, outboxSeed{PromptID: "business-id", UpstreamPromptID: "upstream-id-1"})
	res, err := h.orch.DeliverPrompt(context.Background(), "business-id")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeSubmitted, res.Outcome)
	puts := h.up.putCalls()
	require.Len(t, puts, 1)
	require.Equal(t, "upstream-id-1", puts[0].UpstreamPromptID)
	row := getRow(t, h.st, "business-id")
	require.Equal(t, "business-id", row.PromptID)
	require.Equal(t, "upstream-id-1", row.UpstreamPromptID)
}

func TestDeliverPromptFixedBodyBytesOnRetry(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	rawBody := `{"z": 1,   "a":"hello", "prompt_id": "p-fixed"}`
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-fixed", BodyJSON: rawBody})
	h.up.putFn = func(ctx context.Context, sessionID, upstreamID string, body []byte, n int) (UpstreamCallResult, error) {
		if n == 1 {
			return errEnvelope(503, 0, "service unavailable"), nil
		}
		return ackSubmitted("queue"), nil
	}

	res, err := h.orch.DeliverPrompt(context.Background(), "p-fixed")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeRetry, res.Outcome)
	h.requireState(t, "p-fixed", store.OutboxStateDispatching)
	require.Equal(t, int64(1), getRow(t, h.st, "p-fixed").AttemptCount)
	require.Equal(t, []string{EventStateRetrying}, h.pub.states())
	require.Equal(t, 0, h.comp.count())

	res, err = h.orch.DeliverPrompt(context.Background(), "p-fixed")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeSubmitted, res.Outcome)

	puts := h.up.putCalls()
	require.Len(t, puts, 2)
	require.Equal(t, puts[0].Body, puts[1].Body, "body bytes must be fixed across retries")
	require.Equal(t, rawBody, string(puts[0].Body))
	require.Equal(t, puts[0].UpstreamPromptID, puts[1].UpstreamPromptID)
	row := getRow(t, h.st, "p-fixed")
	require.Equal(t, store.OutboxStateSubmitted, row.DeliveryState)
	require.Equal(t, int64(1), row.BodyRev)
	require.Equal(t, rawBody, row.BodyJSON)
	require.Equal(t, int64(2), row.AttemptCount)
	require.Equal(t, 0, h.comp.count())
	require.Equal(t, []string{EventStateRetrying, EventStateSubmitted}, h.pub.states())
	require.Equal(t, 1, h.pub.all()[0].Attempt)
	require.Equal(t, 2, h.pub.all()[1].Attempt)
}

func TestDeliverPromptTimeoutThenReconcileQueued(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-recon"})
	upstreamQueued := []string{}
	var mu sync.Mutex
	h.up.putFn = func(ctx context.Context, sessionID, upstreamID string, body []byte, n int) (UpstreamCallResult, error) {
		mu.Lock()
		upstreamQueued = append(upstreamQueued, upstreamID)
		mu.Unlock()
		return UpstreamCallResult{}, context.DeadlineExceeded
	}
	res, err := h.orch.DeliverPrompt(context.Background(), "p-recon")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeRetry, res.Outcome)
	require.Equal(t, 1, h.up.putCount())

	h.up.getPromptsF = func(ctx context.Context, sessionID string) (UpstreamCallResult, error) {
		mu.Lock()
		defer mu.Unlock()
		return promptsResult("", upstreamQueued), nil
	}
	res, err = h.orch.DeliverPrompt(context.Background(), "p-recon")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeSubmitted, res.Outcome)
	require.Equal(t, 1, h.up.putCount(), "reconcile found prompt; second PUT must not be sent")
	row := getRow(t, h.st, "p-recon")
	require.Equal(t, store.OutboxStateSubmitted, row.DeliveryState)
	require.NotNil(t, row.AcceptedAs)
	require.Equal(t, "queue", *row.AcceptedAs)
	require.Equal(t, 0, h.comp.count())
	require.Equal(t, []string{EventStateRetrying, EventStateSubmitted}, h.pub.states())
}

func TestDeliverPromptTimeoutThenReconcileActive(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-active"})
	h.up.putFn = func(ctx context.Context, sessionID, upstreamID string, body []byte, n int) (UpstreamCallResult, error) {
		return UpstreamCallResult{}, context.DeadlineExceeded
	}
	res, err := h.orch.DeliverPrompt(context.Background(), "p-active")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeRetry, res.Outcome)

	h.up.getPromptsF = func(ctx context.Context, sessionID string) (UpstreamCallResult, error) {
		return promptsResult("p-active", nil), nil
	}
	res, err = h.orch.DeliverPrompt(context.Background(), "p-active")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeSubmitted, res.Outcome)
	require.Equal(t, 1, h.up.putCount())
	row := getRow(t, h.st, "p-active")
	require.Equal(t, "turn", *row.AcceptedAs)
}

func TestDeliverPromptTimeoutThenReconcileTurn(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-turn"})
	h.up.putFn = func(ctx context.Context, sessionID, upstreamID string, body []byte, n int) (UpstreamCallResult, error) {
		return UpstreamCallResult{}, errors.New("connection reset by peer")
	}
	res, err := h.orch.DeliverPrompt(context.Background(), "p-turn")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeRetry, res.Outcome)

	h.up.getTurnsF = func(ctx context.Context, sessionID, agentID string, pageSize int) (UpstreamCallResult, error) {
		return turnsResult("turn-9", []string{"p-turn"}), nil
	}
	res, err = h.orch.DeliverPrompt(context.Background(), "p-turn")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeSubmitted, res.Outcome)
	require.Equal(t, 1, h.up.putCount())
	_, turns := h.up.counts()
	require.Equal(t, 1, turns)
	row := getRow(t, h.st, "p-turn")
	require.Equal(t, "turn", *row.AcceptedAs)
}

func TestDeliverPromptReconcileErrorOnRetryDoesNotPut(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-rerr", DeliveryState: store.OutboxStateDispatching})
	setAttemptCount(t, h.st, "p-rerr", 1)
	h.up.getPromptsF = func(ctx context.Context, sessionID string) (UpstreamCallResult, error) {
		return UpstreamCallResult{}, errors.New("reconcile dial timeout")
	}
	res, err := h.orch.DeliverPrompt(context.Background(), "p-rerr")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeRetry, res.Outcome)
	require.Equal(t, 0, h.up.putCount())
	row := getRow(t, h.st, "p-rerr")
	require.Equal(t, int64(2), row.AttemptCount)
	require.Equal(t, "p-rerr", row.UpstreamPromptID)
	require.Equal(t, []string{EventStateRetrying}, h.pub.states())
	require.Equal(t, 0, h.comp.count())
}

func TestDeliverPromptReconcileErrorAtMaxAttemptsFails(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-rmax", DeliveryState: store.OutboxStateDispatching})
	setAttemptCount(t, h.st, "p-rmax", 4)
	h.up.getPromptsF = func(ctx context.Context, sessionID string) (UpstreamCallResult, error) {
		return UpstreamCallResult{}, errors.New("reconcile timeout")
	}
	res, err := h.orch.DeliverPrompt(context.Background(), "p-rmax")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeFailed, res.Outcome)
	require.Equal(t, 0, h.up.putCount())
	h.requireState(t, "p-rmax", store.OutboxStateFailed)
	require.Equal(t, 1, h.comp.count())
	require.Equal(t, CompensateReasonFailed, h.comp.records()[0].Reason)
	require.Equal(t, EventStateFailed, h.pub.last().State)
}

func TestDeliverPromptAbortedCacheRotatesUpstreamID(t *testing.T) {
	cfg := defaultTestConfig()
	h := newHarness(t, cfg, WithIDGenerator(sequentialIDGen("rot")))
	rawBody := `{"prompt_id":"p-abort","content":[{"type":"text","text":"hi"}]}`
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-abort", BodyJSON: rawBody})
	h.up.putFn = func(ctx context.Context, sessionID, upstreamID string, body []byte, n int) (UpstreamCallResult, error) {
		if n == 1 {
			return ackAbortedCached(), nil
		}
		return ackSubmitted("turn"), nil
	}

	res, err := h.orch.DeliverPrompt(context.Background(), "p-abort")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeRetry, res.Outcome)
	row := getRow(t, h.st, "p-abort")
	require.Equal(t, "p-abort", row.PromptID)
	require.Equal(t, "rot-01", row.UpstreamPromptID)
	require.Equal(t, rawBody, row.BodyJSON)
	require.Equal(t, int64(1), row.BodyRev)
	require.Equal(t, store.OutboxStateDispatching, row.DeliveryState)

	res, err = h.orch.DeliverPrompt(context.Background(), "p-abort")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeSubmitted, res.Outcome)

	puts := h.up.putCalls()
	require.Len(t, puts, 2)
	require.Equal(t, "p-abort", puts[0].UpstreamPromptID)
	require.Equal(t, "rot-01", puts[1].UpstreamPromptID)
	require.NotEqual(t, puts[0].UpstreamPromptID, puts[1].UpstreamPromptID)
	require.Equal(t, puts[0].Body, puts[1].Body)
	require.Equal(t, rawBody, string(puts[1].Body))
	row = getRow(t, h.st, "p-abort")
	require.Equal(t, store.OutboxStateSubmitted, row.DeliveryState)
	require.Equal(t, "p-abort", row.PromptID)
	require.Equal(t, int64(2), row.AttemptCount)
	require.Equal(t, 0, h.comp.count())
}

func TestDeliverPromptSubmittedFalseAtMaxAttemptsFails(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-false-max", DeliveryState: store.OutboxStateDispatching})
	setAttemptCount(t, h.st, "p-false-max", 4)
	h.up.putFn = func(ctx context.Context, sessionID, upstreamID string, body []byte, n int) (UpstreamCallResult, error) {
		return ackSubmittedFalse(), nil
	}
	res, err := h.orch.DeliverPrompt(context.Background(), "p-false-max")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeFailed, res.Outcome)
	h.requireState(t, "p-false-max", store.OutboxStateFailed)
	require.Equal(t, 1, h.comp.count())
	require.Equal(t, 1, h.up.putCount())
	require.Equal(t, EventStateFailed, h.pub.last().State)
}

func TestDeliverPromptAbortedFalseWithdrawRequestedDoesNotRotate(t *testing.T) {
	h := newHarness(t, defaultTestConfig(), WithIDGenerator(sequentialIDGen("rot")))
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-ab-wd"})
	h.up.putFn = func(ctx context.Context, sessionID, upstreamID string, body []byte, n int) (UpstreamCallResult, error) {
		setDeliveryState(t, h.st, "p-ab-wd", store.OutboxStateWithdrawRequested)
		return ackAbortedCached(), nil
	}
	res, err := h.orch.DeliverPrompt(context.Background(), "p-ab-wd")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeWithdrawn, res.Outcome)
	row := getRow(t, h.st, "p-ab-wd")
	require.Equal(t, store.OutboxStateWithdrawn, row.DeliveryState)
	require.Equal(t, "p-ab-wd", row.UpstreamPromptID, "must not rotate when user requested withdraw")
	require.Equal(t, 1, h.comp.count())
	require.Equal(t, CompensateReasonWithdrawn, h.comp.records()[0].Reason)
	require.Equal(t, EventStateWithdrawn, h.pub.last().State)
}

func TestDeliverPrompt41003ReuploadRebuildsBody(t *testing.T) {
	oldBody := `{"prompt_id":"p-file","content":[{"type":"image","source":{"kind":"file","file_id":"f-old"}}]}`
	h := newHarness(t, defaultTestConfig())
	reup := &fakeReuploader{fn: func(body []byte) ([]byte, bool, error) {
		newBody, err := ReplaceFileIDInBody(body, "f-old", "f-new")
		return newBody, true, err
	}}
	h.reup = reup
	h.orch.reuploader = reup
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-file", BodyJSON: oldBody})
	h.up.putFn = func(ctx context.Context, sessionID, upstreamID string, body []byte, n int) (UpstreamCallResult, error) {
		if n == 1 {
			return errEnvelope(410, 41003, "file expired"), nil
		}
		return ackSubmitted("turn"), nil
	}

	res, err := h.orch.DeliverPrompt(context.Background(), "p-file")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeRetry, res.Outcome)
	row := getRow(t, h.st, "p-file")
	require.Equal(t, int64(2), row.BodyRev)
	require.Contains(t, row.BodyJSON, "f-new")
	require.NotContains(t, row.BodyJSON, "f-old")
	require.Equal(t, store.OutboxStateDispatching, row.DeliveryState)
	require.Equal(t, 1, reup.callCount())

	res, err = h.orch.DeliverPrompt(context.Background(), "p-file")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeSubmitted, res.Outcome)
	puts := h.up.putCalls()
	require.Len(t, puts, 2)
	require.Equal(t, oldBody, string(puts[0].Body))
	require.NotEqual(t, string(puts[0].Body), string(puts[1].Body))
	require.Contains(t, string(puts[1].Body), "f-new")
	require.Equal(t, int64(2), getRow(t, h.st, "p-file").BodyRev)
	require.Equal(t, 1, reup.callCount())
	require.Equal(t, 0, h.comp.count())
	require.Equal(t, []string{EventStateRetrying, EventStateSubmitted}, h.pub.states())
}

func TestDeliverPrompt40407ReuploadRebuildsBody(t *testing.T) {
	oldBody := `{"prompt_id":"p-40407","content":[{"type":"file","file_id":"f1"}]}`
	h := newHarness(t, defaultTestConfig())
	reup := &fakeReuploader{fn: func(body []byte) ([]byte, bool, error) {
		newBody, err := ReplaceFileIDInBody(body, "f1", "f2")
		return newBody, true, err
	}}
	h.orch.reuploader = reup
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-40407", BodyJSON: oldBody})
	h.up.putFn = func(ctx context.Context, sessionID, upstreamID string, body []byte, n int) (UpstreamCallResult, error) {
		if n == 1 {
			return errEnvelope(404, 40407, "file not found"), nil
		}
		return ackSubmitted("turn"), nil
	}
	res, err := h.orch.DeliverPrompt(context.Background(), "p-40407")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeRetry, res.Outcome)
	require.Equal(t, int64(2), getRow(t, h.st, "p-40407").BodyRev)
	require.Equal(t, 1, reup.callCount())
}

func TestDeliverPrompt41003WithoutReuploaderFails(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-noreup"})
	h.up.putFn = func(ctx context.Context, sessionID, upstreamID string, body []byte, n int) (UpstreamCallResult, error) {
		return errEnvelope(410, 41003, "file expired"), nil
	}
	res, err := h.orch.DeliverPrompt(context.Background(), "p-noreup")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeFailed, res.Outcome)
	h.requireState(t, "p-noreup", store.OutboxStateFailed)
	row := getRow(t, h.st, "p-noreup")
	require.NotNil(t, row.LastErrorCode)
	require.Equal(t, 41003, *row.LastErrorCode)
	require.Equal(t, 1, h.comp.count())
	require.Equal(t, EventStateFailed, h.pub.last().State)
	require.Equal(t, 41003, h.pub.last().ErrorCode)
}

func TestDeliverPrompt41003ReuploadNoChangeFails(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	reup := &fakeReuploader{fn: func(body []byte) ([]byte, bool, error) {
		return body, false, nil
	}}
	h.orch.reuploader = reup
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-nochange"})
	h.up.putFn = func(ctx context.Context, sessionID, upstreamID string, body []byte, n int) (UpstreamCallResult, error) {
		return errEnvelope(410, 41003, "file expired"), nil
	}
	res, err := h.orch.DeliverPrompt(context.Background(), "p-nochange")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeFailed, res.Outcome)
	require.Equal(t, 1, reup.callCount())
	require.Equal(t, 1, h.comp.count())
	require.Equal(t, int64(1), getRow(t, h.st, "p-nochange").BodyRev)
}

func TestDeliverPrompt41003ReuploaderErrorFails(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	reup := &fakeReuploader{fn: func(body []byte) ([]byte, bool, error) {
		return nil, false, errors.New("upload service down")
	}}
	h.orch.reuploader = reup
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-reuperr"})
	h.up.putFn = func(ctx context.Context, sessionID, upstreamID string, body []byte, n int) (UpstreamCallResult, error) {
		return errEnvelope(410, 41003, "file expired"), nil
	}
	res, err := h.orch.DeliverPrompt(context.Background(), "p-reuperr")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeFailed, res.Outcome)
	require.Equal(t, 1, reup.callCount())
	require.Equal(t, 1, h.comp.count())
}

func TestDeliverPrompt41003RespectsMaxBodyRebuilds(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	reup := &fakeReuploader{fn: func(body []byte) ([]byte, bool, error) {
		return []byte(`{"changed":true}`), true, nil
	}}
	h.orch.reuploader = reup
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-maxrev"})
	setBodyRev(t, h.st, "p-maxrev", 3) // 1 initial + 2 rebuilds already used
	h.up.putFn = func(ctx context.Context, sessionID, upstreamID string, body []byte, n int) (UpstreamCallResult, error) {
		return errEnvelope(410, 41003, "file expired"), nil
	}
	res, err := h.orch.DeliverPrompt(context.Background(), "p-maxrev")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeFailed, res.Outcome)
	require.Equal(t, 0, reup.callCount())
	require.Equal(t, 1, h.comp.count())
}

func TestDeliverPromptTimeoutNeverCallsReuploader(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	reup := &fakeReuploader{fn: func(body []byte) ([]byte, bool, error) {
		return []byte(`{"should":"not"}`), true, nil
	}}
	h.orch.reuploader = reup
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-timeout-reup"})
	h.up.putFn = func(ctx context.Context, sessionID, upstreamID string, body []byte, n int) (UpstreamCallResult, error) {
		return UpstreamCallResult{}, context.DeadlineExceeded
	}
	res, err := h.orch.DeliverPrompt(context.Background(), "p-timeout-reup")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeRetry, res.Outcome)
	require.Equal(t, 0, reup.callCount(), "timeout must never rewrite fixed body bytes")
	require.Equal(t, int64(1), getRow(t, h.st, "p-timeout-reup").BodyRev)
	require.Equal(t, 0, h.comp.count())
}

func TestDeliverPromptPermanentError40113FailsImmediately(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-40113"})
	h.up.putFn = func(ctx context.Context, sessionID, upstreamID string, body []byte, n int) (UpstreamCallResult, error) {
		return errEnvelope(400, 40113, "model not configured"), nil
	}
	res, err := h.orch.DeliverPrompt(context.Background(), "p-40113")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeFailed, res.Outcome)
	require.Equal(t, 1, h.up.putCount())
	row := getRow(t, h.st, "p-40113")
	require.Equal(t, store.OutboxStateFailed, row.DeliveryState)
	require.NotNil(t, row.LastErrorCode)
	require.Equal(t, 40113, *row.LastErrorCode)
	require.Equal(t, 1, h.comp.count())
	require.Equal(t, EventStateFailed, h.pub.last().State)
	require.Equal(t, 40113, h.pub.last().ErrorCode)
	require.Contains(t, h.pub.last().ErrorMessage, "model not configured")

	// Re-invoking on a terminal row must not call upstream or compensate again.
	res, err = h.orch.DeliverPrompt(context.Background(), "p-40113")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeFailed, res.Outcome)
	require.Equal(t, 1, h.up.putCount())
	require.Equal(t, 1, h.comp.count())
	require.Len(t, h.pub.all(), 1)
}

func TestDeliverPromptPermanentErrorCodes(t *testing.T) {
	codes := []int{40001, 40401, 40927, 42010}
	for _, code := range codes {
		t.Run(intCodeName(code), func(t *testing.T) {
			h := newHarness(t, defaultTestConfig())
			seedOutbox(t, h.st, outboxSeed{PromptID: "p-perm"})
			h.up.putFn = func(ctx context.Context, sessionID, upstreamID string, body []byte, n int) (UpstreamCallResult, error) {
				return errEnvelope(409, code, "upstream rejection"), nil
			}
			res, err := h.orch.DeliverPrompt(context.Background(), "p-perm")
			require.NoError(t, err)
			require.Equal(t, jobs.DeliveryOutcomeFailed, res.Outcome)
			require.Equal(t, 1, h.up.putCount())
			row := getRow(t, h.st, "p-perm")
			require.Equal(t, store.OutboxStateFailed, row.DeliveryState)
			require.NotNil(t, row.LastErrorCode)
			require.Equal(t, code, *row.LastErrorCode)
			require.Equal(t, 1, h.comp.count())
			require.Equal(t, code, h.pub.last().ErrorCode)
		})
	}
}

func TestDeliverPromptRetryableStatuses(t *testing.T) {
	cases := []struct {
		name   string
		result UpstreamCallResult
		err    error
	}{
		{"http408", errEnvelope(408, 0, "request timeout"), nil},
		{"http429", errEnvelope(429, 0, "too many requests"), nil},
		{"http500", errEnvelope(500, 50001, "internal error"), nil},
		{"http502", errEnvelope(502, 0, "bad gateway"), nil},
		{"http503", errEnvelope(503, 0, "service unavailable"), nil},
		{"http504", errEnvelope(504, 0, "gateway timeout"), nil},
		{"code42901", errEnvelope(429, 42901, "auth ban"), nil},
		{"connectionError", UpstreamCallResult{}, errors.New("connection reset by peer")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := defaultTestConfig()
			cfg.MaxAttempts = 2
			h := newHarness(t, cfg)
			seedOutbox(t, h.st, outboxSeed{PromptID: "p-transient"})
			h.up.putFn = func(ctx context.Context, sessionID, upstreamID string, body []byte, n int) (UpstreamCallResult, error) {
				return tc.result, tc.err
			}
			res, err := h.orch.DeliverPrompt(context.Background(), "p-transient")
			require.NoError(t, err)
			require.Equal(t, jobs.DeliveryOutcomeRetry, res.Outcome)
			h.requireState(t, "p-transient", store.OutboxStateDispatching)
			require.Equal(t, 0, h.comp.count())

			res, err = h.orch.DeliverPrompt(context.Background(), "p-transient")
			require.NoError(t, err)
			require.Equal(t, jobs.DeliveryOutcomeFailed, res.Outcome)
			h.requireState(t, "p-transient", store.OutboxStateFailed)
			require.Equal(t, 2, h.up.putCount())
			require.Equal(t, 1, h.comp.count())
			require.Equal(t, []string{EventStateRetrying, EventStateFailed}, h.pub.states())
		})
	}
}

func TestDeliverPromptReachesMaxAttemptsDefaultFive(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-max5"})
	h.up.putFn = func(ctx context.Context, sessionID, upstreamID string, body []byte, n int) (UpstreamCallResult, error) {
		return errEnvelope(503, 0, "service unavailable"), nil
	}
	for i := 1; i <= 4; i++ {
		res, err := h.orch.DeliverPrompt(context.Background(), "p-max5")
		require.NoError(t, err)
		require.Equal(t, jobs.DeliveryOutcomeRetry, res.Outcome)
		h.requireState(t, "p-max5", store.OutboxStateDispatching)
		require.Equal(t, int64(i), getRow(t, h.st, "p-max5").AttemptCount)
		require.Equal(t, 0, h.comp.count())
	}
	res, err := h.orch.DeliverPrompt(context.Background(), "p-max5")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeFailed, res.Outcome)
	row := getRow(t, h.st, "p-max5")
	require.Equal(t, store.OutboxStateFailed, row.DeliveryState)
	require.Equal(t, int64(5), row.AttemptCount)
	require.Equal(t, 5, h.up.putCount())
	require.Equal(t, 1, h.comp.count())
	require.Equal(t, CompensateReasonFailed, h.comp.records()[0].Reason)

	evs := h.pub.all()
	require.Len(t, evs, 5)
	for i := 0; i < 4; i++ {
		require.Equal(t, EventStateRetrying, evs[i].State)
		require.Equal(t, i+1, evs[i].Attempt)
		require.Equal(t, 5, evs[i].MaxAttempts)
	}
	require.Equal(t, EventStateFailed, evs[4].State)
	require.Equal(t, 5, evs[4].Attempt)

	// No further retries after terminal failed.
	res, err = h.orch.DeliverPrompt(context.Background(), "p-max5")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeFailed, res.Outcome)
	require.Equal(t, 5, h.up.putCount())
	require.Equal(t, 1, h.comp.count())
}

func TestDeliverPromptTTLExpiredPending(t *testing.T) {
	cfg := defaultTestConfig()
	cfg.NowMs = func() int64 { return 100000 }
	h := newHarness(t, cfg)
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-expired", IntentTTLMs: 50000, CreatedAtMs: 1000})
	res, err := h.orch.DeliverPrompt(context.Background(), "p-expired")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeExpiredToDraft, res.Outcome)
	require.Equal(t, 0, h.up.putCount())
	row := getRow(t, h.st, "p-expired")
	require.Equal(t, store.OutboxStateExpiredToDraft, row.DeliveryState)
	require.Equal(t, 1, h.comp.count())
	rec := h.comp.records()[0]
	require.Equal(t, CompensateReasonExpiredToDraft, rec.Reason)
	require.Equal(t, store.OutboxStateExpiredToDraft, rec.State)
	require.Equal(t, EventStateExpiredToDraft, h.pub.last().State)
}

func TestDeliverPromptTTLDefaultWhenZero(t *testing.T) {
	cfg := defaultTestConfig()
	cfg.IntentTTLDefaultMs = 1800000
	cfg.NowMs = func() int64 { return 1900000 }
	h := newHarness(t, cfg)
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-ttl0", CreatedAtMs: 1000, IntentTTLMs: 1})
	setIntentTTL(t, h.st, "p-ttl0", 0)
	res, err := h.orch.DeliverPrompt(context.Background(), "p-ttl0")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeExpiredToDraft, res.Outcome)
	require.Equal(t, 0, h.up.putCount())
	require.Equal(t, 1, h.comp.count())
}

func TestDeliverPromptTTLNotExpiredWhenZeroAndWithinDefault(t *testing.T) {
	cfg := defaultTestConfig()
	cfg.IntentTTLDefaultMs = 1800000
	cfg.NowMs = func() int64 { return 100000 }
	h := newHarness(t, cfg)
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-ttl0-fresh", CreatedAtMs: 1000, IntentTTLMs: 1})
	setIntentTTL(t, h.st, "p-ttl0-fresh", 0)
	res, err := h.orch.DeliverPrompt(context.Background(), "p-ttl0-fresh")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeSubmitted, res.Outcome)
	require.Equal(t, 1, h.up.putCount())
}

func TestDeliverPromptTTLExpiredDispatchingRetry(t *testing.T) {
	cfg := defaultTestConfig()
	cfg.NowMs = func() int64 { return 100000 }
	h := newHarness(t, cfg)
	seedOutbox(t, h.st, outboxSeed{
		PromptID:      "p-exp-disp",
		DeliveryState: store.OutboxStateDispatching,
		IntentTTLMs:   50000,
		CreatedAtMs:   1000,
	})
	setAttemptCount(t, h.st, "p-exp-disp", 2)
	res, err := h.orch.DeliverPrompt(context.Background(), "p-exp-disp")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeExpiredToDraft, res.Outcome)
	require.Equal(t, 0, h.up.putCount())
	require.Equal(t, 1, h.comp.count())
	require.Equal(t, EventStateExpiredToDraft, h.pub.last().State)
}

func TestDeliverPromptRequestTimeoutBoundsPut(t *testing.T) {
	cfg := defaultTestConfig()
	cfg.RequestTimeout = 40 * time.Millisecond
	h := newHarness(t, cfg)
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-put-timeout"})
	h.up.putFn = func(ctx context.Context, sessionID, upstreamID string, body []byte, n int) (UpstreamCallResult, error) {
		<-ctx.Done()
		return UpstreamCallResult{}, ctx.Err()
	}
	start := time.Now()
	res, err := h.orch.DeliverPrompt(context.Background(), "p-put-timeout")
	elapsed := time.Since(start)
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeRetry, res.Outcome)
	require.Less(t, elapsed, 500*time.Millisecond)
	require.Equal(t, 1, h.up.putCount())
	require.Equal(t, []string{EventStateRetrying}, h.pub.states())
}

func TestDeliverPromptReconcileTimeoutBoundsReconcile(t *testing.T) {
	cfg := defaultTestConfig()
	cfg.ReconcileTimeout = 40 * time.Millisecond
	h := newHarness(t, cfg)
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-recon-timeout", DeliveryState: store.OutboxStateDispatching})
	setAttemptCount(t, h.st, "p-recon-timeout", 1)
	h.up.getPromptsF = func(ctx context.Context, sessionID string) (UpstreamCallResult, error) {
		<-ctx.Done()
		return UpstreamCallResult{}, ctx.Err()
	}
	start := time.Now()
	res, err := h.orch.DeliverPrompt(context.Background(), "p-recon-timeout")
	elapsed := time.Since(start)
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeRetry, res.Outcome)
	require.Less(t, elapsed, 500*time.Millisecond)
	require.Equal(t, 0, h.up.putCount())
	require.Equal(t, int64(2), getRow(t, h.st, "p-recon-timeout").AttemptCount)
}

func TestDeliverPromptPublisherPanicRecovered(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	h.pub.panicOnPublish = true
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-panic"})
	res, err := h.orch.DeliverPrompt(context.Background(), "p-panic")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeSubmitted, res.Outcome)
	h.requireState(t, "p-panic", store.OutboxStateSubmitted)
	require.Len(t, h.pub.all(), 1)
}

func TestDeliverPromptEventSanitizesErrorMessage(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-sanitize"})
	h.up.putFn = func(ctx context.Context, sessionID, upstreamID string, body []byte, n int) (UpstreamCallResult, error) {
		return errEnvelope(400, 40001, "bad\nparam\tsecret"), nil
	}
	res, err := h.orch.DeliverPrompt(context.Background(), "p-sanitize")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeFailed, res.Outcome)
	ev := h.pub.last()
	require.Equal(t, "bad param secret", ev.ErrorMessage)
	require.False(t, strings.ContainsAny(ev.ErrorMessage, "\n\r\t"))
}

func TestDeliverPromptCompensatorErrorDoesNotBlockFailure(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	h.comp.err = errors.New("crdt room unavailable")
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-comp-err"})
	h.up.putFn = func(ctx context.Context, sessionID, upstreamID string, body []byte, n int) (UpstreamCallResult, error) {
		return errEnvelope(400, 40113, "model not configured"), nil
	}
	res, err := h.orch.DeliverPrompt(context.Background(), "p-comp-err")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeFailed, res.Outcome)
	h.requireState(t, "p-comp-err", store.OutboxStateFailed)
	require.Equal(t, 1, h.comp.count())
}

func TestDeliverPromptConcurrentExpireSingleCompensation(t *testing.T) {
	cfg := defaultTestConfig()
	cfg.NowMs = func() int64 { return 100000 }
	h := newHarness(t, cfg)
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-race-exp", IntentTTLMs: 50000, CreatedAtMs: 1000})
	const n = 10
	var wg sync.WaitGroup
	outcomes := make(chan jobs.DeliveryOutcome, n)
	errs := make(chan error, n)
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			res, err := h.orch.DeliverPrompt(context.Background(), "p-race-exp")
			if err != nil {
				errs <- err
				return
			}
			outcomes <- res.Outcome
		}()
	}
	close(start)
	wg.Wait()
	close(outcomes)
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	for out := range outcomes {
		require.Equal(t, jobs.DeliveryOutcomeExpiredToDraft, out)
	}
	require.Equal(t, 0, h.up.putCount())
	require.Equal(t, 1, h.comp.count())
	h.requireState(t, "p-race-exp", store.OutboxStateExpiredToDraft)
	require.Len(t, h.pub.all(), 1)
}

func TestDeliverPromptAndSweepRaceSingleCompensation(t *testing.T) {
	cfg := defaultTestConfig()
	cfg.NowMs = func() int64 { return 100000 }
	h := newHarness(t, cfg)
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-race-sweep", IntentTTLMs: 50000, CreatedAtMs: 1000})
	var wg sync.WaitGroup
	errs := make(chan error, 10)
	start := make(chan struct{})
	for i := 0; i < 10; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if i%2 == 0 {
				_, err := h.orch.DeliverPrompt(context.Background(), "p-race-sweep")
				if err != nil {
					errs <- err
				}
				return
			}
			if _, err := h.orch.SweepExpiredIntents(context.Background(), 10); err != nil {
				errs <- err
			}
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.Equal(t, 0, h.up.putCount())
	require.Equal(t, 1, h.comp.count())
	h.requireState(t, "p-race-sweep", store.OutboxStateExpiredToDraft)
	require.Len(t, h.pub.all(), 1)
}

func TestDeliverPromptWithdrawRequestedCheckpointNoPut(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-wr", DeliveryState: store.OutboxStateWithdrawRequested})
	h.up.abortFn = func(ctx context.Context, sessionID, upstreamID string) (UpstreamCallResult, error) {
		return okEnvelope(map[string]any{"aborted": true}), nil
	}
	res, err := h.orch.DeliverPrompt(context.Background(), "p-wr")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeWithdrawn, res.Outcome)
	require.Equal(t, 0, h.up.putCount())
	require.Equal(t, 1, h.up.abortCount())
	require.Equal(t, 1, h.comp.count())
	h.requireState(t, "p-wr", store.OutboxStateWithdrawn)
	require.Equal(t, EventStateWithdrawn, h.pub.last().State)
}

func TestDeliverPromptWithdrawRequestedUnresolvedReturnsRetry(t *testing.T) {
	h := newHarness(t, defaultTestConfig())
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-wr-retry", DeliveryState: store.OutboxStateWithdrawRequested})
	h.up.getPromptsF = func(ctx context.Context, sessionID string) (UpstreamCallResult, error) {
		return UpstreamCallResult{}, errors.New("reconcile unavailable")
	}
	res, err := h.orch.DeliverPrompt(context.Background(), "p-wr-retry")
	require.NoError(t, err)
	require.Equal(t, jobs.DeliveryOutcomeRetry, res.Outcome)
	require.Equal(t, 0, h.up.putCount())
	require.Equal(t, 0, h.comp.count())
	h.requireState(t, "p-wr-retry", store.OutboxStateWithdrawRequested)
}

func intCodeName(code int) string {
	switch code {
	case 40001:
		return "code40001"
	case 40401:
		return "code40401"
	case 40927:
		return "code40927"
	case 42010:
		return "code42010"
	default:
		return "code"
	}
}

func TestDeliverPromptBodyBytesEqualHelper(t *testing.T) {
	// Guard against accidental re-marshalling by verifying byte equality with
	// unusual whitespace and key ordering.
	body := "{ \"b\": 2 , \"a\": [1, 2] }"
	h := newHarness(t, defaultTestConfig())
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-bytes", BodyJSON: body})
	h.up.putFn = func(ctx context.Context, sessionID, upstreamID string, b []byte, n int) (UpstreamCallResult, error) {
		if n == 1 {
			return errEnvelope(502, 0, "bad gateway"), nil
		}
		return ackSubmitted("turn"), nil
	}
	_, err := h.orch.DeliverPrompt(context.Background(), "p-bytes")
	require.NoError(t, err)
	_, err = h.orch.DeliverPrompt(context.Background(), "p-bytes")
	require.NoError(t, err)
	puts := h.up.putCalls()
	require.Len(t, puts, 2)
	require.True(t, bytes.Equal([]byte(body), puts[0].Body))
	require.True(t, bytes.Equal(puts[0].Body, puts[1].Body))
}
