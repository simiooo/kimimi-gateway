package delivery

import (
	"encoding/json"
	"errors"
	"math/rand"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestReplaceFileIDInBodyNestedAndMultiple(t *testing.T) {
	body := `{
		"prompt_id": "p1",
		"content": [
			{"type":"image","source":{"kind":"file","file_id":"f-old"}},
			{"type":"text","text":"hello"},
			{"type":"file","file_id":"f-old"},
			{"file_id":"other"}
		]
	}`
	out, err := ReplaceFileIDInBody([]byte(body), "f-old", "f-new")
	require.NoError(t, err)
	var doc map[string]any
	require.NoError(t, json.Unmarshal(out, &doc))
	content := doc["content"].([]any)
	require.Equal(t, "f-new", content[0].(map[string]any)["source"].(map[string]any)["file_id"])
	require.Equal(t, "f-new", content[2].(map[string]any)["file_id"])
	require.Equal(t, "other", content[3].(map[string]any)["file_id"])
	require.Equal(t, "p1", doc["prompt_id"])
}

func TestReplaceFileIDInBodyNoOccurrenceReturnsOriginal(t *testing.T) {
	body := []byte(`{"prompt_id":"p1",  "content":[]}`)
	out, err := ReplaceFileIDInBody(body, "f-missing", "f-new")
	require.NoError(t, err)
	require.Equal(t, string(body), string(out))
}

func TestReplaceFileIDInBodyValidationAndInvalidJSON(t *testing.T) {
	_, err := ReplaceFileIDInBody([]byte(`{}`), "", "f-new")
	require.Error(t, err)
	_, err = ReplaceFileIDInBody([]byte(`{}`), "f-old", "")
	require.Error(t, err)
	_, err = ReplaceFileIDInBody([]byte(`{not json`), "f-old", "f-new")
	require.Error(t, err)
}

func TestReplaceFileIDInBodySameIDReturnsCopy(t *testing.T) {
	body := []byte(`{"file_id":"same"}`)
	out, err := ReplaceFileIDInBody(body, "same", "same")
	require.NoError(t, err)
	require.Equal(t, string(body), string(out))
	require.NotSame(t, &body[0], &out[0])
}

func TestPromptRetryDelayScheduleAndBounds(t *testing.T) {
	base := []time.Duration{2 * time.Second, 5 * time.Second, 15 * time.Second, 30 * time.Second}
	rng := rand.New(rand.NewSource(42))
	for attempt := 1; attempt <= 4; attempt++ {
		wantBase := base[attempt-1]
		for i := 0; i < 200; i++ {
			d := PromptRetryDelay(attempt, rng)
			require.GreaterOrEqual(t, d, wantBase, "attempt %d", attempt)
			require.LessOrEqual(t, d, wantBase+wantBase/5, "attempt %d", attempt)
		}
	}
}

func TestPromptRetryDelayEdgeAttemptsAndNilRandom(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	for _, attempt := range []int{-5, -1, 0} {
		d := PromptRetryDelay(attempt, rng)
		require.GreaterOrEqual(t, d, 2*time.Second)
		require.LessOrEqual(t, d, 2*time.Second+2*time.Second/5)
	}
	for _, attempt := range []int{5, 6, 100} {
		d := PromptRetryDelay(attempt, rng)
		require.GreaterOrEqual(t, d, 30*time.Second)
		require.LessOrEqual(t, d, 30*time.Second+30*time.Second/5)
	}
	require.Equal(t, 2*time.Second, PromptRetryDelay(1, nil))
	require.Equal(t, 5*time.Second, PromptRetryDelay(2, nil))
	require.Equal(t, 15*time.Second, PromptRetryDelay(3, nil))
	require.Equal(t, 30*time.Second, PromptRetryDelay(4, nil))
}

func TestClassifyPutResultSuccessAndAborted(t *testing.T) {
	cases := []struct {
		name string
		res  UpstreamCallResult
		err  error
		want putKind
	}{
		{"success", ackSubmitted("turn"), nil, putKindSuccess},
		{"aborted_true", ackAbortedCached(), nil, putKindAbortedFalse},
		{"submitted_false", ackSubmittedFalse(), nil, putKindAbortedFalse},
		{"status_aborted", okEnvelope(map[string]any{"status": "aborted"}), nil, putKindAbortedFalse},
		{"http410_code41003", errEnvelope(410, 41003, "expired"), nil, putKindFileExpired},
		{"http404_code40407", errEnvelope(404, 40407, "missing"), nil, putKindFileExpired},
		{"http400_code40113", errEnvelope(400, 40113, "model"), nil, putKindPermanent},
		{"http409_code40927", errEnvelope(409, 40927, "conflict"), nil, putKindPermanent},
		{"http403_code42010", errEnvelope(403, 42010, "forbidden"), nil, putKindPermanent},
		{"http408", errEnvelope(408, 0, "timeout"), nil, putKindRetryable},
		{"http429", errEnvelope(429, 0, "limited"), nil, putKindRetryable},
		{"http429_code42901", errEnvelope(429, 42901, "ban"), nil, putKindRetryable},
		{"http500", errEnvelope(500, 50001, "internal"), nil, putKindRetryable},
		{"http502", errEnvelope(502, 0, "bad gateway"), nil, putKindRetryable},
		{"http503", errEnvelope(503, 0, "unavailable"), nil, putKindRetryable},
		{"http504", errEnvelope(504, 0, "gateway timeout"), nil, putKindRetryable},
		{"http400_code0", errEnvelope(400, 0, "bad request"), nil, putKindPermanent},
		{"transport_error", UpstreamCallResult{}, errors.New("timeout"), putKindRetryable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := classifyPutResult(tc.res, tc.err)
			require.Equal(t, tc.want, d.kind)
		})
	}
}

func TestClassifyPutResultAcceptedAsParsed(t *testing.T) {
	d := classifyPutResult(okEnvelope(map[string]any{"submitted": true, "accepted_as": "queue"}), nil)
	require.Equal(t, putKindSuccess, d.kind)
	require.Equal(t, "queue", d.acceptedAs)
	// Envelope decoded from RawBody only.
	d = classifyPutResult(UpstreamCallResult{
		HTTPStatus: http.StatusOK,
		RawBody:    []byte(`{"code":0,"msg":"ok","data":{"submitted":true,"accepted_as":"steer"}}`),
	}, nil)
	require.Equal(t, putKindSuccess, d.kind)
	require.Equal(t, "steer", d.acceptedAs)
}

func TestSanitizeErrorMessageTruncates(t *testing.T) {
	long := string(make([]byte, MaxErrorMessageRunes+50))
	require.LessOrEqual(t, len([]rune(sanitizeErrorMessage(long))), MaxErrorMessageRunes)
	require.Equal(t, "a b c", sanitizeErrorMessage("  a\nb\t\tc  "))
	require.Equal(t, "", sanitizeErrorMessage(""))
}

func TestConfigDefaultsApplied(t *testing.T) {
	h := newHarness(t, Config{})
	require.Equal(t, DefaultMaxAttempts, h.orch.cfg.MaxAttempts)
	require.Equal(t, DefaultIntentTTLMs, h.orch.cfg.IntentTTLDefaultMs)
	require.Equal(t, DefaultReconcileTimeout, h.orch.cfg.ReconcileTimeout)
	require.Equal(t, DefaultRequestTimeout, h.orch.cfg.RequestTimeout)
	require.Equal(t, DefaultMaxBodyRebuilds, h.orch.cfg.MaxBodyRebuilds)
	require.NotNil(t, h.orch.cfg.NowMs)
	require.NotNil(t, h.orch.logger)
}

func TestDeliverPromptNilOrchestratorAndUpstreamErrors(t *testing.T) {
	var nilOrch *Orchestrator
	_, err := nilOrch.DeliverPrompt(nil, "p")
	require.Error(t, err)
	st := newTestStore(t)
	orch := NewOrchestrator(st.Bun(), nil, defaultTestConfig())
	_, err = orch.DeliverPrompt(nil, "p")
	require.Error(t, err)
}

func TestDeliverPromptEmptyTerminalOutcomeContract(t *testing.T) {
	// Orchestrator never returns an empty outcome on success.
	h := newHarness(t, defaultTestConfig())
	seedOutbox(t, h.st, outboxSeed{PromptID: "p-contract"})
	res, err := h.orch.DeliverPrompt(nil, "p-contract")
	require.NoError(t, err)
	require.NotEmpty(t, res.Outcome)
}
