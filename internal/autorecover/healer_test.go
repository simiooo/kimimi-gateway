package autorecover

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/stretchr/testify/require"
)

func TestB1ContinueSuccess(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	bridge := newFakeBridge()
	h, _ := newTestHealer(t, st, bridge, clock, nil)

	errObj := transientErr("upstream timeout")
	res, err := h.Trigger(ctx, TriggerRequest{SessionID: "s1", FailedTurnID: "turn-1", Err: errObj})
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Equal(t, ChannelB1Continue, res.Channel)
	require.Equal(t, StateSucceeded, res.State)
	require.Equal(t, "continued", res.Reason)
	require.Equal(t, 1, bridge.activeCalls())
	calls, puts, compacts, _ := bridge.counts()
	require.Equal(t, 1, calls)
	require.Equal(t, 0, puts)
	require.Equal(t, 0, compacts)

	expectedID := DeriveRecoveryID("s1", "main", "turn-1", errObj.Signature())
	require.Equal(t, expectedID, res.RecoveryID)
	rec, err := GetRecoveryRecord(ctx, st.Bun(), res.RecoveryID)
	require.NoError(t, err)
	require.Equal(t, ChannelB1Continue, rec.Channel)
	require.Equal(t, StateSucceeded, rec.State)
	require.Equal(t, "turn-1", rec.FailedTurnID)
	require.Equal(t, "s1", rec.SessionID)
	require.Equal(t, "main", rec.AgentID)
	require.Equal(t, errObj.Signature(), rec.Signature)
}

func TestB1Continue40901TreatedAsConvergedSuccess(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	bridge := newFakeBridge()
	bridge.setContinueFn(func(ctx context.Context, sessionID string) (int, int, error) {
		return 409, CodeSessionBusyContinue, nil
	})
	h, _ := newTestHealer(t, st, bridge, clock, nil)

	res, err := h.Trigger(ctx, TriggerRequest{SessionID: "s1", Err: transientErr("busy")})
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Equal(t, ChannelB1Continue, res.Channel)
	require.Equal(t, StateSucceeded, res.State)
	require.Equal(t, "session_busy_converged", res.Reason)
	require.Equal(t, CodeSessionBusyContinue, res.Code)
	_, puts, _, _ := bridge.counts()
	require.Equal(t, 0, puts)
	rec, err := GetRecoveryRecord(ctx, st.Bun(), res.RecoveryID)
	require.NoError(t, err)
	require.Equal(t, StateSucceeded, rec.State)
}

func TestB1Continue40940DowngradesToB2WithSamePromptID(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	bridge := newFakeBridge()
	bridge.setContinueFn(func(ctx context.Context, sessionID string) (int, int, error) {
		return 409, CodeTurnNotContinuable, nil
	})
	h, _ := newTestHealer(t, st, bridge, clock, nil)

	errObj := transientErr("turn failed")
	res, err := h.Trigger(ctx, TriggerRequest{SessionID: "s1", FailedTurnID: "turn-1", Err: errObj})
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Equal(t, ChannelB2Prompt, res.Channel)
	require.Equal(t, StateSucceeded, res.State)
	require.Equal(t, "downgraded_to_b2_prompt", res.Reason)
	require.Equal(t, 0, res.Code)
	_, puts, _, _ := bridge.counts()
	require.Equal(t, 1, puts)
	require.Equal(t, res.RecoveryID, bridge.lastPutPromptID())

	var body struct {
		Content  []promptContentBlock `json:"content"`
		Metadata map[string]any       `json:"metadata"`
		Delivery string               `json:"delivery"`
	}
	require.NoError(t, json.Unmarshal(bridge.lastPutBody(), &body))
	require.Contains(t, body.Content[0].Text, "<system-reminder>")
	require.Equal(t, "recovery_feedback", body.Metadata["gateway_event"])
	require.Equal(t, res.RecoveryID, body.Metadata["recovery_id"])
	require.Equal(t, "auto", body.Metadata["gateway_origin"])

	rec, err := GetRecoveryRecord(ctx, st.Bun(), res.RecoveryID)
	require.NoError(t, err)
	require.Equal(t, ChannelB2Prompt, rec.Channel)
	require.Equal(t, StateSucceeded, rec.State)
	require.Equal(t, res.RecoveryID, rec.UpstreamPromptID)
}

func TestB1ContinueFailureMarksRecordFailed(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	bridge := newFakeBridge()
	bridge.setContinueFn(func(ctx context.Context, sessionID string) (int, int, error) {
		return 0, 0, errors.New("connect refused")
	})
	h, _ := newTestHealer(t, st, bridge, clock, nil)

	res, err := h.Trigger(ctx, TriggerRequest{SessionID: "s1", Err: transientErr("network")})
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Equal(t, StateFailed, res.State)
	require.Equal(t, "continue_failed", res.Reason)
	require.Contains(t, res.Message, "connect refused")
	rec, err := GetRecoveryRecord(ctx, st.Bun(), res.RecoveryID)
	require.NoError(t, err)
	require.Equal(t, StateFailed, rec.State)
}

func TestB2PromptBodyAndSuccess(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	bridge := newFakeBridge()
	bridge.setSnapshot(RuntimeSnapshot{Writable: true, Busy: true})
	h, _ := newTestHealer(t, st, bridge, clock, nil)

	errObj := BridgeError{
		Layer:       "attachment",
		Category:    CategoryAttachmentMissing,
		NumericCode: 41003,
		Message:     "attachment demo.png expired after retry",
		SideEffect:  SideEffectNone,
	}
	res, err := h.Trigger(ctx, TriggerRequest{SessionID: "s1", Err: errObj})
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Equal(t, ChannelB2Prompt, res.Channel)
	require.Equal(t, StateSucceeded, res.State)
	require.Equal(t, "queue", res.Delivery)
	cont, put, compacts, _ := bridge.counts()
	require.Equal(t, 0, cont)
	require.Equal(t, 1, put)
	require.Equal(t, 0, compacts)
	require.Equal(t, res.RecoveryID, bridge.lastPutPromptID())

	raw := bridge.lastPutBody()
	var body struct {
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
		Metadata map[string]any `json:"metadata"`
		Delivery string         `json:"delivery"`
	}
	require.NoError(t, json.Unmarshal(raw, &body))
	require.Len(t, body.Content, 1)
	require.Equal(t, "text", body.Content[0].Type)
	text := body.Content[0].Text
	require.True(t, strings.HasPrefix(text, "<system-reminder>\n"))
	require.Contains(t, text, "not a message typed by the user")
	require.Contains(t, text, "kimimi-gateway")
	require.Contains(t, text, "outcome_state: none")
	require.Contains(t, text, "NOT available")
	require.Contains(t, text, "demo.png")
	require.Equal(t, "queue", body.Delivery)
	require.Equal(t, "recovery_feedback", body.Metadata["gateway_event"])
	require.Equal(t, res.RecoveryID, body.Metadata["recovery_id"])
	require.Equal(t, "auto", body.Metadata["gateway_origin"])

	rec, err := GetRecoveryRecord(ctx, st.Bun(), res.RecoveryID)
	require.NoError(t, err)
	require.Equal(t, ChannelB2Prompt, rec.Channel)
	require.Equal(t, StateSucceeded, rec.State)
	require.Equal(t, res.RecoveryID, rec.UpstreamPromptID)
}

func TestB2PromptIdleOmitsDelivery(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	bridge := newFakeBridge()
	bridge.setSnapshot(RuntimeSnapshot{Writable: true, Busy: false})
	h, _ := newTestHealer(t, st, bridge, clock, nil)

	res, err := h.Trigger(ctx, TriggerRequest{
		SessionID: "s1",
		Err: BridgeError{
			Layer:      "kap_server",
			Category:   CategoryProcessRestart,
			Message:    "host_cli_restarted_and_session_restored",
			SideEffect: SideEffectUnknown,
		},
	})
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Equal(t, ChannelB2Prompt, res.Channel)
	require.Equal(t, "", res.Delivery)
	raw := string(bridge.lastPutBody())
	require.NotContains(t, raw, `"delivery"`)
	require.Contains(t, raw, "READ-ONLY")
	require.Contains(t, raw, "outcome_state: unknown")
}

func TestBuildRecoveryPromptBodyContentAndDeterminism(t *testing.T) {
	errObj := BridgeError{
		Layer:       "gateway",
		NumericCode: 503,
		Category:    CategoryProcessRestart,
		Message:     "host_cli_restarted during deployment step",
		SideEffect:  SideEffectUnknown,
	}
	meta := RecoveryMeta{
		SessionID:        "s1",
		AgentID:          "main",
		RecoveryID:       "01TESTRECOVERYID0000000000",
		Origin:           SourceAuto,
		GatewayVersion:   "v9.9.9",
		GatewaySignature: "sig123",
	}
	raw1, text1, err := BuildRecoveryPromptBody(errObj, meta)
	require.NoError(t, err)
	raw2, text2, err := BuildRecoveryPromptBody(errObj, meta)
	require.NoError(t, err)
	require.Equal(t, raw1, raw2, "serialization must be byte-stable")
	require.Equal(t, text1, text2)
	require.True(t, utf8.Valid(raw1))
	require.Less(t, len(text1), 4000)

	require.Contains(t, text1, "<system-reminder>")
	require.Contains(t, text1, "This is runtime feedback from the remote session gateway relay (not a message typed by the user).")
	require.Contains(t, text1, "kimimi-gateway")
	require.Contains(t, text1, "gateway_version: v9.9.9")
	require.Contains(t, text1, "outcome_state: unknown")
	require.Contains(t, text1, "READ-ONLY")
	require.Contains(t, text1, "Do NOT blindly re-run non-idempotent commands")
	require.Contains(t, text1, "Do not attempt to kill, signal, or restart")

	var parsed struct {
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
		Metadata map[string]any `json:"metadata"`
		Delivery *string        `json:"delivery"`
	}
	require.NoError(t, json.Unmarshal(raw1, &parsed))
	require.Len(t, parsed.Content, 1)
	require.Equal(t, parsed.Content[0].Text, text1)
	require.Nil(t, parsed.Delivery)
	require.Equal(t, "recovery_feedback", parsed.Metadata["gateway_event"])
	require.Equal(t, "01TESTRECOVERYID0000000000", parsed.Metadata["recovery_id"])
	require.Equal(t, "auto", parsed.Metadata["gateway_origin"])
	require.Equal(t, "sig123", parsed.Metadata["gateway_signature"])
	require.Equal(t, "v9.9.9", parsed.Metadata["gateway_version"])
}

func TestBuildRecoveryPromptBodySideEffectStatesAndInstruction(t *testing.T) {
	baseMeta := RecoveryMeta{
		RecoveryID:     "01STATEBODY000000000000000",
		Origin:         SourceUserManual,
		GatewayVersion: "1.0.0",
		Instruction:    "inspect git status first",
		Delivery:       "queue",
	}
	committed := BridgeError{Layer: "gateway", Category: CategoryTransientNetwork, Message: "receipt lost", SideEffect: SideEffectCommitted}
	raw, text, err := BuildRecoveryPromptBody(committed, baseMeta)
	require.NoError(t, err)
	require.Contains(t, text, "outcome_state: committed")
	require.Contains(t, text, "already committed")
	require.Contains(t, text, "Do not re-run it")
	require.Contains(t, text, "user_instruction: inspect git status first")
	var parsed struct {
		Metadata map[string]any `json:"metadata"`
		Delivery string         `json:"delivery"`
	}
	require.NoError(t, json.Unmarshal(raw, &parsed))
	require.Equal(t, "user_manual", parsed.Metadata["gateway_origin"])
	require.Equal(t, "queue", parsed.Delivery)

	partial := BridgeError{Layer: "tool", Category: CategoryTransientNetwork, Message: "partial write", SideEffect: SideEffectPartial}
	_, partialText, err := BuildRecoveryPromptBody(partial, RecoveryMeta{RecoveryID: "01PARTIAL00000000000000000"})
	require.NoError(t, err)
	require.Contains(t, partialText, "outcome_state: partial")
	require.Contains(t, partialText, "partially completed")
	require.Contains(t, partialText, "READ-ONLY")
}

func TestBuildRecoveryPromptBodyTruncatesLongDetail(t *testing.T) {
	huge := strings.Repeat("x", 1000)
	raw, _, err := BuildRecoveryPromptBody(BridgeError{
		Layer:      "gateway",
		Category:   CategoryTransientNetwork,
		Message:    huge,
		SideEffect: SideEffectNone,
	}, RecoveryMeta{RecoveryID: "01TRUNCDETAIL0000000000000"})
	require.NoError(t, err)
	var parsed struct {
		Content []struct {
			Text string `json:"text"`
		} `json:"content"`
	}
	require.NoError(t, json.Unmarshal(raw, &parsed))
	for _, line := range strings.Split(parsed.Content[0].Text, "\n") {
		if strings.HasPrefix(line, "- detail: ") {
			detail := strings.TrimPrefix(line, "- detail: ")
			require.LessOrEqual(t, runeLen(detail), 300)
		}
	}
	require.NotContains(t, string(raw), huge)
}

func TestBuildRecoveryPromptBodyValidation(t *testing.T) {
	_, _, err := BuildRecoveryPromptBody(transientErr("x"), RecoveryMeta{SessionID: "s1"})
	require.Error(t, err)
}

func TestCompactContinueSuccess(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	bridge := newFakeBridge()
	var waitCalls int
	var waitSession string
	var waitHadDeadline bool
	h, _ := newTestHealer(t, st, bridge, clock, func(c *Config) {
		c.WaitCompactionFn = func(ctx context.Context, sessionID string) (bool, string) {
			waitCalls++
			waitSession = sessionID
			_, waitHadDeadline = ctx.Deadline()
			return true, ""
		}
	})
	errObj := BridgeError{Layer: "model_provider", Category: CategoryContextLength, Message: "context_length_exceeded"}
	res, err := h.Trigger(ctx, TriggerRequest{SessionID: "s1", Err: errObj})
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Equal(t, ChannelCompactContinue, res.Channel)
	require.Equal(t, StateSucceeded, res.State)
	require.Equal(t, "compacted_and_continued", res.Reason)
	require.Equal(t, 1, waitCalls)
	require.Equal(t, "s1", waitSession)
	require.True(t, waitHadDeadline, "WaitCompactionFn must receive a deadline-bounded ctx")
	calls, puts, compacts, _ := bridge.counts()
	require.Equal(t, 1, compacts)
	require.Equal(t, 1, calls)
	require.Equal(t, 0, puts)
	require.Equal(t, CompactionInstruction, bridge.compactInstructions[0])
	require.Equal(t, res.RecoveryID, bridge.compactPromptIDs[0])

	rec, err := GetRecoveryRecord(ctx, st.Bun(), res.RecoveryID)
	require.NoError(t, err)
	require.Equal(t, ChannelCompactContinue, rec.Channel)
	require.Equal(t, StateSucceeded, rec.State)
	require.Equal(t, res.RecoveryID, rec.UpstreamPromptID)
}

func TestCompactContinueCompactFailureNeverContinues(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	bridge := newFakeBridge()
	bridge.setCompactFn(func(ctx context.Context, sessionID, promptID, instruction string) (int, int, string, error) {
		return 500, 50001, "", errors.New("compact upstream error")
	})
	waitCalls := 0
	h, _ := newTestHealer(t, st, bridge, clock, func(c *Config) {
		c.WaitCompactionFn = func(ctx context.Context, sessionID string) (bool, string) {
			waitCalls++
			return true, ""
		}
	})
	res, err := h.Trigger(ctx, TriggerRequest{
		SessionID: "s1",
		Err:       BridgeError{Category: CategoryContextLength, Message: "context_length_exceeded"},
	})
	require.NoError(t, err)
	require.False(t, res.State == StateSucceeded)
	require.Equal(t, StateFailed, res.State)
	require.Equal(t, "compact_failed", res.Reason)
	require.Contains(t, res.Message, "compact upstream error")
	calls, puts, compacts, _ := bridge.counts()
	require.Equal(t, 0, calls, "must never call :continue after compact failure")
	require.Equal(t, 0, puts)
	require.Equal(t, 1, compacts)
	require.Equal(t, 0, waitCalls)
	rec, err := GetRecoveryRecord(ctx, st.Bun(), res.RecoveryID)
	require.NoError(t, err)
	require.Equal(t, StateFailed, rec.State)
}

func TestCompactContinueCompactRejectedCodeNeverContinues(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	bridge := newFakeBridge()
	bridge.setCompactFn(func(ctx context.Context, sessionID, promptID, instruction string) (int, int, string, error) {
		return 500, 50002, "", nil
	})
	h, _ := newTestHealer(t, st, bridge, clock, func(c *Config) {
		c.WaitCompactionFn = func(ctx context.Context, sessionID string) (bool, string) {
			t.Fatal("wait must not be called when compact was rejected")
			return false, ""
		}
	})
	res, err := h.Trigger(ctx, TriggerRequest{
		SessionID: "s1",
		Err:       BridgeError{Category: CategoryContextLength, Message: "context_length_exceeded"},
	})
	require.NoError(t, err)
	require.Equal(t, StateFailed, res.State)
	require.Equal(t, "compact_rejected", res.Reason)
	require.Equal(t, 50002, res.Code)
	calls, puts, _, _ := bridge.counts()
	require.Equal(t, 0, calls)
	require.Equal(t, 0, puts)
}

func TestCompactContinueWaitFailureNeverContinues(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	bridge := newFakeBridge()
	h, _ := newTestHealer(t, st, bridge, clock, func(c *Config) {
		c.WaitCompactionFn = func(ctx context.Context, sessionID string) (bool, string) {
			return false, "summary generation failed"
		}
	})
	res, err := h.Trigger(ctx, TriggerRequest{
		SessionID: "s1",
		Err:       BridgeError{Category: CategoryContextLength, Message: "context_length_exceeded"},
	})
	require.NoError(t, err)
	require.Equal(t, StateFailed, res.State)
	require.Equal(t, "compaction_failed", res.Reason)
	require.Contains(t, res.Message, "summary generation failed")
	calls, puts, compacts, _ := bridge.counts()
	require.Equal(t, 1, compacts)
	require.Equal(t, 0, calls, "failed compaction must not be followed by :continue")
	require.Equal(t, 0, puts)
	rec, err := GetRecoveryRecord(ctx, st.Bun(), res.RecoveryID)
	require.NoError(t, err)
	require.Equal(t, StateFailed, rec.State)
}

func TestCompactContinueWaitTimeoutStopsWithoutContinue(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	bridge := newFakeBridge()
	h, _ := newTestHealer(t, st, bridge, clock, func(c *Config) {
		c.CompactionTimeout = 25 * time.Millisecond
		c.WaitCompactionFn = func(ctx context.Context, sessionID string) (bool, string) {
			<-ctx.Done()
			return false, "compaction wait timed out"
		}
	})
	start := time.Now()
	res, err := h.Trigger(ctx, TriggerRequest{
		SessionID: "s1",
		Err:       BridgeError{Category: CategoryContextLength, Message: "context_length_exceeded"},
	})
	elapsed := time.Since(start)
	require.NoError(t, err)
	require.Equal(t, StateFailed, res.State)
	require.Equal(t, "compaction_failed", res.Reason)
	require.Less(t, elapsed, 2*time.Second)
	calls, puts, _, _ := bridge.counts()
	require.Equal(t, 0, calls)
	require.Equal(t, 0, puts)
}

func TestCompactContinue40910ReusesExistingCompaction(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	bridge := newFakeBridge()
	bridge.setCompactFn(func(ctx context.Context, sessionID, promptID, instruction string) (int, int, string, error) {
		return 409, CodeCompactionInProgress, "", nil
	})
	waitCalls := 0
	h, _ := newTestHealer(t, st, bridge, clock, func(c *Config) {
		c.WaitCompactionFn = func(ctx context.Context, sessionID string) (bool, string) {
			waitCalls++
			return true, ""
		}
	})
	res, err := h.Trigger(ctx, TriggerRequest{
		SessionID: "s1",
		Err:       BridgeError{Category: CategoryContextLength, Message: "context_length_exceeded"},
	})
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Equal(t, StateSucceeded, res.State)
	require.Equal(t, 1, waitCalls)
	calls, puts, compacts, _ := bridge.counts()
	require.Equal(t, 1, compacts)
	require.Equal(t, 1, calls)
	require.Equal(t, 0, puts)
}

func TestCompactContinue40940ManualContinueHint(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	bridge := newFakeBridge()
	bridge.setContinueFn(func(ctx context.Context, sessionID string) (int, int, error) {
		return 409, CodeTurnNotContinuable, nil
	})
	h, _ := newTestHealer(t, st, bridge, clock, func(c *Config) {
		c.WaitCompactionFn = func(ctx context.Context, sessionID string) (bool, string) { return true, "" }
	})
	res, err := h.Trigger(ctx, TriggerRequest{
		SessionID: "s1",
		Err:       BridgeError{Category: CategoryContextLength, Message: "context_length_exceeded"},
	})
	require.NoError(t, err)
	require.Equal(t, StateFailed, res.State)
	require.Equal(t, "turn_not_continuable", res.Reason)
	require.Equal(t, CodeTurnNotContinuable, res.Code)
	require.Contains(t, res.Message, "manually")
	calls, puts, compacts, _ := bridge.counts()
	require.Equal(t, 1, compacts)
	require.Equal(t, 1, calls)
	require.Equal(t, 0, puts)
	rec, err := GetRecoveryRecord(ctx, st.Bun(), res.RecoveryID)
	require.NoError(t, err)
	require.Equal(t, StateFailed, rec.State)
}

func TestCompactContinueAlreadyCompactingSkipsCompactCall(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	bridge := newFakeBridge()
	bridge.setSnapshot(RuntimeSnapshot{Writable: true, Compacting: true})
	waitCalls := 0
	h, _ := newTestHealer(t, st, bridge, clock, func(c *Config) {
		c.WaitCompactionFn = func(ctx context.Context, sessionID string) (bool, string) {
			waitCalls++
			return true, ""
		}
	})
	res, err := h.Trigger(ctx, TriggerRequest{
		SessionID: "s1",
		Err:       BridgeError{Category: CategoryContextLength, Message: "context_length_exceeded"},
	})
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Equal(t, ChannelCompactContinue, res.Channel)
	require.Equal(t, StateSucceeded, res.State)
	require.Equal(t, 1, waitCalls)
	calls, puts, compacts, _ := bridge.counts()
	require.Equal(t, 0, compacts, "must not submit a duplicate :compact while one is active")
	require.Equal(t, 1, calls)
	require.Equal(t, 0, puts)
}

func TestRecoverContextOverflowWrapper(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	bridge := newFakeBridge()
	h, _ := newTestHealer(t, st, bridge, clock, func(c *Config) {
		c.WaitCompactionFn = func(ctx context.Context, sessionID string) (bool, string) { return true, "" }
	})
	res, err := h.RecoverContextOverflow(ctx, "s1", "main", BridgeError{
		Layer:   "model_provider",
		Message: "context_length_exceeded maximum context window",
	})
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Equal(t, ChannelCompactContinue, res.Channel)
	require.Equal(t, StateSucceeded, res.State)
	calls, _, compacts, _ := bridge.counts()
	require.Equal(t, 1, compacts)
	require.Equal(t, 1, calls)
}

func TestConcurrentTriggerSameErrorOnlyOneUpstreamCall(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	bridge := newFakeBridge()
	started := make(chan struct{})
	release := make(chan struct{})
	var startOnce sync.Once
	bridge.setContinueFn(func(ctx context.Context, sessionID string) (int, int, error) {
		startOnce.Do(func() { close(started) })
		<-release
		return 200, 0, nil
	})
	h, _ := newTestHealer(t, st, bridge, clock, nil)

	const n = 20
	var finished atomic.Int32
	results := make([]TriggerResult, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			res, err := h.Trigger(ctx, TriggerRequest{
				SessionID:    "s1",
				FailedTurnID: "turn-1",
				Err:          transientErr("concurrent failure"),
			})
			results[i] = res
			errs[i] = err
			finished.Add(1)
		}(i)
	}
	close(start)
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("first recovery never reached upstream continue")
	}
	eventually(t, 3*time.Second, func() bool {
		return finished.Load() >= n-1
	}, "all other goroutines should be rejected while recovery is in flight")
	close(release)
	wg.Wait()

	allowedCount := 0
	for i := 0; i < n; i++ {
		require.NoErrorf(t, errs[i], "goroutine %d", i)
		if results[i].Allowed {
			allowedCount++
		}
	}
	require.Equal(t, 1, allowedCount, "only one trigger may pass the gates")
	calls, puts, compacts, snapCalls := bridge.counts()
	require.Equal(t, 1, calls, "upstream :continue must be called exactly once")
	require.Equal(t, 0, puts)
	require.Equal(t, 0, compacts)
	require.LessOrEqual(t, snapCalls, 1)
	require.Equal(t, 1, bridge.activeCalls())
}

func TestConcurrentTriggerDifferentSignaturesSameSessionOnlyOneCall(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	bridge := newFakeBridge()
	h, _ := newTestHealer(t, st, bridge, clock, nil)

	const n = 20
	results := make([]TriggerResult, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			res, err := h.Trigger(ctx, TriggerRequest{
				SessionID:    "s1",
				FailedTurnID: "turn-" + string(rune('a'+i)),
				Err:          transientErr("distinct failure " + string(rune('a'+i))),
			})
			results[i] = res
			errs[i] = err
		}(i)
	}
	close(start)
	wg.Wait()
	allowed := 0
	for i := 0; i < n; i++ {
		require.NoError(t, errs[i])
		if results[i].Allowed {
			allowed++
		}
	}
	require.Equal(t, 1, allowed, "frozen clock + interval/inflight must allow only one")
	require.Equal(t, 1, bridge.activeCalls())
}

func TestRestartDedupeAcrossHealerInstances(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	bridge1 := newFakeBridge()
	h1, _ := newTestHealer(t, st, bridge1, clock, nil)

	errObj := transientErr("crash loop error")
	req := TriggerRequest{SessionID: "s1", FailedTurnID: "turn-1", Err: errObj}
	res1, err := h1.Trigger(ctx, req)
	require.NoError(t, err)
	require.True(t, res1.Allowed)
	require.Equal(t, 1, bridge1.activeCalls())

	// Simulate a Gateway process restart: new Healer, new fake bridge, same DB.
	clock.Advance(20 * time.Second)
	bridge2 := newFakeBridge()
	h2, err := NewHealer(st.Bun(), bridge2, Config{Clock: clock.Now})
	require.NoError(t, err)
	t.Cleanup(func() { h2.Close() })

	res2, err := h2.Trigger(ctx, req)
	require.NoError(t, err)
	require.False(t, res2.Allowed)
	require.True(t, res2.AlreadyProcessed)
	require.Equal(t, "already_processed", res2.Gate)
	require.Equal(t, res1.RecoveryID, res2.RecoveryID)
	require.Equal(t, 0, bridge2.activeCalls(), "duplicate recovery_id must not trigger upstream")

	var count int
	require.NoError(t, st.SQLDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM recovery_records WHERE recovery_id = ?`, res1.RecoveryID).Scan(&count))
	require.Equal(t, 1, count)

	claimed, err := ClaimRecoveryRecord(ctx, st.Bun(), RecoveryRecord{
		RecoveryID: res1.RecoveryID, SessionID: "s1", AgentID: "main",
		Signature: errObj.Signature(), Channel: ChannelB1Continue, State: StateClaimed,
		CreatedAtMs: clock.Now().UnixMilli(), UpdatedAtMs: clock.Now().UnixMilli(),
	})
	require.NoError(t, err)
	require.False(t, claimed)
}

func TestClaimRecoveryRecordDirectAndQueries(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	now := int64(1_700_000_000_000)

	// Nil DB is treated as unpersisted success (unit-test friendly).
	ok, err := ClaimRecoveryRecord(ctx, nil, RecoveryRecord{RecoveryID: "01NILDB0000000000000000000"})
	require.NoError(t, err)
	require.True(t, ok)

	rec1 := RecoveryRecord{
		RecoveryID:   "01RECAAA000000000000000000",
		SessionID:    "s1",
		AgentID:      "main",
		FailedTurnID: "turn-1",
		Signature:    "sig1",
		Channel:      ChannelB1Continue,
		State:        StateClaimed,
		CreatedAtMs:  now,
		UpdatedAtMs:  now,
	}
	ok, err = ClaimRecoveryRecord(ctx, st.Bun(), rec1)
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = ClaimRecoveryRecord(ctx, st.Bun(), rec1)
	require.NoError(t, err)
	require.False(t, ok)

	rec2 := RecoveryRecord{
		RecoveryID:       "01RECBBB000000000000000000",
		SessionID:        "s1",
		AgentID:          "main",
		Signature:        "sig2",
		Channel:          ChannelB2Prompt,
		State:            StateSucceeded,
		UpstreamPromptID: "01RECBBB000000000000000000",
		CreatedAtMs:      now + 1000,
		UpdatedAtMs:      now + 1000,
	}
	ok, err = ClaimRecoveryRecord(ctx, st.Bun(), rec2)
	require.NoError(t, err)
	require.True(t, ok)

	got, err := GetRecoveryRecord(ctx, st.Bun(), rec1.RecoveryID)
	require.NoError(t, err)
	require.Equal(t, rec1.FailedTurnID, got.FailedTurnID)
	require.Equal(t, rec1.Signature, got.Signature)

	recent, err := ListRecentRecoveries(ctx, st.Bun(), "s1", 5)
	require.NoError(t, err)
	require.Len(t, recent, 2)
	require.Equal(t, rec2.RecoveryID, recent[0].RecoveryID)
	require.Equal(t, rec1.RecoveryID, recent[1].RecoveryID)

	_, err = GetRecoveryRecord(ctx, st.Bun(), "missing")
	require.Error(t, err)
	_, err = ClaimRecoveryRecord(ctx, st.Bun(), RecoveryRecord{})
	require.Error(t, err)
}

func TestObserveAssistantActivityConfirmsConsumedNotes(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	bridge := newFakeBridge()
	h, notes := newTestHealer(t, st, bridge, clock, nil)

	note, err := notes.EnqueueNote(ctx, InputNote{SessionID: "s1", AgentID: "main", Body: "note to consume"})
	require.NoError(t, err)
	claimed, _, err := notes.ClaimNotesForHook(ctx, "s1", "main", 3, 2000, 800, "PostToolBatch")
	require.NoError(t, err)
	require.Len(t, claimed, 1)

	count, err := h.ObserveAssistantActivity("s1", "main")
	require.NoError(t, err)
	require.Equal(t, int64(1), count)
	got, err := notes.GetNote(ctx, note.NoteID)
	require.NoError(t, err)
	require.Equal(t, NoteStatusConsumed, got.Status)
}

func TestEventsEmittedForSuccessAndBlocked(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	bridge := newFakeBridge()
	events := make(chan RecoveryEvent, 8)
	h, _ := newTestHealer(t, st, bridge, clock, func(c *Config) {
		c.OnRecoveryEvent = func(ev RecoveryEvent) { events <- ev }
	})

	res, err := h.Trigger(ctx, TriggerRequest{SessionID: "s1", Err: transientErr("event success")})
	require.NoError(t, err)
	require.True(t, res.Allowed)
	ev := <-events
	require.Equal(t, "s1", ev.SessionID)
	require.Equal(t, res.RecoveryID, ev.RecoveryID)
	require.Equal(t, ChannelB1Continue, ev.Channel)
	require.Equal(t, StateSucceeded, ev.Outcome)
	require.Equal(t, SourceAuto, ev.Source)

	h.MarkUserHalted("s1")
	res, err = h.Trigger(ctx, TriggerRequest{SessionID: "s1", Err: transientErr("blocked event")})
	require.NoError(t, err)
	require.False(t, res.Allowed)
	ev = <-events
	require.Equal(t, "blocked", ev.Outcome)
	require.Equal(t, "user_halt", ev.Gate)
	require.Equal(t, "user_halted", ev.Reason)
}

func TestManualTriggerDefaultUsesB2WithUserManualOrigin(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	bridge := newFakeBridge()
	h, _ := newTestHealer(t, st, bridge, clock, nil)

	h.MarkUserHalted("s1")
	res, err := h.TriggerManual(ctx, "s1", "please inspect git status before retrying", BridgeError{})
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Equal(t, ChannelB2Prompt, res.Channel)
	require.Equal(t, StateSucceeded, res.State)
	require.Equal(t, 0, h.Status("s1").ConsecutiveAutoRecoveries, "manual must not consume auto budget")
	require.False(t, h.Status("s1").UserHalted)

	raw := bridge.lastPutBody()
	var body struct {
		Content []struct {
			Text string `json:"text"`
		} `json:"content"`
		Metadata map[string]any `json:"metadata"`
	}
	require.NoError(t, json.Unmarshal(raw, &body))
	require.Equal(t, "user_manual", body.Metadata["gateway_origin"])
	require.Equal(t, "recovery_feedback", body.Metadata["gateway_event"])
	require.Contains(t, body.Content[0].Text, "not a message typed by the user")
	require.Contains(t, body.Content[0].Text, "please inspect git status before retrying")
	require.Contains(t, body.Content[0].Text, "user_instruction:")
	require.Contains(t, body.Content[0].Text, "outcome_state: unknown")
}

func TestHookNoteBodyAndClaimTextAnchor(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	bridge := newFakeBridge()
	bridge.setSnapshot(RuntimeSnapshot{Writable: false})
	h, notes := newTestHealer(t, st, bridge, clock, nil)

	res, err := h.Trigger(ctx, TriggerRequest{
		SessionID: "s1",
		Err: BridgeError{
			Layer:      "kap_server",
			Category:   CategoryProcessRestart,
			Message:    "host_cli_restarted",
			SideEffect: SideEffectUnknown,
		},
	})
	require.NoError(t, err)
	require.Equal(t, ChannelHookNote, res.Channel)
	note, err := notes.GetNote(ctx, res.NoteID)
	require.NoError(t, err)
	require.Equal(t, "main", note.AgentID)
	require.Contains(t, note.Body, "kimimi-gateway")
	require.Contains(t, note.Body, "outcome_state: unknown")
	require.Contains(t, note.Body, "READ-ONLY")
	require.Contains(t, note.Body, "relay_note_id")

	claimed, joined, err := notes.ClaimNotesForHook(ctx, "s1", "main", 3, 2000, 800, "PostToolBatch")
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	require.Contains(t, joined, "[relay_note_id:"+res.NoteID[:10]+"]")
	require.True(t, strings.HasSuffix(joined, "[relay_note_id:"+res.NoteID[:10]+"]"))
}

func TestHealerWithNilBridgeDegradesGracefully(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	h, err := NewHealer(st.Bun(), nil, Config{Clock: clock.Now})
	require.NoError(t, err)
	t.Cleanup(func() { h.Close() })

	res, err := h.Trigger(ctx, TriggerRequest{SessionID: "s1", Err: transientErr("bridge nil")})
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Equal(t, ChannelHookNote, res.Channel)
	require.Equal(t, "snapshot_unavailable", res.Reason)
}

func TestStatusIncludesPendingNotesAndRecentRecoveries(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	bridge := newFakeBridge()
	h, notes := newTestHealer(t, st, bridge, clock, nil)

	_, err := notes.EnqueueNote(ctx, InputNote{SessionID: "s1", Body: "pending one"})
	require.NoError(t, err)
	_, err = h.Trigger(ctx, TriggerRequest{SessionID: "s1", Err: transientErr("status trigger")})
	require.NoError(t, err)
	status := h.Status("s1")
	require.Equal(t, 1, status.PendingNotesCount)
	require.Len(t, status.RecentRecoveries, 1)
	require.Equal(t, 1, status.ConsecutiveAutoRecoveries)
	require.Equal(t, 1, status.BudgetRemaining)
}

func TestNewAlias(t *testing.T) {
	st := openTestStore(t)
	h, err := New(st.Bun(), newFakeBridge(), Config{})
	require.NoError(t, err)
	require.NotNil(t, h)
	h.Close()
}

func TestHealerCloseIdempotent(t *testing.T) {
	st := openTestStore(t)
	h, err := NewHealer(st.Bun(), newFakeBridge(), Config{})
	require.NoError(t, err)
	h.Close()
	h.Close()
}

func TestGetRecoveryRecordNilDB(t *testing.T) {
	_, err := GetRecoveryRecord(context.Background(), nil, "id")
	require.Error(t, err)
	_, err = ListRecentRecoveries(context.Background(), nil, "s1", 5)
	require.Error(t, err)
}

var _ = store.Config{}
