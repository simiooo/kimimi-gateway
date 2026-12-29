package autorecover

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestIntentGateUserHaltedAndManualClear(t *testing.T) {
	st := openTestStore(t)
	clock := newFakeClock()
	bridge := newFakeBridge()
	h, _ := newTestHealer(t, st, bridge, clock, nil)

	h.MarkUserHalted("s1")
	res, err := h.Trigger(context.Background(), TriggerRequest{SessionID: "s1", Err: transientErr("network down")})
	require.NoError(t, err)
	require.False(t, res.Allowed)
	require.Equal(t, "user_halt", res.Gate)
	require.Equal(t, "user_halted", res.Reason)
	require.Equal(t, 0, bridge.activeCalls())
	_, _, _, snapCalls := bridge.counts()
	require.Equal(t, 0, snapCalls)
	require.True(t, h.Status("s1").UserHalted)

	h.ClearUserHaltedOnManualPrompt("s1")
	require.False(t, h.Status("s1").UserHalted)
	res, err = h.Trigger(context.Background(), TriggerRequest{SessionID: "s1", Err: transientErr("network down")})
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Equal(t, StateSucceeded, res.State)
	require.Equal(t, 1, bridge.activeCalls())

	// Manual trigger clears user_halted as an explicit user action.
	h.MarkUserHalted("s1")
	clock.Advance(11 * time.Second)
	res, err = h.TriggerManual(context.Background(), "s1", "", transientErr("manual continue"))
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.False(t, h.Status("s1").UserHalted)
}

func TestBudgetGateFusedAfterTwoAndCompletedReset(t *testing.T) {
	st := openTestStore(t)
	clock := newFakeClock()
	bridge := newFakeBridge()
	h, _ := newTestHealer(t, st, bridge, clock, nil)

	res, err := h.Trigger(context.Background(), TriggerRequest{SessionID: "s1", Err: transientErr("err 1")})
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Equal(t, 1, bridge.activeCalls())

	clock.Advance(11 * time.Second)
	res, err = h.Trigger(context.Background(), TriggerRequest{SessionID: "s1", Err: transientErr("err 2")})
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Equal(t, 2, bridge.activeCalls())
	status := h.Status("s1")
	require.Equal(t, 2, status.ConsecutiveAutoRecoveries)
	require.True(t, status.Fused)
	require.Equal(t, 0, status.BudgetRemaining)

	// Third auto trigger is fused with 409 / 42011 / AUTO_RECOVERY_FUSED.
	clock.Advance(11 * time.Second)
	res, err = h.Trigger(context.Background(), TriggerRequest{SessionID: "s1", Err: transientErr("err 3")})
	require.ErrorIs(t, err, ErrAutoRecoveryFused)
	var fused *AutoRecoveryFusedError
	require.True(t, errors.As(err, &fused))
	require.False(t, res.Allowed)
	require.Equal(t, "budget", res.Gate)
	require.Equal(t, "AUTO_RECOVERY_FUSED", res.Reason)
	require.Equal(t, 409, res.HTTPStatus)
	require.Equal(t, 42011, res.Code)
	require.Equal(t, 2, bridge.activeCalls(), "fused trigger must not call upstream")
	_, _, _, snapCalls := bridge.counts()
	require.Equal(t, 2, snapCalls)

	// completed resets the budget.
	h.ObserveTurnCompleted("s1")
	status = h.Status("s1")
	require.Equal(t, 0, status.ConsecutiveAutoRecoveries)
	require.False(t, status.Fused)
	require.Equal(t, 2, status.BudgetRemaining)

	clock.Advance(11 * time.Second)
	res, err = h.Trigger(context.Background(), TriggerRequest{SessionID: "s1", Err: transientErr("err 4")})
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Equal(t, 3, bridge.activeCalls())
}

func TestBudgetManualDoesNotConsumeAutoBudgetButRespectsInterval(t *testing.T) {
	st := openTestStore(t)
	clock := newFakeClock()
	bridge := newFakeBridge()
	h, _ := newTestHealer(t, st, bridge, clock, nil)

	// Auto #1.
	res, err := h.Trigger(context.Background(), TriggerRequest{SessionID: "s1", Err: transientErr("auto 1")})
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Equal(t, 1, h.Status("s1").ConsecutiveAutoRecoveries)

	// Manual immediately (within 10s interval) is rejected by the interval gate.
	res, err = h.TriggerManual(context.Background(), "s1", "", transientErr("manual too soon"))
	require.NoError(t, err)
	require.False(t, res.Allowed)
	require.Equal(t, "interval", res.Gate)

	// After the interval manual succeeds and does not increment auto budget.
	clock.Advance(10 * time.Second)
	res, err = h.TriggerManual(context.Background(), "s1", "", transientErr("manual ok"))
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Equal(t, 1, h.Status("s1").ConsecutiveAutoRecoveries)

	clock.Advance(10 * time.Second)
	res, err = h.TriggerManual(context.Background(), "s1", "", transientErr("manual ok 2"))
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Equal(t, 1, h.Status("s1").ConsecutiveAutoRecoveries)

	// Second auto still fits the budget, proving manual did not consume it.
	clock.Advance(10 * time.Second)
	res, err = h.Trigger(context.Background(), TriggerRequest{SessionID: "s1", Err: transientErr("auto 2")})
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Equal(t, 2, h.Status("s1").ConsecutiveAutoRecoveries)
}

func TestDedupeGateWindowAndDifferentSignature(t *testing.T) {
	st := openTestStore(t)
	clock := newFakeClock()
	bridge := newFakeBridge()
	h, _ := newTestHealer(t, st, bridge, clock, nil)

	res, err := h.Trigger(context.Background(), TriggerRequest{SessionID: "s1", Err: transientErr("same error")})
	require.NoError(t, err)
	require.True(t, res.Allowed)
	h.ObserveTurnCompleted("s1")

	// Same signature inside 120s: interval passed (11s) but dedupe rejects.
	clock.Advance(11 * time.Second)
	res, err = h.Trigger(context.Background(), TriggerRequest{SessionID: "s1", Err: transientErr("same error")})
	require.NoError(t, err)
	require.False(t, res.Allowed)
	require.Equal(t, "dedupe", res.Gate)
	require.Equal(t, "signature_within_dedupe_window", res.Reason)
	require.Equal(t, 1, bridge.activeCalls())

	// Different message => different signature => allowed after interval.
	clock.Advance(11 * time.Second)
	res, err = h.Trigger(context.Background(), TriggerRequest{SessionID: "s1", Err: transientErr("different error")})
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Equal(t, 2, bridge.activeCalls())
	h.ObserveTurnCompleted("s1")

	// Advance beyond the 120s dedupe window from the original first trigger
	// (22s + 100s = 122s): same signature is allowed again.
	clock.Advance(100 * time.Second)
	// A new failed turn yields a fresh deterministic recovery_id while keeping
	// the same error signature.
	res, err = h.Trigger(context.Background(), TriggerRequest{SessionID: "s1", FailedTurnID: "turn-2", Err: transientErr("same error")})
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Equal(t, 3, bridge.activeCalls())
}

func TestDedupeSignatureIgnoresTimestampAndRandomID(t *testing.T) {
	st := openTestStore(t)
	clock := newFakeClock()
	bridge := newFakeBridge()
	h, _ := newTestHealer(t, st, bridge, clock, nil)

	e1 := transientErr("upstream timeout at 2026-12-29T10:00:00.123Z id=550e8400-e29b-41d4-a716-446655440000 attempt 123456")
	res, err := h.Trigger(context.Background(), TriggerRequest{SessionID: "s1", Err: e1})
	require.NoError(t, err)
	require.True(t, res.Allowed)
	h.ObserveTurnCompleted("s1")

	clock.Advance(11 * time.Second)
	e2 := transientErr("upstream timeout at 2027-01-03T11:22:33.999Z id=11111111-2222-3333-4444-555555555555 attempt 987654")
	res, err = h.Trigger(context.Background(), TriggerRequest{SessionID: "s1", Err: e2})
	require.NoError(t, err)
	require.False(t, res.Allowed)
	require.Equal(t, "dedupe", res.Gate)
	require.Equal(t, 1, bridge.activeCalls())
}

func TestIntervalGate99Rejected101Allowed(t *testing.T) {
	st := openTestStore(t)
	clock := newFakeClock()
	bridge := newFakeBridge()
	h, _ := newTestHealer(t, st, bridge, clock, nil)

	res, err := h.Trigger(context.Background(), TriggerRequest{SessionID: "s1", Err: transientErr("first")})
	require.NoError(t, err)
	require.True(t, res.Allowed)
	h.ObserveTurnCompleted("s1")

	clock.Advance(9900 * time.Millisecond)
	res, err = h.Trigger(context.Background(), TriggerRequest{SessionID: "s1", Err: transientErr("second")})
	require.NoError(t, err)
	require.False(t, res.Allowed)
	require.Equal(t, "interval", res.Gate)
	require.Equal(t, "min_interval_not_elapsed", res.Reason)
	require.Equal(t, 1, bridge.activeCalls())

	clock.Advance(200 * time.Millisecond) // total 10.1s
	res, err = h.Trigger(context.Background(), TriggerRequest{SessionID: "s1", Err: transientErr("second")})
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Equal(t, 2, bridge.activeCalls())
}

func TestStateGateCompactingDowngradesB2Queue(t *testing.T) {
	st := openTestStore(t)
	clock := newFakeClock()
	bridge := newFakeBridge()
	bridge.setSnapshot(RuntimeSnapshot{Writable: true, Compacting: true, Busy: false})
	h, _ := newTestHealer(t, st, bridge, clock, nil)

	res, err := h.Trigger(context.Background(), TriggerRequest{SessionID: "s1", Err: transientErr("network blip")})
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Equal(t, ChannelB2Prompt, res.Channel)
	require.Equal(t, "queue", res.Delivery)
	require.Equal(t, StateSucceeded, res.State)
	calls, puts, compacts, _ := bridge.counts()
	require.Equal(t, 0, calls, "B-1 :continue must be forbidden while compacting")
	require.Equal(t, 1, puts)
	require.Equal(t, 0, compacts)

	var body struct {
		Content  []map[string]any `json:"content"`
		Metadata map[string]any   `json:"metadata"`
		Delivery string           `json:"delivery"`
	}
	require.NoError(t, json.Unmarshal(bridge.lastPutBody(), &body))
	require.Equal(t, "queue", body.Delivery)
	require.Equal(t, "recovery_feedback", body.Metadata["gateway_event"])
	require.Equal(t, res.RecoveryID, body.Metadata["recovery_id"])
	require.Equal(t, res.RecoveryID, bridge.lastPutPromptID())
}

func TestStateGatePendingCompactionDowngradesB2Queue(t *testing.T) {
	st := openTestStore(t)
	clock := newFakeClock()
	bridge := newFakeBridge()
	bridge.setSnapshot(RuntimeSnapshot{Writable: true, PendingCompaction: true})
	h, _ := newTestHealer(t, st, bridge, clock, nil)

	res, err := h.Trigger(context.Background(), TriggerRequest{SessionID: "s1", Err: transientErr("network blip")})
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Equal(t, ChannelB2Prompt, res.Channel)
	require.Equal(t, "queue", res.Delivery)
	calls, puts, _, _ := bridge.counts()
	require.Equal(t, 0, calls)
	require.Equal(t, 1, puts)
}

func TestStateGateNotWritableRoutesHookNote(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	bridge := newFakeBridge()
	bridge.setSnapshot(RuntimeSnapshot{Writable: false})
	h, notes := newTestHealer(t, st, bridge, clock, nil)

	res, err := h.Trigger(ctx, TriggerRequest{SessionID: "s1", Err: transientErr("network blip")})
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Equal(t, ChannelHookNote, res.Channel)
	require.Equal(t, StateInjected, res.State)
	require.Equal(t, "session_not_writable", res.Reason)
	require.NotEmpty(t, res.NoteID)
	require.Equal(t, 0, bridge.activeCalls(), "not-writable must not call continue/put/compact")

	note, err := notes.GetNote(ctx, res.NoteID)
	require.NoError(t, err)
	require.Equal(t, NoteStatusPending, note.Status)
	require.Equal(t, NoteKindBridgeError, note.Kind)
	require.Contains(t, note.Body, "kimimi-gateway")
	require.Contains(t, note.Body, "relay_note_id")
	require.Equal(t, 1, h.Status("s1").PendingNotesCount)

	record, err := GetRecoveryRecord(ctx, st.Bun(), res.RecoveryID)
	require.NoError(t, err)
	require.Equal(t, ChannelHookNote, record.Channel)
	require.Equal(t, StateInjected, record.State)
}

func TestStateGateSnapshotErrorDegradesHookNote(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	bridge := newFakeBridge()
	bridge.setSnapshotErr(errors.New("upstream unreachable"))
	h, _ := newTestHealer(t, st, bridge, clock, nil)

	res, err := h.Trigger(ctx, TriggerRequest{SessionID: "s1", Err: transientErr("context timeout")})
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Equal(t, ChannelHookNote, res.Channel)
	require.Equal(t, "snapshot_unavailable", res.Reason)
	require.Equal(t, 0, bridge.activeCalls())
	require.NotEmpty(t, res.NoteID)
}

func TestErrorWhitelistGateRejectsBlockedTable(t *testing.T) {
	st := openTestStore(t)
	clock := newFakeClock()
	bridge := newFakeBridge()
	h, _ := newTestHealer(t, st, bridge, clock, nil)

	cases := []BridgeError{
		{Layer: "model_provider", NumericCode: 40110, Message: "auth required"},
		{Layer: "model_provider", NumericCode: 40111, Message: "invalid token"},
		{Layer: "model_provider", NumericCode: 40112, Message: "expired token"},
		{Layer: "model_provider", NumericCode: 40113, Message: "model not configured"},
		{Layer: "model_provider", NumericCode: 40413, Message: "model not found"},
		{Layer: "gateway", NumericCode: 403, Message: "forbidden"},
		{Layer: "gateway", NumericCode: 42010, Message: "tenant forbidden"},
		{Layer: "gateway", NumericCode: 40001, Message: "bad param"},
		{Layer: "gateway", NumericCode: 42002, Message: "field conflict"},
		{Layer: "gateway", NumericCode: 42003, Message: "invalid request"},
		{Layer: "gateway", Category: CategoryQuotaExceeded, Message: "quota gone"},
		{Layer: "gateway", Category: CategoryUserHalt, Message: "interrupted"},
		{Layer: "gateway", Message: "interrupted"},
		{Layer: "gateway", Category: CategoryInternalGateway, Message: "disk full"},
	}
	for i, e := range cases {
		sid := "s-blocked-" + string(rune('a'+i))
		res, err := h.Trigger(context.Background(), TriggerRequest{SessionID: sid, Err: e})
		require.NoErrorf(t, err, "case %d", i)
		require.Falsef(t, res.Allowed, "case %d should be blocked", i)
		require.Equalf(t, "error_whitelist", res.Gate, "case %d", i)
		require.NotEmptyf(t, res.Reason, "case %d reason", i)
	}
	require.Equal(t, 0, bridge.activeCalls())
	_, _, _, snapCalls := bridge.counts()
	require.Equal(t, 0, snapCalls, "blacklisted errors must not even read runtime snapshot")
}

func TestContextLengthRoutesCompactContinueNeverBareContinue(t *testing.T) {
	st := openTestStore(t)
	clock := newFakeClock()
	bridge := newFakeBridge()
	h, _ := newTestHealer(t, st, bridge, clock, func(c *Config) {
		c.WaitCompactionFn = func(ctx context.Context, sessionID string) (bool, string) {
			return true, ""
		}
	})
	res, err := h.Trigger(context.Background(), TriggerRequest{
		SessionID: "s1",
		Err: BridgeError{
			Layer:      "model_provider",
			Category:   CategoryContextLength,
			Message:    "context_length_exceeded",
			SideEffect: SideEffectNone,
		},
	})
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Equal(t, ChannelCompactContinue, res.Channel)
	require.Equal(t, StateSucceeded, res.State)
	calls, puts, compacts, _ := bridge.counts()
	require.Equal(t, 1, compacts)
	require.Equal(t, 1, calls, ":continue happens only after compaction succeeds")
	require.Equal(t, 0, puts, "context overflow must never send a raw B-2 prompt first")
	require.Equal(t, CompactionInstruction, bridge.compactInstructions[0])
	require.Equal(t, res.RecoveryID, bridge.compactPromptIDs[0])
}

func TestDisabledByDefaultAndOverrides(t *testing.T) {
	st := openTestStore(t)
	clock := newFakeClock()
	bridge := newFakeBridge()
	h, _ := newTestHealer(t, st, bridge, clock, nil)

	h.SetEnabled("s1", false)
	res, err := h.Trigger(context.Background(), TriggerRequest{SessionID: "s1", Err: transientErr("disabled session")})
	require.NoError(t, err)
	require.False(t, res.Allowed)
	require.Equal(t, "disabled", res.Gate)
	require.Equal(t, "auto_recovery_disabled", res.Reason)
	require.Equal(t, 0, bridge.activeCalls())

	// Manual trigger is explicit and still works even when auto is disabled.
	res, err = h.TriggerManual(context.Background(), "s1", "", transientErr("manual while disabled"))
	require.NoError(t, err)
	require.True(t, res.Allowed)

	h.SetGlobalEnabled(false)
	require.False(t, h.IsEnabled("s2"))
	h.SetEnabled("s2", true)
	require.True(t, h.IsEnabled("s2"))
	res, err = h.Trigger(context.Background(), TriggerRequest{SessionID: "s2", Err: transientErr("override on")})
	require.NoError(t, err)
	require.True(t, res.Allowed)
}

func TestStatusAndResetBudgetClearsDedupe(t *testing.T) {
	st := openTestStore(t)
	clock := newFakeClock()
	bridge := newFakeBridge()
	h, _ := newTestHealer(t, st, bridge, clock, nil)

	_, err := h.Trigger(context.Background(), TriggerRequest{SessionID: "s1", Err: transientErr("same")})
	require.NoError(t, err)
	clock.Advance(11 * time.Second)
	_, err = h.Trigger(context.Background(), TriggerRequest{SessionID: "s1", Err: transientErr("other")})
	require.NoError(t, err)

	status := h.Status("s1")
	require.Equal(t, "s1", status.SessionID)
	require.Equal(t, 2, status.ConsecutiveAutoRecoveries)
	require.Equal(t, 2, status.MaxAutoRecoveries)
	require.True(t, status.Fused)
	require.True(t, status.Enabled)
	require.False(t, status.UserHalted)
	require.Equal(t, 0, status.BudgetRemaining)
	require.NotZero(t, status.LastRecoveryAtMs)
	require.Len(t, status.RecentRecoveries, 2)

	h.ResetBudget("s1")
	status = h.Status("s1")
	require.Equal(t, 0, status.ConsecutiveAutoRecoveries)
	require.False(t, status.Fused)
	require.Equal(t, 2, status.BudgetRemaining)

	// Dedupe signature window was cleared: same signature is allowed again
	// after the 10s interval.
	clock.Advance(11 * time.Second)
	res, err := h.Trigger(context.Background(), TriggerRequest{SessionID: "s1", FailedTurnID: "turn-2", Err: transientErr("same")})
	require.NoError(t, err)
	require.True(t, res.Allowed)
}

func TestRouteForPureTable(t *testing.T) {
	writable := RuntimeSnapshot{Writable: true}
	locked := RuntimeSnapshot{Writable: false}
	compacting := RuntimeSnapshot{Writable: true, Compacting: true}
	cases := []struct {
		name string
		err  BridgeError
		snap RuntimeSnapshot
		want string
	}{
		{"transient none idle -> b1", transientErr("x"), writable, ChannelB1Continue},
		{"transient unknown -> b2", BridgeError{Layer: "gateway", Category: CategoryTransientNetwork, SideEffect: SideEffectUnknown, Message: "x"}, writable, ChannelB2Prompt},
		{"transient partial -> b2", BridgeError{Layer: "gateway", Category: CategoryTransientNetwork, SideEffect: SideEffectPartial, Message: "x"}, writable, ChannelB2Prompt},
		{"transient compacting -> b2", transientErr("x"), compacting, ChannelB2Prompt},
		{"provider 503 -> b1", BridgeError{Layer: "model_provider", Category: CategoryProviderModel, NumericCode: 503}, writable, ChannelB1Continue},
		{"context length -> compact_continue", BridgeError{Category: CategoryContextLength, Message: "too long"}, writable, ChannelCompactContinue},
		{"attachment -> b2", BridgeError{Category: CategoryAttachmentMissing, Message: "附件失效"}, writable, ChannelB2Prompt},
		{"process restart -> b2", BridgeError{Category: CategoryProcessRestart, SideEffect: SideEffectUnknown}, writable, ChannelB2Prompt},
		{"not writable -> hook_note", transientErr("x"), locked, ChannelHookNote},
		{"unknown category -> b2", BridgeError{Category: CategoryUnknown}, writable, ChannelB2Prompt},
	}
	for _, tc := range cases {
		require.Equalf(t, tc.want, RouteFor(tc.err, tc.snap), tc.name)
	}
}
