package locks

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestDecideInteractionSuccessAndIdempotency(t *testing.T) {
	m := NewManager()
	defer m.Close()
	events, unsub := m.Subscribe(64)
	defer unsub()
	ctx := context.Background()

	var upstreamCalls atomic.Int32
	upstreamCall := func(ctx context.Context) (InteractionUpstreamResult, error) {
		upstreamCalls.Add(1)
		return InteractionUpstreamResult{}, nil
	}

	res, err := m.DecideInteraction(ctx, "s1", "i1", "approve", "u_zhang", "张三", upstreamCall)
	if err != nil {
		t.Fatalf("first decide failed: %v", err)
	}
	if res.Status != DecisionApplied || res.InteractionID != "i1" || res.Outcome != "approve" ||
		res.DecidedByUserID != "u_zhang" || res.DecidedByName != "张三" || res.DecidedAtMs == 0 {
		t.Fatalf("unexpected applied result: %+v", res)
	}
	if upstreamCalls.Load() != 1 {
		t.Fatalf("expected 1 upstream call, got %d", upstreamCalls.Load())
	}

	// Same outcome again: idempotent success, no upstream call.
	res2, err := m.DecideInteraction(ctx, "s1", "i1", "approve", "u_li", "李四", upstreamCall)
	if err != nil {
		t.Fatalf("same outcome should be idempotent: %v", err)
	}
	if res2.Status != DecisionAlreadySame || res2.DecidedByUserID != "u_zhang" || res2.DecidedAtMs != res.DecidedAtMs {
		t.Fatalf("unexpected already-same result: %+v", res2)
	}
	if upstreamCalls.Load() != 1 {
		t.Fatalf("idempotent replay must not call upstream, got %d", upstreamCalls.Load())
	}

	// Different outcome: conflict with decider details.
	res3, err := m.DecideInteraction(ctx, "s1", "i1", "reject", "u_li", "李四", upstreamCall)
	var ade *InteractionAlreadyDecidedError
	if !errors.As(err, &ade) {
		t.Fatalf("expected InteractionAlreadyDecidedError, got %v", err)
	}
	if res3.Status != DecisionAlreadyDifferent {
		t.Fatalf("expected DecisionAlreadyDifferent, got %s", res3.Status)
	}
	if ade.ExistingOutcome != "approve" || ade.DecidedByUserID != "u_zhang" || ade.DecidedByName != "张三" || ade.DecidedAtMs == 0 {
		t.Fatalf("conflict lacks decider details: %+v", ade)
	}
	if ade.GatewayCode() != 42006 || ade.HTTPStatus() != 409 || ade.Reason() != "INTERACTION_ALREADY_DECIDED" {
		t.Fatalf("unexpected mapping: %d %d %s", ade.GatewayCode(), ade.HTTPStatus(), ade.Reason())
	}
	if upstreamCalls.Load() != 1 {
		t.Fatalf("conflict must not call upstream, got %d", upstreamCalls.Load())
	}

	cached, ok := m.GetInteractionDecision("i1")
	if !ok || cached.Outcome != "approve" || cached.DecidedByUserID != "u_zhang" {
		t.Fatalf("unexpected cached decision: %+v ok=%v", cached, ok)
	}

	var decidedEvents int
	for _, e := range drainEvents(events) {
		if e.Type == EventInteractionDecided {
			decidedEvents++
			if e.InteractionID != "i1" || e.Outcome != "approve" || e.DecidedByName != "张三" {
				t.Fatalf("unexpected event payload: %+v", e)
			}
		}
	}
	if decidedEvents != 1 {
		t.Fatalf("expected exactly 1 broadcast event, got %d", decidedEvents)
	}
}

func TestDecideInteraction50ConcurrentMixedOutcomes(t *testing.T) {
	m := NewManager()
	defer m.Close()
	ctx := context.Background()
	const total = 50
	const approves = 40

	var upstreamCalls atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})
	var startedOnce sync.Once
	upstreamCall := func(ctx context.Context) (InteractionUpstreamResult, error) {
		upstreamCalls.Add(1)
		startedOnce.Do(func() { close(started) })
		<-release
		return InteractionUpstreamResult{}, nil
	}

	type outcomeRec struct {
		outcome string
		userID  string
		name    string
		res     InteractionDecisionResult
		err     error
	}
	results := make([]outcomeRec, total)
	ready := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < total; i++ {
		outcome := "approve"
		if i >= approves {
			outcome = "reject"
		}
		results[i].outcome = outcome
		results[i].userID = "u" + string(rune('A'+i%26))
		results[i].name = results[i].userID
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-ready
			r, err := m.DecideInteraction(ctx, "s1", "i50", results[i].outcome, results[i].userID, results[i].name, upstreamCall)
			results[i].res = r
			results[i].err = err
		}(i)
	}
	close(ready)
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("upstreamCall was never invoked")
	}
	// Wait until the other 49 goroutines are blocked waiting on the in-flight filler.
	waitFor(t, 5*time.Second, func() bool {
		st := m.Interactions.Stats()
		return st.InFlight == 1 && st.Waiters == total-1
	}, "all waiters should be blocked on in-flight decision")
	close(release)
	wg.Wait()

	if upstreamCalls.Load() != 1 {
		t.Fatalf("upstreamCall must execute exactly once, got %d", upstreamCalls.Load())
	}

	var appliedOutcome string
	var applied int
	for _, r := range results {
		if r.res.Status == DecisionApplied {
			applied++
			appliedOutcome = r.outcome
		}
	}
	if applied != 1 {
		t.Fatalf("expected exactly 1 applied result, got %d", applied)
	}
	if appliedOutcome == "" {
		t.Fatal("applied outcome missing")
	}
	var same, different int
	for _, r := range results {
		if r.res.Status == DecisionApplied {
			if r.err != nil {
				t.Fatalf("applied result had error: %v", r.err)
			}
			continue
		}
		if r.outcome == appliedOutcome {
			if r.err != nil || r.res.Status != DecisionAlreadySame {
				t.Fatalf("same outcome should get DecisionAlreadySame: %+v err=%v", r.res, r.err)
			}
			same++
		} else {
			var ade *InteractionAlreadyDecidedError
			if !errors.As(r.err, &ade) {
				t.Fatalf("different outcome should get InteractionAlreadyDecidedError, got %v", r.err)
			}
			if r.res.Status != DecisionAlreadyDifferent {
				t.Fatalf("expected DecisionAlreadyDifferent, got %s", r.res.Status)
			}
			if ade.ExistingOutcome != appliedOutcome || ade.DecidedByUserID == "" || ade.DecidedByName == "" {
				t.Fatalf("conflict missing existing decision info: %+v", ade)
			}
			different++
		}
	}
	wantSame := total - 1 - (total - approves)
	if appliedOutcome == "reject" {
		wantSame = total - 1 - approves
	}
	if same != wantSame {
		t.Fatalf("same outcome count=%d want %d (applied=%s)", same, wantSame, appliedOutcome)
	}
	if same+different != total-1 {
		t.Fatalf("unexpected classification: same=%d different=%d", same, different)
	}
	st := m.Interactions.Stats()
	if st.Broadcasts != 1 || st.Applied != 1 {
		t.Fatalf("expected 1 broadcast/applied, got %+v", st)
	}
}

func TestInteractionCacheRetentionWithFakeClock(t *testing.T) {
	clk := newFakeClock()
	m := NewManager(WithClock(clk))
	defer m.Close()
	ctx := context.Background()
	var calls atomic.Int32
	upstream := func(ctx context.Context) (InteractionUpstreamResult, error) {
		calls.Add(1)
		return InteractionUpstreamResult{}, nil
	}
	res, err := m.DecideInteraction(ctx, "s1", "i-cache", "approve", "u1", "张三", upstream)
	if err != nil || res.Status != DecisionApplied {
		t.Fatalf("decide failed: %+v %v", res, err)
	}
	clk.Advance(9 * time.Minute)
	if cached, ok := m.GetInteractionDecision("i-cache"); !ok || cached.Outcome != "approve" {
		t.Fatalf("expected cache hit at 9min: %+v ok=%v", cached, ok)
	}
	res2, err := m.DecideInteraction(ctx, "s1", "i-cache", "approve", "u2", "李四", upstream)
	if err != nil || res2.Status != DecisionAlreadySame {
		t.Fatalf("expected idempotent hit at 9min: %+v err=%v", res2, err)
	}
	if calls.Load() != 1 {
		t.Fatalf("cache hit should not call upstream, calls=%d", calls.Load())
	}
	clk.Advance(2 * time.Minute) // total 11min > 10min retention
	if _, ok := m.GetInteractionDecision("i-cache"); ok {
		t.Fatal("expected cache entry evicted after 10min retention")
	}
	// After expiry a fresh decision is treated as a new request (upstream is
	// authoritative and will report 40902 if already ended there).
	res3, err := m.DecideInteraction(ctx, "s1", "i-cache", "approve", "u2", "李四", upstream)
	if err != nil || res3.Status != DecisionApplied {
		t.Fatalf("expected fresh decision after cache expiry: %+v err=%v", res3, err)
	}
	if calls.Load() != 2 {
		t.Fatalf("expected upstream call after cache expiry, calls=%d", calls.Load())
	}
}

func TestInteractionUpstreamTerminalCodesCached(t *testing.T) {
	cases := []struct {
		code       int
		wantStatus InteractionDecisionStatus
	}{
		{UpstreamCodeAlreadyDecided, AlreadyEndedUpstream},
		{UpstreamCodeInteractionExpired, InteractionExpired},
		{UpstreamCodeInteractionCancelled, InteractionExpired},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("code_%d", tc.code), func(t *testing.T) {
			m := NewManager()
			defer m.Close()
			ctx := context.Background()
			var calls atomic.Int32
			upstream := func(ctx context.Context) (InteractionUpstreamResult, error) {
				calls.Add(1)
				return InteractionUpstreamResult{}, &UpstreamError{Code: tc.code, Msg: "terminal"}
			}
			res, err := m.DecideInteraction(ctx, "s1", "it", "approve", "u1", "张三", upstream)
			var ue *UpstreamError
			if !errors.As(err, &ue) || ue.Code != tc.code {
				t.Fatalf("expected UpstreamError code %d, got %v", tc.code, err)
			}
			if res.Status != tc.wantStatus || res.UpstreamCode != tc.code {
				t.Fatalf("unexpected result: %+v", res)
			}
			if calls.Load() != 1 {
				t.Fatalf("expected 1 upstream call, got %d", calls.Load())
			}
			// Subsequent requests (same or different outcome) converge from cache.
			for _, outcome := range []string{"approve", "reject"} {
				r2, err2 := m.DecideInteraction(ctx, "s1", "it", outcome, "u2", "李四", upstream)
				var ue2 *UpstreamError
				if !errors.As(err2, &ue2) || ue2.Code != tc.code {
					t.Fatalf("expected cached UpstreamError code %d, got %v", tc.code, err2)
				}
				if r2.Status != tc.wantStatus {
					t.Fatalf("expected cached status %s, got %s", tc.wantStatus, r2.Status)
				}
			}
			if calls.Load() != 1 {
				t.Fatalf("terminal cache must not repeat upstream calls, got %d", calls.Load())
			}
			cached, ok := m.GetInteractionDecision("it")
			if !ok || cached.Status != tc.wantStatus || cached.UpstreamCode != tc.code {
				t.Fatalf("unexpected cached terminal entry: %+v ok=%v", cached, ok)
			}
		})
	}
}

func TestInteractionTimeoutVerifyUnprocessedAllowsRetry(t *testing.T) {
	m := NewManager()
	defer m.Close()
	ctx := context.Background()
	var calls atomic.Int32
	var verifyCalls atomic.Int32
	upstream := func(ctx context.Context) (InteractionUpstreamResult, error) {
		if calls.Add(1) == 1 {
			return InteractionUpstreamResult{}, context.DeadlineExceeded // ambiguous network timeout
		}
		return InteractionUpstreamResult{}, nil
	}
	m.SetInteractionVerifyFn(func(ctx context.Context) (bool, string, error) {
		verifyCalls.Add(1)
		return false, "", nil
	})
	res, err := m.DecideInteraction(ctx, "s1", "i-timeout", "approve", "u1", "张三", upstream)
	if !errors.Is(err, context.DeadlineExceeded) || res.Status != DecisionOutcomeUnknown {
		t.Fatalf("expected unknown outcome with timeout err, got res=%+v err=%v", res, err)
	}
	if calls.Load() != 1 {
		t.Fatalf("expected 1 upstream call, got %d", calls.Load())
	}
	// Same outcome retries only after VerifyFn confirms upstream did not process.
	res2, err2 := m.DecideInteraction(ctx, "s1", "i-timeout", "approve", "u1", "张三", upstream)
	if err2 != nil || res2.Status != DecisionApplied {
		t.Fatalf("retry after verify-unprocessed failed: res=%+v err=%v", res2, err2)
	}
	if calls.Load() != 2 || verifyCalls.Load() != 1 {
		t.Fatalf("expected 2 upstream calls and 1 verify call, got calls=%d verify=%d", calls.Load(), verifyCalls.Load())
	}
	if cached, ok := m.GetInteractionDecision("i-timeout"); !ok || cached.Outcome != "approve" {
		t.Fatalf("expected cached decision: %+v ok=%v", cached, ok)
	}
}

func TestInteractionUnknownDifferentOutcomePendingWithoutVerify(t *testing.T) {
	m := NewManager()
	defer m.Close()
	ctx := context.Background()
	var calls atomic.Int32
	upstream := func(ctx context.Context) (InteractionUpstreamResult, error) {
		calls.Add(1)
		return InteractionUpstreamResult{}, errors.New("network reset")
	}
	res, err := m.DecideInteraction(ctx, "s1", "i-unk", "approve", "u1", "张三", upstream)
	if err == nil || res.Status != DecisionOutcomeUnknown {
		t.Fatalf("expected unknown outcome error, got %+v %v", res, err)
	}
	// Same outcome without VerifyFn cannot retry.
	res2, err2 := m.DecideInteraction(ctx, "s1", "i-unk", "approve", "u1", "张三", upstream)
	if !errors.Is(err2, ErrInteractionOutcomeUnknown) || res2.Status != DecisionOutcomeUnknown {
		t.Fatalf("expected ErrInteractionOutcomeUnknown, got %+v %v", res2, err2)
	}
	// Different outcome must return 409 pending verification.
	res3, err3 := m.DecideInteraction(ctx, "s1", "i-unk", "reject", "u2", "李四", upstream)
	var pve *InteractionPendingVerificationError
	if !errors.As(err3, &pve) {
		t.Fatalf("expected InteractionPendingVerificationError, got %v", err3)
	}
	if pve.GatewayCode() != 42006 || pve.HTTPStatus() != 409 {
		t.Fatalf("unexpected pending error mapping: %d %d", pve.GatewayCode(), pve.HTTPStatus())
	}
	if pve.LastAttemptOutcome != "approve" || pve.RequestedOutcome != "reject" {
		t.Fatalf("unexpected pending error fields: %+v", pve)
	}
	if res3.Status != DecisionOutcomeUnknown {
		t.Fatalf("expected outcome unknown status, got %s", res3.Status)
	}
	if calls.Load() != 1 {
		t.Fatalf("pending verification must not call upstream, got %d", calls.Load())
	}
}

func TestInteractionVerifyConfirmsAlreadyDecided(t *testing.T) {
	m := NewManager()
	defer m.Close()
	events, unsub := m.Subscribe(64)
	defer unsub()
	ctx := context.Background()
	var calls atomic.Int32
	upstream := func(ctx context.Context) (InteractionUpstreamResult, error) {
		calls.Add(1)
		return InteractionUpstreamResult{}, context.DeadlineExceeded
	}
	if _, err := m.DecideInteraction(ctx, "s1", "i-ver", "approve", "u1", "张三", upstream); err == nil {
		t.Fatal("expected timeout error")
	}
	m.SetInteractionVerifyFn(func(ctx context.Context) (bool, string, error) {
		return true, "approve", nil
	})
	res, err := m.DecideInteraction(ctx, "s1", "i-ver", "approve", "u2", "李四", upstream)
	if err != nil || res.Status != DecisionAlreadySame || res.Outcome != "approve" {
		t.Fatalf("expected already-same via verification, got %+v %v", res, err)
	}
	if res.DecidedByUserID != "u1" || res.DecidedByName != "张三" {
		t.Fatalf("expected original attempt decider preserved, got %+v", res)
	}
	if calls.Load() != 1 {
		t.Fatalf("verification-confirmed decision must not call upstream again, got %d", calls.Load())
	}
	// Now cached as decided: different outcome conflicts.
	_, err2 := m.DecideInteraction(ctx, "s1", "i-ver", "reject", "u3", "王五", upstream)
	var ade *InteractionAlreadyDecidedError
	if !errors.As(err2, &ade) || ade.ExistingOutcome != "approve" || ade.DecidedByName != "张三" {
		t.Fatalf("expected AlreadyDecided conflict, got %v", err2)
	}
	if calls.Load() != 1 {
		t.Fatalf("expected no more upstream calls, got %d", calls.Load())
	}
	var decidedEvents int
	for _, e := range drainEvents(events) {
		if e.Type == EventInteractionDecided {
			decidedEvents++
		}
	}
	if decidedEvents != 1 {
		t.Fatalf("expected exactly 1 broadcast after verification, got %d", decidedEvents)
	}
}

func TestInteractionVerifyErrorKeepsUnknownThenRetries(t *testing.T) {
	m := NewManager()
	defer m.Close()
	ctx := context.Background()
	var calls atomic.Int32
	upstream := func(ctx context.Context) (InteractionUpstreamResult, error) {
		if calls.Add(1) == 1 {
			return InteractionUpstreamResult{}, context.DeadlineExceeded
		}
		return InteractionUpstreamResult{}, nil
	}
	if _, err := m.DecideInteraction(ctx, "s1", "i-verr", "approve", "u1", "张三", upstream); err == nil {
		t.Fatal("expected timeout")
	}
	m.SetInteractionVerifyFn(func(ctx context.Context) (bool, string, error) {
		return false, "", errors.New("control plane unavailable")
	})
	res, err := m.DecideInteraction(ctx, "s1", "i-verr", "approve", "u1", "张三", upstream)
	if !errors.Is(err, ErrInteractionOutcomeUnknown) || res.Status != DecisionOutcomeUnknown {
		t.Fatalf("expected still unknown after verify error, got %+v %v", res, err)
	}
	_, err2 := m.DecideInteraction(ctx, "s1", "i-verr", "reject", "u2", "李四", upstream)
	var pve *InteractionPendingVerificationError
	if !errors.As(err2, &pve) {
		t.Fatalf("expected pending verification error, got %v", err2)
	}
	if calls.Load() != 1 {
		t.Fatalf("failed verify must not call upstream, got %d", calls.Load())
	}
	m.SetInteractionVerifyFn(func(ctx context.Context) (bool, string, error) {
		return false, "", nil
	})
	res3, err3 := m.DecideInteraction(ctx, "s1", "i-verr", "approve", "u1", "张三", upstream)
	if err3 != nil || res3.Status != DecisionApplied {
		t.Fatalf("expected retry success after verify cleared, got %+v %v", res3, err3)
	}
	if calls.Load() != 2 {
		t.Fatalf("expected 2 upstream calls, got %d", calls.Load())
	}
}

func TestInteractionVerifySingleFlight(t *testing.T) {
	m := NewManager()
	defer m.Close()
	ctx := context.Background()
	var upstreamCalls atomic.Int32
	upstream := func(ctx context.Context) (InteractionUpstreamResult, error) {
		if upstreamCalls.Add(1) == 1 {
			return InteractionUpstreamResult{}, context.DeadlineExceeded
		}
		return InteractionUpstreamResult{}, nil
	}
	if _, err := m.DecideInteraction(ctx, "s1", "i-vsf", "approve", "u1", "张三", upstream); err == nil {
		t.Fatal("expected timeout")
	}
	var verifyCalls atomic.Int32
	verifyStarted := make(chan struct{})
	verifyRelease := make(chan struct{})
	var once sync.Once
	m.SetInteractionVerifyFn(func(ctx context.Context) (bool, string, error) {
		verifyCalls.Add(1)
		once.Do(func() { close(verifyStarted) })
		<-verifyRelease
		return false, "", nil
	})
	const n = 10
	var wg sync.WaitGroup
	errs := make([]error, n)
	statuses := make([]InteractionDecisionStatus, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			res, err := m.DecideInteraction(ctx, "s1", "i-vsf", "approve", "u1", "张三", upstream)
			errs[i] = err
			statuses[i] = res.Status
		}(i)
	}
	select {
	case <-verifyStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("verifyFn was never invoked")
	}
	waitFor(t, 5*time.Second, func() bool {
		return m.Interactions.Stats().Waiters == n-1
	}, "all callers should wait on the single-flight verification")
	close(verifyRelease)
	wg.Wait()
	if verifyCalls.Load() != 1 {
		t.Fatalf("verifyFn must run once, got %d", verifyCalls.Load())
	}
	if upstreamCalls.Load() != 2 {
		t.Fatalf("expected 1 retry upstream call (total 2), got %d", upstreamCalls.Load())
	}
	applied, same := 0, 0
	for i := 0; i < n; i++ {
		if errs[i] != nil {
			t.Fatalf("call %d returned error: %v", i, errs[i])
		}
		switch statuses[i] {
		case DecisionApplied:
			applied++
		case DecisionAlreadySame:
			same++
		default:
			t.Fatalf("unexpected status %s", statuses[i])
		}
	}
	if applied != 1 || same != n-1 {
		t.Fatalf("expected 1 applied + %d already-same, got applied=%d same=%d", n-1, applied, same)
	}
}

func TestInteractionForgetForSession(t *testing.T) {
	m := NewManager()
	defer m.Close()
	ctx := context.Background()
	var callsS1, callsS2 atomic.Int32
	mk := func(c *atomic.Int32) func(context.Context) (InteractionUpstreamResult, error) {
		return func(ctx context.Context) (InteractionUpstreamResult, error) {
			c.Add(1)
			return InteractionUpstreamResult{}, nil
		}
	}
	if _, err := m.DecideInteraction(ctx, "s1", "i1", "approve", "u1", "张三", mk(&callsS1)); err != nil {
		t.Fatalf("s1 decide failed: %v", err)
	}
	if _, err := m.DecideInteraction(ctx, "s2", "i2", "approve", "u1", "张三", mk(&callsS2)); err != nil {
		t.Fatalf("s2 decide failed: %v", err)
	}
	m.ForgetForSession("s1")
	if _, ok := m.GetInteractionDecision("i1"); ok {
		t.Fatal("s1 cache should be cleared")
	}
	if _, ok := m.GetInteractionDecision("i2"); !ok {
		t.Fatal("s2 cache should remain")
	}
	// s1 fresh decision calls upstream again; s2 still served from cache.
	if res, err := m.DecideInteraction(ctx, "s1", "i1", "approve", "u1", "张三", mk(&callsS1)); err != nil || res.Status != DecisionApplied {
		t.Fatalf("s1 fresh decide failed: %+v %v", res, err)
	}
	if res, err := m.DecideInteraction(ctx, "s2", "i2", "approve", "u1", "张三", mk(&callsS2)); err != nil || res.Status != DecisionAlreadySame {
		t.Fatalf("s2 cached decide failed: %+v %v", res, err)
	}
	if callsS1.Load() != 2 || callsS2.Load() != 1 {
		t.Fatalf("unexpected call counts: s1=%d s2=%d", callsS1.Load(), callsS2.Load())
	}
}

func TestInteractionPendingWaiterCtxCancel(t *testing.T) {
	m := NewManager()
	defer m.Close()
	upstreamStarted := make(chan struct{})
	upstreamRelease := make(chan struct{})
	var calls atomic.Int32
	upstream := func(ctx context.Context) (InteractionUpstreamResult, error) {
		calls.Add(1)
		close(upstreamStarted)
		<-upstreamRelease
		return InteractionUpstreamResult{}, nil
	}
	firstDone := make(chan InteractionDecisionResult, 1)
	go func() {
		res, _ := m.DecideInteraction(context.Background(), "s1", "i-wait", "approve", "u1", "张三", upstream)
		firstDone <- res
	}()
	select {
	case <-upstreamStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("upstream never started")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	res, err := m.DecideInteraction(ctx, "s1", "i-wait", "approve", "u2", "李四", upstream)
	if !errors.Is(err, context.DeadlineExceeded) || res.Status != DecisionOutcomeUnknown {
		t.Fatalf("expected ctx deadline for waiter, got %+v %v", res, err)
	}
	waitFor(t, time.Second, func() bool { return m.Interactions.Stats().Waiters == 0 }, "waiter counter should decrement")
	close(upstreamRelease)
	first := <-firstDone
	if first.Status != DecisionApplied {
		t.Fatalf("first caller should be applied, got %+v", first)
	}
	if calls.Load() != 1 {
		t.Fatalf("expected exactly 1 upstream call, got %d", calls.Load())
	}
	// Follow-up converges idempotently.
	res3, err3 := m.DecideInteraction(context.Background(), "s1", "i-wait", "approve", "u2", "李四", upstream)
	if err3 != nil || res3.Status != DecisionAlreadySame {
		t.Fatalf("expected already-same, got %+v %v", res3, err3)
	}
}

func TestInteractionOnDecidedCallbackOnceAndNonBlocking(t *testing.T) {
	m := NewManager()
	defer m.Close()
	type cb struct {
		sessionID, interactionID, outcome, decidedBy string
	}
	cbCh := make(chan cb, 8)
	m.OnInteractionDecided(func(sessionID, interactionID, outcome, decidedBy string) {
		cbCh <- cb{sessionID, interactionID, outcome, decidedBy}
	})
	ctx := context.Background()
	var calls atomic.Int32
	upstream := func(ctx context.Context) (InteractionUpstreamResult, error) {
		calls.Add(1)
		return InteractionUpstreamResult{}, nil
	}
	if _, err := m.DecideInteraction(ctx, "s1", "i-cb", "approve", "u_zhang", "张三", upstream); err != nil {
		t.Fatalf("decide failed: %v", err)
	}
	waitFor(t, 5*time.Second, func() bool {
		return m.eng.decScheduled.Load() == 1 && m.eng.decProcessed.Load() == 1
	}, "callback should be dispatched exactly once")
	select {
	case got := <-cbCh:
		if got.sessionID != "s1" || got.interactionID != "i-cb" || got.outcome != "approve" || got.decidedBy != "u_zhang" {
			t.Fatalf("unexpected callback args: %+v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("callback was not invoked")
	}
	// Replays must not trigger another callback.
	if _, err := m.DecideInteraction(ctx, "s1", "i-cb", "approve", "u2", "李四", upstream); err != nil {
		t.Fatalf("idempotent replay failed: %v", err)
	}
	_, _ = m.DecideInteraction(ctx, "s1", "i-cb", "reject", "u2", "李四", upstream)
	if m.eng.decScheduled.Load() != 1 || m.eng.decProcessed.Load() != 1 {
		t.Fatalf("callback scheduled more than once: scheduled=%d processed=%d", m.eng.decScheduled.Load(), m.eng.decProcessed.Load())
	}

	// Slow callback must not block lock operations or DecideInteraction.
	callbackEntered := make(chan struct{})
	callbackRelease := make(chan struct{})
	m.OnInteractionDecided(func(sessionID, interactionID, outcome, decidedBy string) {
		close(callbackEntered)
		<-callbackRelease
	})
	done := make(chan error, 1)
	go func() {
		_, err := m.DecideInteraction(ctx, "s2", "i-slow", "approve", "u1", "张三", upstream)
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("slow callback blocked DecideInteraction: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("DecideInteraction blocked on slow callback")
	}
	select {
	case <-callbackEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("slow callback never started")
	}
	// Lock operations still proceed while callback blocks.
	h, cf, err := m.AcquireLease(ctx, LeaseRequest{Scope: "session:cb", Kind: SubCompact, HolderUserID: "u1", HolderName: "A", Action: "compact"})
	if err != nil || cf != nil {
		t.Fatalf("lease op failed while callback blocked: %v %v", cf, err)
	}
	h.Release()
	close(callbackRelease)
	waitFor(t, 5*time.Second, func() bool {
		return m.eng.decProcessed.Load() == m.eng.decScheduled.Load() && m.eng.decScheduled.Load() == 2
	}, "slow callback should complete after release")
}

func TestInteractionInvalidAndClosed(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	upstream := func(ctx context.Context) (InteractionUpstreamResult, error) { return InteractionUpstreamResult{}, nil }
	if _, err := m.DecideInteraction(ctx, "", "i", "approve", "u1", "A", upstream); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("expected invalid session, got %v", err)
	}
	if _, err := m.DecideInteraction(ctx, "s", "", "approve", "u1", "A", upstream); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("expected invalid interaction, got %v", err)
	}
	if _, err := m.DecideInteraction(ctx, "s", "i", "", "u1", "A", upstream); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("expected invalid outcome, got %v", err)
	}
	if _, err := m.DecideInteraction(ctx, "s", "i", "approve", "u1", "A", nil); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("expected invalid upstreamCall, got %v", err)
	}
	if _, ok := m.GetInteractionDecision("missing"); ok {
		t.Fatal("unknown interaction should return false")
	}
	m.Close()
	if _, err := m.DecideInteraction(ctx, "s", "i", "approve", "u1", "A", upstream); !errors.Is(err, ErrManagerClosed) {
		t.Fatalf("expected closed error, got %v", err)
	}
}
