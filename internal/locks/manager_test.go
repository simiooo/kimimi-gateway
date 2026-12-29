package locks

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestManagerFacadeAndCloseIdempotent(t *testing.T) {
	m := NewManager()
	ctx := context.Background()

	// Exercise every delegated facade method once.
	h, cf, err := m.AcquireLease(ctx, LeaseRequest{Scope: "session:f", Kind: SubCompact, HolderUserID: "u1", HolderName: "A", Action: "compact"})
	if err != nil || cf != nil {
		t.Fatalf("lease acquire failed: %v %v", cf, err)
	}
	if leases := m.ListLeases("session:f"); len(leases) != 1 {
		t.Fatalf("expected 1 lease, got %d", len(leases))
	}
	if st := m.LeaseStats(); st.ActiveLeases != 1 {
		t.Fatalf("unexpected lease stats: %+v", st)
	}
	if err := h.Renew(); err != nil {
		t.Fatalf("renew failed: %v", err)
	}
	stop := m.StartAutoRenew(ctx, h, time.Second)
	stop()
	h.Release()

	dh, dcf, err := m.AcquireDragLock(ctx, "s1", "p1", "u1", "A", 0)
	if err != nil || dcf != nil {
		t.Fatalf("drag acquire failed: %v %v", dcf, err)
	}
	if err := m.RenewDragLock(dh); err != nil {
		t.Fatalf("drag renew failed: %v", err)
	}
	dh.Release()

	if rev := m.BumpQueueRev("s1", "main"); rev != 1 {
		t.Fatalf("expected rev 1, got %d", rev)
	}
	if rev := m.CurrentQueueRev("s1", "main"); rev != 1 {
		t.Fatalf("expected current rev 1, got %d", rev)
	}
	if cur, ok := m.CompareQueueRev("s1", "main", 1); cur != 1 || !ok {
		t.Fatalf("compare failed: %d %v", cur, ok)
	}
	rel, ok := m.TryAcquireSingleFlight("k", 0)
	if !ok {
		t.Fatal("singleflight acquire failed")
	}
	rel()

	if _, err := m.ApplyFieldChange(ctx, FieldChangeRequest{
		SessionID: "s1", Field: "model", TargetValue: "kimi-k2.5", WriterUserID: "u1", ExpectedFieldRev: 0,
	}, nil); err != nil {
		t.Fatalf("field apply failed: %v", err)
	}
	if rev, val := m.GetFieldRev("s1", "model"); rev != 1 || val != "kimi-k2.5" {
		t.Fatalf("unexpected field state: %d %q", rev, val)
	}
	if rev := m.BumpFieldRevOnUpstreamEvent("s1", "model", "kimi-k3"); rev != 2 {
		t.Fatalf("unexpected bump rev: %d", rev)
	}
	if err := m.CheckMetadataChange("session", "s1", "title", 1, 1); err != nil {
		t.Fatalf("metadata check failed: %v", err)
	}

	res, err := m.DecideInteraction(ctx, "s1", "i1", "approve", "u1", "张三", func(ctx context.Context) (InteractionUpstreamResult, error) {
		return InteractionUpstreamResult{}, nil
	})
	if err != nil || res.Status != DecisionApplied {
		t.Fatalf("decide failed: %+v %v", res, err)
	}
	if _, ok := m.GetInteractionDecision("i1"); !ok {
		t.Fatal("expected cached decision")
	}
	m.ForgetForSession("s1")
	if _, ok := m.GetInteractionDecision("i1"); ok {
		t.Fatal("expected forgotten decision")
	}

	m.Close()
	m.Close() // idempotent
	if _, _, err := m.AcquireLease(ctx, LeaseRequest{Scope: "session:closed", Kind: SubCompact}); !errors.Is(err, ErrManagerClosed) {
		t.Fatalf("expected closed error, got %v", err)
	}
}

func TestStandaloneSubmanagersCloseNoLeak(t *testing.T) {
	ctx := context.Background()
	lm := NewLeaseManager()
	h, cf, err := lm.AcquireLease(ctx, LeaseRequest{Scope: "s", Kind: SubCompact, HolderUserID: "u", HolderName: "A", Action: "compact", TTL: 50 * time.Millisecond})
	if err != nil || cf != nil {
		t.Fatalf("lease acquire failed: %v %v", cf, err)
	}
	_ = h
	lm.Close()
	lm.Close()

	fr := NewFieldRevRegistry()
	if _, err := fr.ApplyFieldChange(ctx, FieldChangeRequest{SessionID: "s", Field: "model", TargetValue: "x", WriterUserID: "u"}, nil); err != nil {
		t.Fatalf("field apply failed: %v", err)
	}
	fr.Close()

	qm := NewQueueManager()
	dh, dcf, err := qm.AcquireDragLock(ctx, "s", "p", "u", "A", 50*time.Millisecond)
	if err != nil || dcf != nil {
		t.Fatalf("drag acquire failed: %v %v", dcf, err)
	}
	_ = dh
	qm.Close()

	im := NewInteractionManager()
	if _, err := im.DecideInteraction(ctx, "s", "i", "approve", "u", "A", func(ctx context.Context) (InteractionUpstreamResult, error) {
		return InteractionUpstreamResult{}, nil
	}); err != nil {
		t.Fatalf("decide failed: %v", err)
	}
	im.Close()
	im.Close()
}

func TestManagerWithFakeClockStep(t *testing.T) {
	clk := newFakeClock()
	m := NewManager(WithClock(clk), WithTimingWheel(10*time.Millisecond, 128))
	defer m.Close()
	ctx := context.Background()
	h, cf, err := m.AcquireLease(ctx, LeaseRequest{Scope: "s", Kind: SubCompact, HolderUserID: "u", HolderName: "A", Action: "compact", TTL: time.Second})
	if err != nil || cf != nil {
		t.Fatalf("acquire failed: %v %v", cf, err)
	}
	clk.Advance(2 * time.Second)
	// Lazy expiry sees fake clock past deadline even before wheel fires.
	if leases := m.ListLeases("s"); len(leases) != 0 {
		t.Fatalf("expected lazy expiry to hide lease, got %+v", leases)
	}
	if err := h.Renew(); !errors.Is(err, ErrLeaseExpired) {
		t.Fatalf("expected expired lease renew failure, got %v", err)
	}
	if h2, cf2, err2 := m.AcquireLease(ctx, LeaseRequest{Scope: "s", Kind: SubCompact, HolderUserID: "u2", HolderName: "B", Action: "compact"}); err2 != nil || cf2 != nil || h2 == nil {
		t.Fatalf("acquire after fake-clock expiry failed: %v %v", cf2, err2)
	}
}
