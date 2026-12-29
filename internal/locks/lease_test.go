package locks

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestMutexGroupsConflictMatrix(t *testing.T) {
	kinds := []string{SubCompact, SubHistory, SubLifecycle}
	for _, a := range kinds {
		for _, b := range kinds {
			if !MutexGroupsConflict(a, b) {
				t.Errorf("expected conflict between %q and %q", a, b)
			}
		}
	}
	// Unknown kinds only conflict with themselves; empty never conflicts.
	cases := []struct {
		a, b string
		want bool
	}{
		{"", SubCompact, false},
		{SubCompact, "", false},
		{"", "", false},
		{"custom", "custom", true},
		{"custom", SubCompact, false},
		{SubCompact, "custom", false},
		{"custom", SubLifecycle, true},
		{SubLifecycle, "custom", true},
	}
	for _, tc := range cases {
		if got := MutexGroupsConflict(tc.a, tc.b); got != tc.want {
			t.Errorf("MutexGroupsConflict(%q,%q)=%v want %v", tc.a, tc.b, got, tc.want)
		}
	}
}

func TestAcquireLeaseSameSubgroupContention(t *testing.T) {
	m := NewManager()
	defer m.Close()
	scope := "session:s1"
	const n = 20
	var wg sync.WaitGroup
	var wins atomic.Int32
	var mu sync.Mutex
	var conflicts []*LockConflictError
	var handles []*LeaseHandle
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			h, conflict, err := m.AcquireLease(context.Background(), LeaseRequest{
				Scope: scope, Kind: SubCompact, HolderUserID: "u1", HolderName: "张三", Action: "compact",
			})
			if err != nil {
				t.Errorf("unexpected error: %v", err)
				return
			}
			if h != nil {
				wins.Add(1)
				mu.Lock()
				handles = append(handles, h)
				mu.Unlock()
			}
			if conflict != nil {
				mu.Lock()
				conflicts = append(conflicts, conflict)
				mu.Unlock()
			}
		}(i)
	}
	close(start)
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatalf("expected exactly 1 winner, got %d", wins.Load())
	}
	if len(conflicts) != n-1 {
		t.Fatalf("expected %d conflicts, got %d", n-1, len(conflicts))
	}
	for _, c := range conflicts {
		if c.HolderName != "张三" || c.HolderUserID != "u1" || c.Action != "compact" || c.Scope != scope {
			t.Fatalf("conflict missing holder details: %+v", c)
		}
		if c.GatewayCode() != 42001 || c.HTTPStatus() != 409 {
			t.Fatalf("unexpected code mapping: %d %d", c.GatewayCode(), c.HTTPStatus())
		}
		if c.ExpiresAtMs == 0 {
			t.Fatalf("conflict missing expires_at_ms")
		}
	}
	handles[0].Release()
}

func TestLeaseDifferentKindsLifecycleBlocksAll(t *testing.T) {
	m := NewManager()
	defer m.Close()
	ctx := context.Background()
	for _, existingKind := range []string{SubCompact, SubHistory, SubLifecycle} {
		scope := "session:" + existingKind
		h, cf, err := m.AcquireLease(ctx, LeaseRequest{Scope: scope, Kind: existingKind, HolderUserID: "u1", HolderName: "A", Action: existingKind})
		if err != nil || cf != nil || h == nil {
			t.Fatalf("initial acquire failed: h=%v cf=%v err=%v", h, cf, err)
		}
		if existingKind == SubLifecycle {
			for _, other := range []string{SubCompact, SubHistory, SubLifecycle} {
				if _, cf2, err := m.AcquireLease(ctx, LeaseRequest{Scope: scope, Kind: other, HolderUserID: "u2", HolderName: "B", Action: other}); err != nil || cf2 == nil {
					t.Fatalf("lifecycle should block %s: cf=%v err=%v", other, cf2, err)
				}
			}
		} else {
			// compact <-> history are conservatively mutually exclusive too
			other := SubCompact
			if existingKind == SubCompact {
				other = SubHistory
			}
			if _, cf2, err := m.AcquireLease(ctx, LeaseRequest{Scope: scope, Kind: other, HolderUserID: "u2", HolderName: "B", Action: other}); err != nil || cf2 == nil {
				t.Fatalf("%s should conflict with %s: cf=%v err=%v", existingKind, other, cf2, err)
			}
		}
		h.Release()
	}
}

func TestLeaseTTLExpiresAutomatically(t *testing.T) {
	m := NewManager()
	defer m.Close()
	ctx := context.Background()
	h, cf, err := m.AcquireLease(ctx, LeaseRequest{
		Scope: "session:ttl", Kind: SubCompact, HolderUserID: "u1", HolderName: "张三",
		Action: "compact", TTL: 60 * time.Millisecond,
	})
	if err != nil || cf != nil || h == nil {
		t.Fatalf("acquire failed: %v %v", cf, err)
	}
	var second *LeaseHandle
	waitFor(t, 5*time.Second, func() bool {
		h2, cf2, err2 := m.AcquireLease(ctx, LeaseRequest{
			Scope: "session:ttl", Kind: SubCompact, HolderUserID: "u2", HolderName: "李四", Action: "compact",
		})
		if err2 != nil {
			t.Errorf("unexpected err: %v", err2)
			return false
		}
		if h2 != nil && cf2 == nil {
			second = h2
			return true
		}
		return false
	}, "lease should auto-expire via timing wheel")
	if second == nil {
		t.Fatal("second acquire never succeeded")
	}
	second.Release()
	waitFor(t, time.Second, func() bool { return m.LeaseStats().ExpiredTotal >= 1 }, "expired counter should increment")
	// Renewing the expired original handle must fail.
	if err := h.Renew(); !errors.Is(err, ErrLeaseExpired) {
		t.Fatalf("expected ErrLeaseExpired, got %v", err)
	}
}

func TestLeaseRenewExtendsExpiry(t *testing.T) {
	m := NewManager()
	defer m.Close()
	ctx := context.Background()
	h, cf, err := m.AcquireLease(ctx, LeaseRequest{
		Scope: "session:renew", Kind: SubHistory, HolderUserID: "u1", HolderName: "A",
		Action: "undo", TTL: 90 * time.Millisecond,
	})
	if err != nil || cf != nil {
		t.Fatalf("acquire failed: %v %v", cf, err)
	}
	firstExpiry := h.ExpiresAt()
	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) {
		if err := h.Renew(); err != nil {
			t.Fatalf("renew failed: %v", err)
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !h.ExpiresAt().After(firstExpiry) {
		t.Fatalf("expiry was not extended: first=%v now=%v", firstExpiry, h.ExpiresAt())
	}
	// Still held despite original TTL elapsing.
	if _, cf2, _ := m.AcquireLease(ctx, LeaseRequest{Scope: "session:renew", Kind: SubHistory, HolderUserID: "u2", HolderName: "B", Action: "undo"}); cf2 == nil {
		t.Fatal("expected lock to still be held after renewals")
	}
	h.Release()
	if _, cf3, _ := m.AcquireLease(ctx, LeaseRequest{Scope: "session:renew", Kind: SubHistory, HolderUserID: "u2", HolderName: "B", Action: "undo"}); cf3 != nil {
		t.Fatalf("expected acquire to succeed after release, got %v", cf3)
	}
}

func TestLateHandleReleaseDoesNotReleaseNewLease(t *testing.T) {
	m := NewManager()
	defer m.Close()
	ctx := context.Background()
	oldHandle, cf, err := m.AcquireLease(ctx, LeaseRequest{
		Scope: "session:late", Kind: SubCompact, HolderUserID: "u1", HolderName: "张三",
		Action: "compact", TTL: 60 * time.Millisecond,
	})
	if err != nil || cf != nil {
		t.Fatalf("old acquire failed: %v %v", cf, err)
	}
	var newHandle *LeaseHandle
	waitFor(t, 5*time.Second, func() bool {
		h, cf2, err2 := m.AcquireLease(ctx, LeaseRequest{
			Scope: "session:late", Kind: SubCompact, HolderUserID: "u2", HolderName: "李四",
			Action: "compact", TTL: 5 * time.Second,
		})
		if err2 != nil {
			t.Errorf("unexpected err: %v", err2)
			return false
		}
		if h != nil && cf2 == nil {
			newHandle = h
			return true
		}
		return false
	}, "old lease should expire")
	if oldHandle.LeaseID == newHandle.LeaseID || oldHandle.Token == newHandle.Token {
		t.Fatal("new lease must have fresh lease id/token")
	}
	// Old handle's late release must NOT delete the new holder's lease.
	oldHandle.Release()
	h3, cf3, err3 := m.AcquireLease(ctx, LeaseRequest{Scope: "session:late", Kind: SubCompact, HolderUserID: "u3", HolderName: "王五", Action: "compact"})
	if err3 != nil {
		t.Fatalf("unexpected err: %v", err3)
	}
	if h3 != nil || cf3 == nil || cf3.HolderName != "李四" {
		t.Fatalf("new lease was wrongly released: h3=%v cf3=%+v", h3, cf3)
	}
	leases := m.ListLeases("session:late")
	if len(leases) != 1 || leases[0].HolderName != "李四" {
		t.Fatalf("unexpected leases: %+v", leases)
	}
	newHandle.Release()
}

func TestLeaseReleaseIdempotentTenTimes(t *testing.T) {
	m := NewManager()
	defer m.Close()
	ctx := context.Background()
	h, cf, err := m.AcquireLease(ctx, LeaseRequest{Scope: "session:idem", Kind: SubCompact, HolderUserID: "u1", HolderName: "A", Action: "compact"})
	if err != nil || cf != nil {
		t.Fatalf("acquire failed: %v %v", cf, err)
	}
	events, unsub := m.Subscribe(32)
	defer unsub()
	for i := 0; i < 10; i++ {
		h.Release()
	}
	stats := m.LeaseStats()
	if stats.ReleasedTotal != 1 || stats.ActiveLeases != 0 {
		t.Fatalf("release not idempotent: %+v", stats)
	}
	released := 0
	for _, evt := range drainEvents(events) {
		if evt.Type == EventLeaseReleased {
			released++
		}
	}
	if released != 1 {
		t.Fatalf("expected exactly 1 release event, got %d", released)
	}
}

func TestLeaseListAndStats(t *testing.T) {
	m := NewManager()
	defer m.Close()
	ctx := context.Background()
	h1, _, _ := m.AcquireLease(ctx, LeaseRequest{Scope: "session:a", Kind: SubCompact, HolderUserID: "u1", HolderName: "A", Action: "compact"})
	h2, _, _ := m.AcquireLease(ctx, LeaseRequest{Scope: "session:b", Kind: SubLifecycle, HolderUserID: "u2", HolderName: "B", Action: "delete"})
	defer h1.Release()
	defer h2.Release()
	if got := m.ListLeases("session:a"); len(got) != 1 || got[0].Kind != SubCompact || got[0].HolderName != "A" {
		t.Fatalf("scope list mismatch: %+v", got)
	}
	if got := m.ListLeases(""); len(got) != 2 {
		t.Fatalf("expected 2 leases across scopes, got %d", len(got))
	}
	st := m.LeaseStats()
	if st.ActiveLeases != 2 || st.AcquiredTotal != 2 {
		t.Fatalf("unexpected stats: %+v", st)
	}
}

func TestStartAutoRenewKeepsLeaseAliveUntilCancel(t *testing.T) {
	m := NewManager()
	defer m.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	scope := "session:autorenew"
	h, cf, err := m.AcquireLease(ctx, LeaseRequest{
		Scope: scope, Kind: SubCompact, HolderUserID: "u1", HolderName: "A",
		Action: "compact", TTL: 80 * time.Millisecond,
	})
	if err != nil || cf != nil {
		t.Fatalf("acquire failed: %v %v", cf, err)
	}
	defer h.Release()
	stop := m.StartAutoRenew(ctx, h, 25*time.Millisecond)
	defer stop()
	// Keep checking that competing acquires conflict for longer than the TTL.
	deadline := time.Now().Add(250 * time.Millisecond)
	for time.Now().Before(deadline) {
		if _, cf2, _ := m.AcquireLease(ctx, LeaseRequest{Scope: scope, Kind: SubCompact, HolderUserID: "u2", HolderName: "B", Action: "compact"}); cf2 == nil {
			t.Fatal("lease expired despite auto-renew")
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	waitFor(t, 5*time.Second, func() bool {
		h2, cf2, err2 := m.AcquireLease(context.Background(), LeaseRequest{Scope: scope, Kind: SubCompact, HolderUserID: "u2", HolderName: "B", Action: "compact"})
		if err2 != nil {
			t.Errorf("unexpected err: %v", err2)
			return false
		}
		if h2 != nil && cf2 == nil {
			h2.Release()
			return true
		}
		return false
	}, "lease should expire after auto-renew cancelled")
}

func TestLeaseInvalidRequestAndClosed(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	if _, _, err := m.AcquireLease(ctx, LeaseRequest{Scope: "", Kind: SubCompact}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("expected invalid scope error, got %v", err)
	}
	if _, _, err := m.AcquireLease(ctx, LeaseRequest{Scope: "s", Kind: "bogus"}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("expected invalid kind error, got %v", err)
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, err := m.AcquireLease(cctx, LeaseRequest{Scope: "s", Kind: SubCompact}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context canceled, got %v", err)
	}
	m.Close()
	if _, _, err := m.AcquireLease(ctx, LeaseRequest{Scope: "s", Kind: SubCompact}); !errors.Is(err, ErrManagerClosed) {
		t.Fatalf("expected ErrManagerClosed, got %v", err)
	}
}

func TestLeaseEventsAndSubscribeUnsubscribe(t *testing.T) {
	m := NewManager()
	defer m.Close()
	events, unsub := m.Subscribe(64)
	ctx := context.Background()
	h, cf, err := m.AcquireLease(ctx, LeaseRequest{Scope: "session:evt", Kind: SubCompact, HolderUserID: "u1", HolderName: "A", Action: "compact"})
	if err != nil || cf != nil {
		t.Fatalf("acquire failed: %v %v", cf, err)
	}
	if err := h.Renew(); err != nil {
		t.Fatalf("renew failed: %v", err)
	}
	h.Release()
	got := drainEvents(events)
	var sawAcquired, sawRenewed, sawReleased bool
	for _, e := range got {
		switch e.Type {
		case EventLeaseAcquired:
			sawAcquired = true
		case EventLeaseRenewed:
			sawRenewed = true
		case EventLeaseReleased:
			sawReleased = true
		}
	}
	if !sawAcquired || !sawRenewed || !sawReleased {
		t.Fatalf("missing lease events: %+v", got)
	}
	unsub()
	unsub()
	if _, ok := <-events; ok {
		t.Fatal("expected subscription channel to be closed after unsubscribe")
	}
	// Operations after unsubscribe must not panic.
	h2, _, _ := m.AcquireLease(ctx, LeaseRequest{Scope: "session:evt2", Kind: SubCompact, HolderUserID: "u2", HolderName: "B", Action: "compact"})
	h2.Release()
}

func TestSubscribeSlowConsumerDoesNotBlockLockOperations(t *testing.T) {
	m := NewManager()
	defer m.Close()
	_, unsub := m.Subscribe(1) // never read
	defer unsub()
	ctx := context.Background()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 100; i++ {
			h, cf, err := m.AcquireLease(ctx, LeaseRequest{Scope: "session:slow", Kind: SubCompact, HolderUserID: "u1", HolderName: "A", Action: "compact"})
			if err != nil || cf != nil {
				t.Errorf("acquire failed: %v %v", cf, err)
				return
			}
			h.Release()
		}
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("lock operations blocked by slow event consumer")
	}
}
