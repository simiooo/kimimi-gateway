package locks

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestDragLockIsolatedByPromptID(t *testing.T) {
	m := NewManager()
	defer m.Close()
	ctx := context.Background()
	h1, cf, err := m.AcquireDragLock(ctx, "s1", "p1", "u_li", "李四", 0)
	if err != nil || cf != nil || h1 == nil {
		t.Fatalf("acquire failed: %v %v", cf, err)
	}
	if h1.Key != "queue_drag:s1:p1" {
		t.Fatalf("unexpected key: %q", h1.Key)
	}
	// Different user on the same prompt conflicts.
	c2, cf2, err := m.AcquireDragLock(ctx, "s1", "p1", "u_wang", "王五", 0)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if c2 != nil || cf2 == nil {
		t.Fatalf("expected conflict, got handle=%v conflict=%v", c2, cf2)
	}
	if cf2.HolderName != "李四" || cf2.HolderUserID != "u_li" || cf2.Action != "adjust_queue_order" {
		t.Fatalf("conflict lacks holder info: %+v", cf2)
	}
	if cf2.GatewayCode() != 42001 || cf2.HTTPStatus() != 409 {
		t.Fatalf("unexpected conflict mapping: %d %d", cf2.GatewayCode(), cf2.HTTPStatus())
	}
	// Different prompt item is independent.
	h2, cf3, err := m.AcquireDragLock(ctx, "s1", "p2", "u_wang", "王五", 0)
	if err != nil || cf3 != nil || h2 == nil {
		t.Fatalf("different prompt should not conflict: h=%v cf=%v err=%v", h2, cf3, err)
	}
	locks := m.Queue.ListDragLocks("s1")
	if len(locks) != 2 {
		t.Fatalf("expected 2 drag locks, got %d", len(locks))
	}
	h1.Release()
	h2.Release()
	if locks := m.Queue.ListDragLocks("s1"); len(locks) != 0 {
		t.Fatalf("expected 0 drag locks after release, got %d", len(locks))
	}
}

func TestDragLockReentrantSameUserRotatesToken(t *testing.T) {
	m := NewManager()
	defer m.Close()
	ctx := context.Background()
	hOld, cf, err := m.AcquireDragLock(ctx, "s1", "p1", "u_li", "李四", 2*time.Second)
	if err != nil || cf != nil {
		t.Fatalf("acquire failed: %v %v", cf, err)
	}
	hNew, cf2, err := m.AcquireDragLock(ctx, "s1", "p1", "u_li", "李四", 3*time.Second)
	if err != nil || cf2 != nil || hNew == nil {
		t.Fatalf("reentrant acquire failed: %v %v", cf2, err)
	}
	if hOld.Token == hNew.Token {
		t.Fatal("reentrant acquire should rotate token")
	}
	if err := hOld.Renew(); !errors.Is(err, ErrLeaseExpired) {
		t.Fatalf("old handle renew should fail with ErrLeaseExpired, got %v", err)
	}
	// Late release of old handle must not remove refreshed lock.
	hOld.Release()
	if _, cf3, _ := m.AcquireDragLock(ctx, "s1", "p1", "u_wang", "王五", 0); cf3 == nil {
		t.Fatal("old handle release wrongly released new drag lock")
	}
	if err := hNew.Renew(); err != nil {
		t.Fatalf("new handle renew failed: %v", err)
	}
	hNew.Release()
	if h, cf4, err := m.AcquireDragLock(ctx, "s1", "p1", "u_wang", "王五", 0); err != nil || cf4 != nil || h == nil {
		t.Fatalf("acquire after new handle release failed: %v %v", cf4, err)
	}
}

func TestDragLockTTLExpiryAndConflictStats(t *testing.T) {
	m := NewManager()
	defer m.Close()
	ctx := context.Background()
	h, cf, err := m.AcquireDragLock(ctx, "s1", "p1", "u_li", "李四", 60*time.Millisecond)
	if err != nil || cf != nil {
		t.Fatalf("acquire failed: %v %v", cf, err)
	}
	waitFor(t, 5*time.Second, func() bool {
		h2, cf2, err2 := m.AcquireDragLock(ctx, "s1", "p1", "u_wang", "王五", 0)
		if err2 != nil {
			t.Errorf("unexpected err: %v", err2)
			return false
		}
		if h2 != nil && cf2 == nil {
			h2.Release()
			return true
		}
		return false
	}, "drag lock should expire via timing wheel")
	if err := h.Renew(); !errors.Is(err, ErrLeaseExpired) {
		t.Fatalf("expired handle renew should fail, got %v", err)
	}
	if st := m.Queue.Stats(); st.DragExpired < 1 {
		t.Fatalf("expected drag expired counter, got %+v", st)
	}
}

func TestDragLockRenewAndReleaseIdempotent(t *testing.T) {
	m := NewManager()
	defer m.Close()
	ctx := context.Background()
	h, cf, err := m.AcquireDragLock(ctx, "s1", "p1", "u_li", "李四", 80*time.Millisecond)
	if err != nil || cf != nil {
		t.Fatalf("acquire failed: %v %v", cf, err)
	}
	deadline := time.Now().Add(250 * time.Millisecond)
	for time.Now().Before(deadline) {
		if err := m.RenewDragLock(h); err != nil {
			t.Fatalf("renew failed: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if _, cf2, _ := m.AcquireDragLock(ctx, "s1", "p1", "u_wang", "王五", 0); cf2 == nil {
		t.Fatal("drag lock expired despite renewals")
	}
	for i := 0; i < 5; i++ {
		h.Release()
	}
	st := m.Queue.Stats()
	if st.DragReleased != 1 || st.ActiveDragLocks != 0 {
		t.Fatalf("release not idempotent: %+v", st)
	}
}

func TestQueueRevBumpCurrentCompare(t *testing.T) {
	m := NewManager()
	defer m.Close()
	if rev := m.CurrentQueueRev("s1", "main"); rev != 0 {
		t.Fatalf("initial rev should be 0, got %d", rev)
	}
	if rev := m.BumpQueueRev("s1", "main", "gen-1"); rev != 1 {
		t.Fatalf("expected rev 1, got %d", rev)
	}
	if rev := m.BumpQueueRev("s1", "main", "gen-2"); rev != 2 {
		t.Fatalf("expected rev 2, got %d", rev)
	}
	cur, ok := m.CompareQueueRev("s1", "main", 2)
	if cur != 2 || !ok {
		t.Fatalf("expected match at rev 2: cur=%d ok=%v", cur, ok)
	}
	cur, ok = m.CompareQueueRev("s1", "main", 1)
	if cur != 2 || ok {
		t.Fatalf("expected stale mismatch: cur=%d ok=%v", cur, ok)
	}
	// Per-agent isolation.
	if rev := m.CurrentQueueRev("s1", "side"); rev != 0 {
		t.Fatalf("different agent should have independent rev, got %d", rev)
	}
	if rev := m.BumpQueueRev("s1", ""); rev != 3 {
		t.Fatalf("empty agent defaults to main, got %d", rev)
	}
}

func TestTryAcquireSingleFlight50Concurrent(t *testing.T) {
	m := NewManager()
	defer m.Close()
	key := "abort:session:s1:prompt:p1"
	const n = 50
	start := make(chan struct{})
	var wg sync.WaitGroup
	var wins atomic.Int32
	var releasesMu sync.Mutex
	var releases []func()
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			rel, ok := m.TryAcquireSingleFlight(key, 0)
			if ok {
				wins.Add(1)
				releasesMu.Lock()
				releases = append(releases, rel)
				releasesMu.Unlock()
			}
		}()
	}
	close(start)
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatalf("expected exactly 1 singleflight winner, got %d", wins.Load())
	}
	if len(releases) != 1 {
		t.Fatalf("expected 1 release func, got %d", len(releases))
	}
	// While held, another attempt fails.
	if _, ok := m.TryAcquireSingleFlight(key, 0); ok {
		t.Fatal("singleflight should still be held")
	}
	releases[0]()
	releases[0]() // idempotent
	rel2, ok := m.TryAcquireSingleFlight(key, 0)
	if !ok {
		t.Fatal("singleflight should be acquirable after release")
	}
	rel2()
	st := m.Queue.Stats()
	if st.SingleFlightAcquired != 2 || st.SingleFlightRejected != 50 {
		t.Fatalf("unexpected singleflight stats: %+v", st)
	}
}

func TestSingleFlightTTLExpiresAndLateReleaseIsSafe(t *testing.T) {
	m := NewManager()
	defer m.Close()
	key := "steer:session:s1:prompt:p1"
	relA, ok := m.TryAcquireSingleFlight(key, 60*time.Millisecond)
	if !ok {
		t.Fatal("initial singleflight acquire failed")
	}
	var relB func()
	waitFor(t, 5*time.Second, func() bool {
		rel, ok2 := m.TryAcquireSingleFlight(key, 5*time.Second)
		if ok2 {
			relB = rel
			return true
		}
		return false
	}, "singleflight TTL should expire")
	relA() // late release of expired A must not release B
	if _, ok3 := m.TryAcquireSingleFlight(key, 0); ok3 {
		t.Fatal("late release wrongly released new singleflight holder")
	}
	relB()
	if relC, ok4 := m.TryAcquireSingleFlight(key, 0); !ok4 {
		t.Fatal("acquire after B release failed")
	} else {
		relC()
	}
}

func TestQueueManagerInvalidAndClosed(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	if _, _, err := m.AcquireDragLock(ctx, "s1", "p1", "", "nobody", 0); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("expected invalid request, got %v", err)
	}
	if rel, ok := m.TryAcquireSingleFlight("", 0); ok || rel != nil {
		t.Fatal("empty key should fail")
	}
	m.Close()
	if _, _, err := m.AcquireDragLock(ctx, "s1", "p1", "u1", "A", 0); !errors.Is(err, ErrManagerClosed) {
		t.Fatalf("expected closed error, got %v", err)
	}
	if h, cf, _ := m.Queue.AcquireDragLock(ctx, "s1", "p1", "u1", "A", 0); h != nil || cf != nil {
		t.Fatal("expected nil nil")
	}
	if _, ok := m.TryAcquireSingleFlight("k", 0); ok {
		t.Fatal("closed manager should reject singleflight")
	}
}

func TestQueueEventsEmitted(t *testing.T) {
	m := NewManager()
	defer m.Close()
	events, unsub := m.Subscribe(64)
	defer unsub()
	ctx := context.Background()
	h, _, err := m.AcquireDragLock(ctx, "s1", "p1", "u1", "李四", 0)
	if err != nil {
		t.Fatalf("acquire failed: %v", err)
	}
	_ = h.Renew()
	h.Release()
	m.BumpQueueRev("s1", "main")
	rel, ok := m.TryAcquireSingleFlight("k1", 0)
	if !ok {
		t.Fatal("singleflight acquire failed")
	}
	rel()
	counts := map[EventType]int{}
	for _, e := range drainEvents(events) {
		counts[e.Type]++
	}
	for _, typ := range []EventType{EventDragLockAcquired, EventDragLockRenewed, EventDragLockReleased, EventQueueRevBumped, EventSingleFlightAcquired, EventSingleFlightReleased} {
		if counts[typ] != 1 {
			t.Errorf("expected 1 event of type %s, got %d", typ, counts[typ])
		}
	}
}
