package collab

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/reearth/ygo/crdt"
	"github.com/stretchr/testify/require"
)

func TestSlowSubscriberDoesNotBlockAndIsRemoved(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	slowEvents := make(chan [2]string, 8)
	mgr := newTestManager(t, st, Config{
		Now: clock.Now,
		OnSlowConsumer: func(roomKey, clientID string) {
			slowEvents <- [2]string{roomKey, clientID}
		},
	})

	seedRoom(t, mgr, testRoomKey, seedSpec{text: "seed"})
	slowCh, cancelSlow := mgr.Subscribe(testRoomKey, "slow", 1)
	defer cancelSlow()
	fastCh, cancelFast := mgr.Subscribe(testRoomKey, "fast", 16)
	defer cancelFast()

	// Broadcast #1 fills the slow subscriber's 1-slot buffer.
	upd1 := clientUpdateAppendText(t, mgr, testRoomKey, 9001, "a")
	require.NoError(t, mgr.ApplySyncUpdate(ctx, testRoomKey, upd1, ""))
	require.NotEmpty(t, readOneUpdate(t, fastCh))

	// Broadcast #2 must not block on the full slow channel.
	upd2 := clientUpdateAppendText(t, mgr, testRoomKey, 9002, "b")
	done := make(chan error, 1)
	go func() {
		done <- mgr.ApplySyncUpdate(ctx, testRoomKey, upd2, "")
	}()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("blocked by slow consumer")
	}

	// Slow subscriber was evicted and its channel closed after the buffered update.
	first, ok := <-slowCh
	require.True(t, ok)
	require.NotEmpty(t, first)
	select {
	case _, ok := <-slowCh:
		require.False(t, ok, "slow subscriber channel must be closed after eviction")
	case <-time.After(2 * time.Second):
		t.Fatal("slow subscriber channel not closed")
	}
	select {
	case ev := <-slowEvents:
		require.Equal(t, [2]string{testRoomKey, "slow"}, ev)
	case <-time.After(2 * time.Second):
		t.Fatal("OnSlowConsumer hook not invoked")
	}

	// Fast subscriber still receives broadcast #2.
	require.NotEmpty(t, readOneUpdate(t, fastCh))
	require.NoError(t, mgr.WithRoom(ctx, testRoomKey, func(r *Room) error {
		_, slowPresent := r.subscribers["slow"]
		require.False(t, slowPresent)
		_, fastPresent := r.subscribers["fast"]
		require.True(t, fastPresent)
		return nil
	}))
	cancelSlow()
}

func TestConcurrentSamePromptIDSingleOutbox(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr := newTestManager(t, st, newConfig(clock))

	seedRoom(t, mgr, testRoomKey, seedSpec{text: "一次"})

	const workers = 8
	var wg sync.WaitGroup
	results := make(chan *CommitResult, workers)
	errs := make(chan error, workers)
	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			res, err := mgr.CommitSend(ctx, baseCommitInput("same-prompt"))
			if err != nil {
				errs <- err
				return
			}
			results <- res
		}()
	}
	close(start)
	wg.Wait()
	close(results)
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	freshCount := 0
	for res := range results {
		if !res.Idempotent {
			freshCount++
			require.Equal(t, "一次", res.ConsumedText)
		}
	}
	require.Equal(t, 1, freshCount, "exactly one caller creates the outbox row")
	require.Equal(t, 1, outboxCount(t, st))
	require.Equal(t, "", mgr.mustRoomText(t, testRoomKey))
	require.Equal(t, 2, draftUpdateCount(t, st, testRoomKey), "seed + single consume delta")
}

func TestConcurrentApplySyncUpdatesContiguousSeq(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr := newTestManager(t, st, newConfig(clock))

	// Ensure the room is loaded before the concurrent updates.
	require.NoError(t, mgr.WithRoom(ctx, testRoomKey, func(r *Room) error { return nil }))
	ch, cancel := mgr.Subscribe(testRoomKey, "collector", 64)
	defer cancel()

	const n = 20
	updates := make([][]byte, n)
	for i := 0; i < n; i++ {
		p := newPeerDoc(uint64(9100 + i))
		p.doc.Transact(func(txn *crdt.Transaction) {
			p.text.Insert(txn, 0, fmt.Sprintf("%02d-", i), nil)
		}, "peer")
		updates[i] = p.FullState()
		p.Destroy()
	}

	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if err := mgr.ApplySyncUpdate(ctx, testRoomKey, updates[i], ""); err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}

	rows, err := st.SQLDB().QueryContext(ctx, `SELECT seq FROM draft_updates WHERE room_key = ? ORDER BY seq ASC`, testRoomKey)
	require.NoError(t, err)
	var seqs []int64
	for rows.Next() {
		var seq int64
		require.NoError(t, rows.Scan(&seq))
		seqs = append(seqs, seq)
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	require.Len(t, seqs, n)
	for i, seq := range seqs {
		require.Equal(t, int64(i+1), seq, "seq must be contiguous with no gaps")
	}

	finalText := mgr.mustRoomText(t, testRoomKey)
	require.Equal(t, n*3, utf16Length(finalText))
	require.Equal(t, finalText, mgr.mustReloadedRoomText(t, testRoomKey))

	// All n broadcast deltas converge a peer to the same state.
	peer := newPeerDoc(9999)
	defer peer.Destroy()
	for i := 0; i < n; i++ {
		delta := readOneUpdate(t, ch)
		require.NoError(t, crdt.ApplyUpdateV1(peer.doc, delta, "delta"))
	}
	require.Equal(t, finalText, peer.Text())
}

func TestConcurrentMixedOperationsRaceAndDBConsistency(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	st := newTestStore(t)
	mgr, err := NewRoomManager(st, nil, Config{
		IdleTTL:           25 * time.Millisecond,
		CompactMaxUpdates: 5,
		CompactAge:        40 * time.Millisecond,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = mgr.Close() })

	var updateSeq atomic.Uint64
	var wg sync.WaitGroup
	errCh := make(chan error, 512)
	const (
		goroutines = 50
		iters      = 10
	)

	runOp := func(g, it int) error {
		switch (g + it) % 5 {
		case 0:
			return mgr.WithRoom(ctx, testRoomKey, func(r *Room) error {
				_ = r.TextLocked()
				_ = r.TextLenLocked()
				if len(r.FullStateLocked()) == 0 {
					return fmt.Errorf("empty full state")
				}
				return nil
			})
		case 1:
			var base []byte
			if err := mgr.WithRoom(ctx, testRoomKey, func(r *Room) error {
				base = append([]byte(nil), r.FullStateLocked()...)
				return nil
			}); err != nil {
				return err
			}
			cid := updateSeq.Add(1) + 20000
			p := newPeerDoc(cid)
			defer p.Destroy()
			if err := crdt.ApplyUpdateV1(p.doc, base, "base"); err != nil {
				return err
			}
			token := fmt.Sprintf("t%d-%d ", g, it)
			p.doc.Transact(func(txn *crdt.Transaction) {
				p.text.Insert(txn, p.text.Len(), token, nil)
			}, "edit")
			return mgr.ApplySyncUpdate(ctx, testRoomKey, p.FullState(), "")
		case 2:
			in := baseCommitInput(fmt.Sprintf("consume-%d-%d", g, it))
			in.SessionID = fmt.Sprintf("sess-%d", g%3)
			_, err := mgr.CommitSend(ctx, in)
			if err != nil && errors.Is(err, ErrNothingToSend) {
				return nil
			}
			return err
		case 3:
			in := baseCommitInput(fmt.Sprintf("fixed-%d-%d", g, it))
			in.PayloadSource = PayloadSourceFixedPayload
			in.SessionID = fmt.Sprintf("sess-%d", g%3)
			in.FixedContent = []map[string]any{{"type": "text", "text": fmt.Sprintf("fixed-%d-%d", g, it)}}
			_, err := mgr.CommitSend(ctx, in)
			return err
		default:
			if it%2 == 0 {
				return mgr.SweepOnce(ctx)
			}
			return mgr.WithRoom(ctx, testRoomKey, func(r *Room) error {
				_ = r.TextLocked()
				return nil
			})
		}
	}

	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for it := 0; it < iters; it++ {
				if err := runOp(g, it); err != nil {
					errCh <- fmt.Errorf("goroutine %d iter %d: %w", g, it, err)
					return
				}
			}
		}(g)
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(25 * time.Second):
		t.Fatal("concurrent operations timed out (possible deadlock)")
	}
	close(errCh)
	for err := range errCh {
		require.NoError(t, err)
	}

	// Ultimate consistency assertion: in-memory room text equals replay from
	// SQLite draft_docs + draft_updates.
	memText := mgr.mustRoomText(t, testRoomKey)
	dbText := mgr.mustReloadedRoomText(t, testRoomKey)
	require.Equal(t, memText, dbText, "in-memory room must never diverge from DB replay")

	// A second clean manager reading the same store sees the same text too.
	mgr2, err := NewRoomManager(st, nil, Config{IdleTTL: time.Hour})
	require.NoError(t, err)
	t.Cleanup(func() { _ = mgr2.Close() })
	require.Equal(t, memText, mgr2.mustRoomText(t, testRoomKey))
	require.Greater(t, outboxCount(t, st), 0)
}

func TestConcurrentSubscribeAndBroadcast(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr := newTestManager(t, st, newConfig(clock))

	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ch, cancel, err := mgr.SubscribeContext(ctx, testRoomKey, fmt.Sprintf("c-%d", i), 8)
			if err != nil {
				errs <- err
				return
			}
			defer cancel()
			upd := buildSeedUpdate(t, seedSpec{text: fmt.Sprintf("t%d", i)})
			if err := mgr.ApplySyncUpdate(ctx, testRoomKey, upd, ""); err != nil {
				errs <- err
				return
			}
			// Drain whatever is immediately buffered; do not wait forever.
			for {
				select {
				case _, ok := <-ch:
					if !ok {
						return
					}
				default:
					return
				}
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.Equal(t, 16, draftUpdateCount(t, st, testRoomKey))
	require.Equal(t, mgr.mustRoomText(t, testRoomKey), mgr.mustReloadedRoomText(t, testRoomKey))
}
