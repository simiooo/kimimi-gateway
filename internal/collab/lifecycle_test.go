package collab

import (
	"context"
	"testing"
	"time"

	"github.com/reearth/ygo/crdt"
	"github.com/stretchr/testify/require"
)

func writeNUpdates(t *testing.T, mgr *RoomManager, roomKey string, n int, prefix string) string {
	t.Helper()
	ctx := context.Background()
	for i := 0; i < n; i++ {
		upd := clientUpdateAppendText(t, mgr, roomKey, uint64(1000+i), prefix)
		require.NoError(t, mgr.ApplySyncUpdate(ctx, roomKey, upd, ""))
	}
	return mgr.mustRoomText(t, roomKey)
}

func roomInMap(mgr *RoomManager, key string) (*Room, bool) {
	mgr.roomsMu.Lock()
	defer mgr.roomsMu.Unlock()
	r, ok := mgr.rooms[key]
	return r, ok
}

func TestSweepOnceUnloadsIdleRoom(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr := newTestManager(t, st, Config{Now: clock.Now, IdleTTL: 10 * time.Minute})

	// 5 persisted draft_updates rows: 1 seed + 4 appends.
	seedRoom(t, mgr, testRoomKey, seedSpec{text: "start"})
	finalText := writeNUpdates(t, mgr, testRoomKey, 4, "字")
	require.NotEmpty(t, finalText)
	require.Equal(t, 5, draftUpdateCount(t, st, testRoomKey))
	require.False(t, draftDocExists(t, st, testRoomKey))

	oldRoom, ok := roomInMap(mgr, testRoomKey)
	require.True(t, ok)

	clock.Advance(11 * time.Minute)
	require.NoError(t, mgr.SweepOnce(ctx))

	_, ok = roomInMap(mgr, testRoomKey)
	require.False(t, ok, "idle room must be removed from the rooms map")
	require.True(t, draftDocExists(t, st, testRoomKey), "unload must write draft_docs snapshot")
	require.Equal(t, 0, draftUpdateCount(t, st, testRoomKey), "unload must delete draft_updates <= watermark")

	oldRoom.mu.Lock()
	require.True(t, oldRoom.destroyed)
	require.Nil(t, oldRoom.doc)
	oldRoom.mu.Unlock()
	require.Equal(t, "", oldRoom.Text(), "accessing a destroyed room returns empty without panicking")

	// Reloading from DB yields identical text (snapshot only).
	require.Equal(t, finalText, mgr.mustReloadedRoomText(t, testRoomKey))

	// Accessing the room again reloads a fresh instance from the snapshot.
	require.NoError(t, mgr.WithRoom(ctx, testRoomKey, func(r *Room) error {
		require.NotEqual(t, oldRoom, r)
		require.Equal(t, finalText, r.TextLocked())
		return nil
	}))
	require.Equal(t, 0, draftUpdateCount(t, st, testRoomKey), "no new updates written by a plain reload")
}

func TestSweepOnceActiveRoomCompactsWithoutDestroying(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr := newTestManager(t, st, Config{
		Now:               clock.Now,
		IdleTTL:           time.Hour,
		CompactMaxUpdates: 5,
		CompactAge:        time.Hour,
	})

	seedRoom(t, mgr, testRoomKey, seedSpec{text: "start"})
	finalText := writeNUpdates(t, mgr, testRoomKey, 19, "a") // 1 seed + 19 = 20 rows
	require.Equal(t, 20, draftUpdateCount(t, st, testRoomKey))
	roomBefore, ok := roomInMap(mgr, testRoomKey)
	require.True(t, ok)

	clock.Advance(time.Second)
	require.NoError(t, mgr.SweepOnce(ctx))

	roomAfter, ok := roomInMap(mgr, testRoomKey)
	require.True(t, ok, "active compact must keep the room in the map")
	require.Equal(t, roomBefore, roomAfter)
	require.False(t, roomAfter.unloading.Load())
	roomAfter.mu.Lock()
	require.False(t, roomAfter.destroyed)
	require.NotNil(t, roomAfter.doc)
	require.Equal(t, int64(20), roomAfter.compactedThroughSeq)
	require.Equal(t, int64(20), roomAfter.persistedMaxSeq)
	roomAfter.mu.Unlock()

	require.True(t, draftDocExists(t, st, testRoomKey))
	require.Equal(t, 0, draftUpdateCount(t, st, testRoomKey))
	// Snapshot content equals the current room text.
	require.Equal(t, finalText, mgr.mustReloadedRoomText(t, testRoomKey))

	// The in-memory room keeps working and new writes get a fresh seq.
	upd := clientUpdateAppendText(t, mgr, testRoomKey, 5001, "!")
	require.NoError(t, mgr.ApplySyncUpdate(ctx, testRoomKey, upd, ""))
	require.Equal(t, finalText+"!", mgr.mustRoomText(t, testRoomKey))
	require.Equal(t, 1, draftUpdateCount(t, st, testRoomKey))
	require.Equal(t, finalText+"!", mgr.mustReloadedRoomText(t, testRoomKey))
}

func TestSweepOnceCompactsByAge(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr := newTestManager(t, st, Config{
		Now:               clock.Now,
		IdleTTL:           time.Hour,
		CompactMaxUpdates: 500,
		CompactAge:        5 * time.Minute,
	})
	seedRoom(t, mgr, testRoomKey, seedSpec{text: "start"})
	finalText := writeNUpdates(t, mgr, testRoomKey, 2, "age")
	require.Equal(t, 3, draftUpdateCount(t, st, testRoomKey))

	clock.Advance(4 * time.Minute)
	require.NoError(t, mgr.SweepOnce(ctx))
	require.Equal(t, 3, draftUpdateCount(t, st, testRoomKey), "not yet CompactAge")

	clock.Advance(2 * time.Minute)
	require.NoError(t, mgr.SweepOnce(ctx))
	require.Equal(t, 0, draftUpdateCount(t, st, testRoomKey))
	require.True(t, draftDocExists(t, st, testRoomKey))
	_, ok := roomInMap(mgr, testRoomKey)
	require.True(t, ok)
	require.Equal(t, finalText, mgr.mustReloadedRoomText(t, testRoomKey))
}

func TestSweepOnceKeepsSubscribedRoom(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr := newTestManager(t, st, Config{Now: clock.Now, IdleTTL: 10 * time.Minute})

	seedRoom(t, mgr, testRoomKey, seedSpec{text: "live"})
	ch, cancel := mgr.Subscribe(testRoomKey, "c1", 8)

	clock.Advance(2 * time.Hour)
	require.NoError(t, mgr.SweepOnce(ctx))
	r, ok := roomInMap(mgr, testRoomKey)
	require.True(t, ok)
	r.mu.Lock()
	require.False(t, r.destroyed)
	r.mu.Unlock()

	// Still receives broadcasts.
	upd := clientUpdateAppendText(t, mgr, testRoomKey, 5101, "!")
	require.NoError(t, mgr.ApplySyncUpdate(ctx, testRoomKey, upd, ""))
	require.NotEmpty(t, readOneUpdate(t, ch))

	cancel()
	clock.Advance(2 * time.Hour)
	require.NoError(t, mgr.SweepOnce(ctx))
	_, ok = roomInMap(mgr, testRoomKey)
	require.False(t, ok, "unsubscribed idle room unloads")
}

func TestInflightLeasePreventsUnloadAndDanglingPointer(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr := newTestManager(t, st, Config{Now: clock.Now, IdleTTL: 10 * time.Minute})

	seedRoom(t, mgr, testRoomKey, seedSpec{text: "busy"})
	oldRoom, ok := roomInMap(mgr, testRoomKey)
	require.True(t, ok)

	lease, err := mgr.AcquireRoom(ctx, testRoomKey)
	require.NoError(t, err)
	require.Equal(t, oldRoom, lease.Room())

	clock.Advance(time.Hour)
	require.NoError(t, mgr.SweepOnce(ctx))
	got, ok := roomInMap(mgr, testRoomKey)
	require.True(t, ok)
	require.Equal(t, oldRoom, got, "room with inflight > 0 must not be unloaded")
	require.False(t, oldRoom.unloading.Load())

	lease.Release()
	lease.Release() // idempotent
	require.NoError(t, mgr.SweepOnce(ctx))

	_, ok = roomInMap(mgr, testRoomKey)
	require.False(t, ok, "room unloads once inflight drops to zero")
	oldRoom.mu.Lock()
	require.True(t, oldRoom.destroyed)
	oldRoom.mu.Unlock()

	freshLease, err := mgr.AcquireRoom(ctx, testRoomKey)
	require.NoError(t, err)
	defer freshLease.Release()
	require.NotEqual(t, oldRoom, freshLease.Room())
	require.Equal(t, "busy", freshLease.Room().Text())
}

func TestRunMaintenancePeriodicUnload(t *testing.T) {
	ctx, cancelCtx := context.WithCancel(context.Background())
	defer cancelCtx()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr, err := NewRoomManager(st, nil, Config{
		Now:                 clock.Now,
		IdleTTL:             10 * time.Minute,
		MaintenanceInterval: 10 * time.Millisecond,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = mgr.Close() })

	mgr.RunMaintenance(ctx)
	mgr.RunMaintenance(ctx) // second call is a no-op

	seedRoom(t, mgr, testRoomKey, seedSpec{text: "periodic"})
	clock.Advance(20 * time.Minute)

	deadline := time.Now().Add(3 * time.Second)
	for {
		if _, ok := roomInMap(mgr, testRoomKey); !ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for maintenance goroutine to unload idle room")
		}
		time.Sleep(25 * time.Millisecond)
	}
	require.True(t, draftDocExists(t, st, testRoomKey))
	require.Equal(t, "periodic", mgr.mustReloadedRoomText(t, testRoomKey))
}

func TestCloseCompactsDestroysAndIsIdempotent(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr, err := NewRoomManager(st, nil, Config{Now: clock.Now})
	require.NoError(t, err)

	seedRoom(t, mgr, testRoomKey, seedSpec{text: "closing"})
	ch, cancel := mgr.Subscribe(testRoomKey, "c1", 4)
	defer cancel()
	room, ok := roomInMap(mgr, testRoomKey)
	require.True(t, ok)

	require.NoError(t, mgr.Close())
	require.NoError(t, mgr.Close(), "Close is idempotent")

	_, ok = roomInMap(mgr, testRoomKey)
	require.False(t, ok)
	room.mu.Lock()
	require.True(t, room.destroyed)
	room.mu.Unlock()
	require.True(t, draftDocExists(t, st, testRoomKey))
	require.Equal(t, 0, draftUpdateCount(t, st, testRoomKey))
	require.Equal(t, "closing", mgr.mustReloadedRoomText(t, testRoomKey))

	select {
	case _, ok := <-ch:
		if ok {
			// Drain any pending broadcast then expect close.
			_, ok = <-ch
			require.False(t, ok, "channel should be closed by Close")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("subscriber channel not closed by Close")
	}

	_, err = mgr.AcquireRoom(ctx, testRoomKey)
	require.ErrorIs(t, err, ErrManagerClosed)
	require.ErrorIs(t, mgr.WithRoom(ctx, testRoomKey, func(r *Room) error { return nil }), ErrManagerClosed)
	closedCh, noopCancel := mgr.Subscribe(testRoomKey, "c2", 1)
	_, ok = <-closedCh
	require.False(t, ok)
	noopCancel()
	require.NoError(t, mgr.SweepOnce(ctx))
}

type roomObservable struct {
	text        string
	order       []string
	attachments map[string]string
	command     map[string]string
	metaVersion string
}

func observeRoom(t *testing.T, mgr *RoomManager, key string) roomObservable {
	t.Helper()
	var out roomObservable
	out.attachments = make(map[string]string)
	out.command = make(map[string]string)
	require.NoError(t, mgr.WithRoom(context.Background(), key, func(r *Room) error {
		out.text = r.TextLocked()
		out.order = append([]string(nil), r.AttachmentOrderLocked()...)
		for _, id := range []string{"a1", "a2", "b1"} {
			if raw, ok := r.AttachmentMetaLocked(id); ok {
				out.attachments[id] = raw
			}
		}
		for _, k := range []string{CommandStateKeyMode, CommandStateKeySelectedSkills, CommandStateKeyCommandDisplayLabel} {
			if raw, ok := r.CommandStateLocked(k); ok {
				out.command[k] = raw
			}
		}
		out.metaVersion, _ = r.MetaLocked("schema_version")
		return nil
	}))
	return out
}

func TestReopenFromDBAfterClosePreservesState(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st1 := openStoreAt(t, dir)
	mgr1, err := NewRoomManager(st1, nil, newConfig(newFakeClock()))
	require.NoError(t, err)

	seedRoom(t, mgr1, testRoomKey, seedSpec{
		text: "原始 [图](kimi-code-composer://attachments/a1)",
		attachments: map[string]string{
			"a1": attMetaJSON(t, AttachmentMeta{AttID: "a1", Kind: "image", Name: "one.png"}),
			"a2": attMetaJSON(t, AttachmentMeta{AttID: "a2", Kind: "file", Name: "keep.txt"}),
		},
		order: []string{"a1"},
		commandState: map[string]string{
			CommandStateKeyMode:                CommandModeSkill,
			CommandStateKeySelectedSkills:      `[{"name":"review"}]`,
			CommandStateKeyCommandDisplayLabel: "/skill:review",
		},
	})
	in := baseCommitInput("reopen-consume")
	in.AttachmentResolver = alwaysReadyResolver()
	_, err = mgr1.CommitSend(ctx, in)
	require.NoError(t, err)

	// After consume: text empty, a1 gone, a2 kept, command reset.
	// Now add a new draft with a fresh inline attachment b1 and skill state.
	var base []byte
	require.NoError(t, mgr1.WithRoom(ctx, testRoomKey, func(r *Room) error {
		base = r.FullStateLocked()
		return nil
	}))
	p := newPeerDoc(8801)
	require.NoError(t, crdt.ApplyUpdateV1(p.doc, base, "base"))
	p.doc.Transact(func(txn *crdt.Transaction) {
		p.text.Insert(txn, 0, "新草稿 [图](kimi-code-composer://attachments/b1)", nil)
		p.atts.Set(txn, "b1", attMetaJSON(t, AttachmentMeta{AttID: "b1", Kind: "file", Name: "new.txt"}))
		p.order.Push(txn, []any{"b1"})
		p.cmd.Set(txn, CommandStateKeyMode, CommandModeSkill)
		p.cmd.Set(txn, CommandStateKeySelectedSkills, `[{"name":"security"}]`)
		p.cmd.Set(txn, CommandStateKeyCommandDisplayLabel, "/skill:security")
	}, "new-draft")
	require.NoError(t, mgr1.ApplySyncUpdate(ctx, testRoomKey, p.FullState(), ""))
	p.Destroy()

	expected := observeRoom(t, mgr1, testRoomKey)
	require.Equal(t, "新草稿 [图](kimi-code-composer://attachments/b1)", expected.text)
	require.Equal(t, []string{"b1"}, expected.order)
	require.Contains(t, expected.attachments, "a2")
	require.Contains(t, expected.attachments, "b1")
	require.NotContains(t, expected.attachments, "a1")
	require.Equal(t, CommandModeSkill, expected.command[CommandStateKeyMode])

	require.NoError(t, mgr1.Close())
	require.NoError(t, st1.Close())

	// Reopen the same SQLite file with a fresh store and manager.
	st2 := openStoreAt(t, dir)
	t.Cleanup(func() { _ = st2.Close() })
	mgr2, err := NewRoomManager(st2, nil, newConfig(newFakeClock()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = mgr2.Close() })

	actual := observeRoom(t, mgr2, testRoomKey)
	require.Equal(t, expected, actual, "reloaded draft state must match in-memory state exactly")
	require.Equal(t, SchemaVersion, actual.metaVersion)

	// New writes after reload continue with a valid seq.
	upd := clientUpdateAppendText(t, mgr2, testRoomKey, 8802, "!")
	require.NoError(t, mgr2.ApplySyncUpdate(ctx, testRoomKey, upd, ""))
	require.Equal(t, expected.text+"!", mgr2.mustRoomText(t, testRoomKey))
	require.Equal(t, 1, draftUpdateCount(t, st2, testRoomKey))
}

func TestLoadRoomReplaysUpdatesWithoutSnapshot(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr1 := newTestManager(t, st, newConfig(clock))

	seedRoom(t, mgr1, testRoomKey, seedSpec{text: "start"})
	finalText := writeNUpdates(t, mgr1, testRoomKey, 2, "replay")
	require.Equal(t, 3, draftUpdateCount(t, st, testRoomKey))
	require.False(t, draftDocExists(t, st, testRoomKey))

	mgr2, err := NewRoomManager(st, nil, Config{Now: clock.Now})
	require.NoError(t, err)
	t.Cleanup(func() { _ = mgr2.Close() })

	require.NoError(t, mgr2.WithRoom(ctx, testRoomKey, func(r *Room) error {
		require.Equal(t, finalText, r.TextLocked())
		require.Equal(t, int64(4), r.nextSeq)
		require.Equal(t, int64(3), r.persistedMaxSeq)
		require.Equal(t, int64(0), r.compactedThroughSeq)
		return nil
	}))
	require.False(t, draftDocExists(t, st, testRoomKey))
}

func TestStoreCloseIdempotent(t *testing.T) {
	ctx := context.Background()
	st := openStoreAt(t, t.TempDir())
	require.NotNil(t, st.SQLDB())
	var n int
	require.NoError(t, st.SQLDB().QueryRowContext(ctx, `SELECT 1`).Scan(&n))
	require.Equal(t, 1, n)
	require.NoError(t, st.Close())
	require.NoError(t, st.Close())
}
