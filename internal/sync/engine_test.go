package sync

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

func TestSubSyncSnapshotThenRealtimeEv(t *testing.T) {
	env := newTestEnv(t, nil)
	env.snap.SetData(SnapshotData{
		Turns:      []map[string]any{{"turn_id": "t1", "kind": "agent"}},
		States:     map[string]any{"agent": map[string]any{"status": "idle"}},
		LastTurnID: "t1",
		HasMore:    true,
	})

	frames, err := env.engine.HandleSubSync(context.Background(), adminPrincipal(), "c1", map[string]any{
		"session_id": "s1",
	})
	require.NoError(t, err)
	require.Len(t, frames, 2)

	ready := frames[0]
	require.Equal(t, "sync.ready", ready.Type)
	require.Equal(t, "sync", ready.Channel)
	require.Equal(t, "snapshot", ready.Payload["mode"])
	require.Equal(t, "s1", ready.Payload["session_id"])
	require.Equal(t, "main", ready.Payload["agent_id"])
	require.NotEmpty(t, ready.Payload["cursor"])
	require.NotEmpty(t, ready.Payload["epoch"])
	seq, ok := intVal(ready.Payload["current_seq"])
	require.True(t, ok)
	require.Equal(t, int64(0), seq)
	head, ok := ready.Payload["head_marker"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, ready.Payload["cursor"], head["cursor"])
	require.NotEmpty(t, head["updated_at_ms"])
	require.Equal(t, "t1", head["last_turn_id"])

	snap := frames[1]
	require.Equal(t, "sync.snapshot", snap.Type)
	sp := snap.Payload
	for _, key := range []string{"session_id", "agent_id", "epoch", "base_seq", "cursor", "head_marker", "turns", "has_more", "states"} {
		_, exists := sp[key]
		require.Truef(t, exists, "sync.snapshot missing required key %s", key)
	}
	baseSeq, _ := intVal(sp["base_seq"])
	require.Equal(t, int64(0), baseSeq)
	require.Equal(t, true, sp["has_more"])
	turns, ok := sp["turns"].([]map[string]any)
	require.True(t, ok)
	require.Len(t, turns, 1)
	states, ok := sp["states"].(map[string]any)
	require.True(t, ok)
	require.Contains(t, states, "agent")

	// Realtime flat upstream frames (payload is the original flat map, never re-wrapped).
	require.NoError(t, env.engine.IngestUpstreamFrame("", "", flatFrame(t, map[string]any{
		"type": "item.delta", "session_id": "s1", "agent_id": "main",
		"turn_id": "t1", "item_id": "i1", "field": "text", "delta": "a",
	})))
	require.NoError(t, env.engine.IngestUpstreamFrame("", "", flatFrame(t, map[string]any{
		"type": "item.delta", "session_id": "s1", "agent_id": "main",
		"turn_id": "t1", "item_id": "i1", "field": "text", "delta": "b",
	})))
	waitFor(t, "two ev frames delivered", func() bool {
		return len(env.deliver.FramesOfType("c1", "ev")) == 2
	})
	evs := env.deliver.FramesOfType("c1", "ev")
	for i, ev := range evs {
		require.Equal(t, "sync", ev.Channel)
		require.Equal(t, "s1", ev.Payload["session_id"])
		require.Equal(t, "main", ev.Payload["agent_id"])
		seqVal, _ := intVal(ev.Payload["channel_seq"])
		require.Equal(t, int64(i+1), seqVal)
		lastCursor, _ := ev.Payload["last_cursor"].(string)
		cEpoch, cSeq, ok := decodeCursor(lastCursor)
		require.True(t, ok)
		require.NotEmpty(t, cEpoch)
		require.Equal(t, seqVal, cSeq)
		body, ok := ev.Payload["payload"].(map[string]any)
		require.True(t, ok)
		require.Equal(t, "item.delta", body["type"])
		require.Equal(t, []string{"a", "b"}[i], body["delta"])
		require.NotContains(t, body, "data")
	}
}

func TestSnapshotHandshakeBuffersConcurrentEvents(t *testing.T) {
	env := newTestEnv(t, nil)
	started := make(chan struct{})
	release := make(chan struct{})
	env.snap.SetHook(func(ctx context.Context, sessionID, agentID string) error {
		close(started)
		<-release
		return nil
	})

	var frames []Frame
	var subErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		frames, subErr = env.engine.HandleSubSync(context.Background(), adminPrincipal(), "c1", map[string]any{
			"session_id": "s1",
		})
	}()

	select {
	case <-started:
	case <-time.After(testTimeout):
		t.Fatal("snapshot loader was not called")
	}

	for i := 1; i <= 5; i++ {
		require.NoError(t, env.engine.IngestUpstreamFrame("", "", flatFrame(t, map[string]any{
			"type": "item.delta", "session_id": "s1", "agent_id": "main",
			"turn_id": "t1", "item_id": "i1", "delta": fmt.Sprintf("d%d", i),
		})))
	}
	waitFor(t, "5 events in channel journal", func() bool {
		ch := env.engine.getChannel("s1", "main")
		if ch == nil {
			return false
		}
		ch.mu.Lock()
		defer ch.mu.Unlock()
		return ch.currentSeq == 5
	})
	close(release)

	select {
	case <-done:
	case <-time.After(testTimeout):
		t.Fatal("HandleSubSync did not return")
	}
	require.NoError(t, subErr)

	// No realtime frames may be delivered while the subscription is syncing.
	require.Equal(t, 0, env.deliver.CallCount("c1"))

	require.GreaterOrEqual(t, len(frames), 3)
	require.Equal(t, "sync.ready", frames[0].Type)
	require.Equal(t, "snapshot", frames[0].Payload["mode"])
	require.Equal(t, "sync.snapshot", frames[1].Type)
	baseSeq, _ := intVal(frames[1].Payload["base_seq"])
	require.Equal(t, int64(0), baseSeq)

	var evSeqs []int64
	for _, f := range frames[2:] {
		require.Equal(t, "ev", f.Type, "all post-snapshot frames must be ev")
		evSeqs = append(evSeqs, int64Val(t, f.Payload["channel_seq"]))
	}
	require.Equal(t, []int64{1, 2, 3, 4, 5}, evSeqs)

	// Subsequent realtime event continues contiguously from base_seq+6.
	require.NoError(t, env.engine.IngestUpstreamFrame("", "", flatFrame(t, map[string]any{
		"type": "item.delta", "session_id": "s1", "agent_id": "main", "delta": "d6",
	})))
	waitFor(t, "6th ev delivered", func() bool {
		return len(env.deliver.FramesOfType("c1", "ev")) == 1
	})
	ev := env.deliver.FramesOfType("c1", "ev")[0]
	require.Equal(t, int64(6), int64Val(t, ev.Payload["channel_seq"]))
}

func int64Val(t *testing.T, v any) int64 {
	t.Helper()
	n, ok := intVal(v)
	require.True(t, ok, "expected integer value, got %T", v)
	return n
}

func TestSubSyncDeltaCursorAndCatchup(t *testing.T) {
	env := newTestEnv(t, nil)
	frames, err := env.engine.HandleSubSync(context.Background(), adminPrincipal(), "c1", map[string]any{
		"session_id": "s1",
	})
	require.NoError(t, err)
	require.Equal(t, "sync.ready", frames[0].Type)

	for i := 1; i <= 3; i++ {
		require.NoError(t, env.engine.IngestUpstreamFrame("", "", flatFrame(t, map[string]any{
			"type": "item.delta", "session_id": "s1", "agent_id": "main",
			"turn_id": "t1", "item_id": "i1", "delta": fmt.Sprintf("d%d", i),
		})))
	}
	waitFor(t, "3 ev frames delivered to c1", func() bool {
		return len(env.deliver.FramesOfType("c1", "ev")) == 3
	})
	c1Evs := env.deliver.FramesOfType("c1", "ev")
	cursorAfter1, _ := c1Evs[0].Payload["last_cursor"].(string)
	cursorAfter3, _ := c1Evs[2].Payload["last_cursor"].(string)

	// Delta subscribe from seq 1 -> catchup covers (1, 3].
	deltaFrames, err := env.engine.HandleSubSync(context.Background(), adminPrincipal(), "c2", map[string]any{
		"session_id": "s1", "agent_id": "main", "cursor": cursorAfter1,
	})
	require.NoError(t, err)
	require.Len(t, deltaFrames, 2)
	ready := deltaFrames[0]
	require.Equal(t, "sync.ready", ready.Type)
	require.Equal(t, "delta", ready.Payload["mode"])
	require.Equal(t, int64(3), int64Val(t, ready.Payload["current_seq"]))
	_, readySeq, ok := decodeCursor(ready.Payload["cursor"].(string))
	require.True(t, ok)
	require.Equal(t, int64(3), readySeq)
	head := ready.Payload["head_marker"].(map[string]any)
	require.Equal(t, ready.Payload["cursor"], head["cursor"])
	require.NotEmpty(t, head["updated_at_ms"])

	catchup := deltaFrames[1]
	require.Equal(t, "sync.catchup", catchup.Type)
	events, ok := catchup.Payload["events"].([]map[string]any)
	require.True(t, ok)
	require.Len(t, events, 2)
	for i, ev := range events {
		require.Equal(t, int64(i+2), int64Val(t, ev["seq"]))
		require.Equal(t, "item.delta", ev["type"])
		_, seq, ok := decodeCursor(ev["cursor"].(string))
		require.True(t, ok)
		require.Equal(t, int64(i+2), seq)
		body, ok := ev["payload"].(map[string]any)
		require.True(t, ok)
		require.Equal(t, "item.delta", body["type"])
	}
	require.Equal(t, cursorAfter3, catchup.Payload["cursor"])

	// Realtime continues at watermark+1.
	require.NoError(t, env.engine.IngestUpstreamFrame("", "", flatFrame(t, map[string]any{
		"type": "item.delta", "session_id": "s1", "agent_id": "main", "delta": "d4",
	})))
	waitFor(t, "delta client receives seq 4", func() bool {
		return len(env.deliver.FramesOfType("c2", "ev")) == 1
	})
	ev4 := env.deliver.FramesOfType("c2", "ev")[0]
	require.Equal(t, int64(4), int64Val(t, ev4.Payload["channel_seq"]))

	// Cursor already at head -> empty catchup, then realtime seq 5 is contiguous.
	cursorAfter4, _ := ev4.Payload["last_cursor"].(string)
	emptyFrames, err := env.engine.HandleSubSync(context.Background(), adminPrincipal(), "c3", map[string]any{
		"session_id": "s1", "agent_id": "main", "cursor": cursorAfter4,
	})
	require.NoError(t, err)
	require.Len(t, emptyFrames, 2)
	require.Equal(t, "delta", emptyFrames[0].Payload["mode"])
	require.Equal(t, int64(4), int64Val(t, emptyFrames[0].Payload["current_seq"]))
	emptyCatchup := emptyFrames[1]
	require.Equal(t, "sync.catchup", emptyCatchup.Type)
	emptyEvents, ok := emptyCatchup.Payload["events"].([]map[string]any)
	require.True(t, ok)
	require.Len(t, emptyEvents, 0)

	require.NoError(t, env.engine.IngestUpstreamFrame("", "", flatFrame(t, map[string]any{
		"type": "item.delta", "session_id": "s1", "agent_id": "main", "delta": "d5",
	})))
	waitFor(t, "delta client c3 receives seq 5", func() bool {
		return len(env.deliver.FramesOfType("c3", "ev")) == 1
	})
	ev5 := env.deliver.FramesOfType("c3", "ev")[0]
	require.Equal(t, int64(5), int64Val(t, ev5.Payload["channel_seq"]))
}

func TestExpiredAndCrossEpochCursorFallbackToSnapshot(t *testing.T) {
	env := newTestEnv(t, func(cfg *Config) {
		cfg.MaxChannelEvents = 3
	})
	_, err := env.engine.HandleSubSync(context.Background(), adminPrincipal(), "c1", map[string]any{
		"session_id": "s1",
	})
	require.NoError(t, err)

	for i := 1; i <= 10; i++ {
		require.NoError(t, env.engine.IngestUpstreamFrame("", "", flatFrame(t, map[string]any{
			"type": "item.delta", "session_id": "s1", "agent_id": "main",
			"delta": fmt.Sprintf("d%d", i),
		})))
	}
	waitFor(t, "10 ev frames delivered", func() bool {
		return len(env.deliver.FramesOfType("c1", "ev")) == 10
	})
	evs := env.deliver.FramesOfType("c1", "ev")
	expiredCursor, _ := evs[1].Payload["last_cursor"].(string) // seq 2, trimmed (window 3 -> 8..10)

	// Expired cursor downgrades directly to snapshot (no reset_required loop).
	frames, err := env.engine.HandleSubSync(context.Background(), adminPrincipal(), "c2", map[string]any{
		"session_id": "s1", "agent_id": "main", "cursor": expiredCursor,
	})
	require.NoError(t, err)
	require.Len(t, frames, 2)
	require.Equal(t, "sync.ready", frames[0].Type)
	require.Equal(t, "snapshot", frames[0].Payload["mode"])
	require.Equal(t, "sync.snapshot", frames[1].Type)
	baseSeq, _ := intVal(frames[1].Payload["base_seq"])
	require.Equal(t, int64(10), baseSeq)

	// Next realtime event starts at base_seq+1.
	require.NoError(t, env.engine.IngestUpstreamFrame("", "", flatFrame(t, map[string]any{
		"type": "item.delta", "session_id": "s1", "agent_id": "main", "delta": "d11",
	})))
	waitFor(t, "c2 receives seq 11", func() bool {
		return len(env.deliver.FramesOfType("c2", "ev")) == 1
	})
	ev11 := env.deliver.FramesOfType("c2", "ev")[0]
	require.Equal(t, int64(11), int64Val(t, ev11.Payload["channel_seq"]))
	headCursor, _ := ev11.Payload["last_cursor"].(string)

	// Epoch change notifies subscribers and invalidates old cursors.
	env.engine.NotifySessionEpoch("s1", "shard_reconnect")
	waitFor(t, "reset_required delivered to c1", func() bool {
		return len(env.deliver.FramesOfType("c1", "sync.reset_required")) == 1
	})
	reset := env.deliver.FramesOfType("c1", "sync.reset_required")[0]
	require.Equal(t, "sync.reset_required", reset.Type)
	require.Equal(t, "s1", reset.Payload["session_id"])
	require.Equal(t, "main", reset.Payload["agent_id"])
	require.Equal(t, "shard_reconnect", reset.Payload["reason"])

	crossFrames, err := env.engine.HandleSubSync(context.Background(), adminPrincipal(), "c3", map[string]any{
		"session_id": "s1", "agent_id": "main", "cursor": headCursor,
	})
	require.NoError(t, err)
	require.Len(t, crossFrames, 2)
	require.Equal(t, "sync.ready", crossFrames[0].Type)
	require.Equal(t, "snapshot", crossFrames[0].Payload["mode"])
	require.Equal(t, "sync.snapshot", crossFrames[1].Type)
	newBase, _ := intVal(crossFrames[1].Payload["base_seq"])
	require.Equal(t, int64(11), newBase)
	oldEpoch, _, _ := decodeCursor(headCursor)
	newEpoch, ok := crossFrames[0].Payload["epoch"].(string)
	require.True(t, ok)
	require.NotEqual(t, oldEpoch, newEpoch)
}

func TestConcurrentIngestSequencesStrictlyMonotonic(t *testing.T) {
	env := newTestEnv(t, nil)
	_, err := env.engine.HandleSubSync(context.Background(), adminPrincipal(), "c1", map[string]any{
		"session_id": "s1",
	})
	require.NoError(t, err)

	const goroutines = 20
	const perGoroutine = 10
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < perGoroutine; i++ {
				raw := flatFrame(t, map[string]any{
					"type": "item.delta", "session_id": "s1", "agent_id": "main",
					"delta": fmt.Sprintf("g%d-i%d", g, i),
				})
				if err := env.engine.IngestUpstreamFrame("", "", raw); err != nil {
					t.Errorf("ingest failed: %v", err)
				}
			}
		}(g)
	}
	wg.Wait()

	waitFor(t, "200 ev frames delivered", func() bool {
		return len(env.deliver.FramesOfType("c1", "ev")) == 200
	})
	evs := env.deliver.FramesOfType("c1", "ev")
	require.Len(t, evs, 200)
	for i, ev := range evs {
		require.Equal(t, int64(i+1), int64Val(t, ev.Payload["channel_seq"]))
	}

	journalEvents, err := env.engine.journal.EventsAfter(context.Background(), "s1", "main", 0, 1000)
	require.NoError(t, err)
	require.Len(t, journalEvents, 200)
	seen := make(map[int64]bool, 200)
	for _, ev := range journalEvents {
		require.Falsef(t, seen[ev.Seq], "duplicate seq %d", ev.Seq)
		seen[ev.Seq] = true
	}
	for i := int64(1); i <= 200; i++ {
		require.Truef(t, seen[i], "missing seq %d", i)
	}
}

func TestFailedDeliverCleansSubscriptionWithoutBlockingOthers(t *testing.T) {
	env := newTestEnv(t, nil)
	_, err := env.engine.HandleSubSync(context.Background(), adminPrincipal(), "c1", map[string]any{"session_id": "s1"})
	require.NoError(t, err)
	_, err = env.engine.HandleSubSync(context.Background(), adminPrincipal(), "c2", map[string]any{"session_id": "s1"})
	require.NoError(t, err)

	env.deliver.SetFail("c1", true)
	require.NoError(t, env.engine.IngestUpstreamFrame("", "", flatFrame(t, map[string]any{
		"type": "item.delta", "session_id": "s1", "agent_id": "main", "delta": "first",
	})))
	waitFor(t, "c2 receives first ev", func() bool {
		return len(env.deliver.FramesOfType("c2", "ev")) == 1
	})
	waitFor(t, "c1 unsubscribed upstream", func() bool {
		return env.bridge.count("unsub", "c1") == 1
	})
	require.Equal(t, 1, env.deliver.CallCount("c1"))

	ch := env.engine.getChannel("s1", "main")
	require.NotNil(t, ch)
	ch.mu.Lock()
	_, stillThere := ch.subs["c1"]
	subCount := len(ch.subs)
	ch.mu.Unlock()
	require.False(t, stillThere)
	require.Equal(t, 1, subCount)

	require.NoError(t, env.engine.IngestUpstreamFrame("", "", flatFrame(t, map[string]any{
		"type": "item.delta", "session_id": "s1", "agent_id": "main", "delta": "second",
	})))
	waitFor(t, "c2 receives second ev", func() bool {
		return len(env.deliver.FramesOfType("c2", "ev")) == 2
	})
	require.Equal(t, 1, env.deliver.CallCount("c1"))
	c2evs := env.deliver.FramesOfType("c2", "ev")
	require.Equal(t, int64(1), int64Val(t, c2evs[0].Payload["channel_seq"]))
	require.Equal(t, int64(2), int64Val(t, c2evs[1].Payload["channel_seq"]))
}

func TestUnsubRemoveClientSharedUpstreamAndEpoch(t *testing.T) {
	env := newTestEnv(t, nil)
	_, err := env.engine.HandleSubSync(context.Background(), adminPrincipal(), "c1", map[string]any{"session_id": "s1"})
	require.NoError(t, err)
	_, err = env.engine.HandleSubSync(context.Background(), adminPrincipal(), "c2", map[string]any{"session_id": "s1"})
	require.NoError(t, err)
	require.Equal(t, 2, env.bridge.count("sub", ""))
	require.Equal(t, 1, env.bridge.count("sub", "c1"))
	require.Equal(t, 1, env.bridge.count("sub", "c2"))

	// Unsub c1: upstream unsubscribe for c1 only.
	env.engine.HandleUnsub("c1", map[string]any{"session_id": "s1", "agent_id": "main"})
	require.Equal(t, 1, env.bridge.count("unsub", "c1"))
	require.Equal(t, 0, env.bridge.count("unsub", "c2"))

	require.NoError(t, env.engine.IngestUpstreamFrame("", "", flatFrame(t, map[string]any{
		"type": "item.delta", "session_id": "s1", "agent_id": "main", "delta": "one",
	})))
	waitFor(t, "c2 receives ev after c1 unsub", func() bool {
		return len(env.deliver.FramesOfType("c2", "ev")) == 1
	})
	require.Equal(t, 0, env.deliver.CallCount("c1"))

	// RemoveClient c2: last client gone -> upstream unsubscribe.
	env.engine.RemoveClient("c2")
	require.Equal(t, 1, env.bridge.count("unsub", "c2"))
	require.NoError(t, env.engine.IngestUpstreamFrame("", "", flatFrame(t, map[string]any{
		"type": "item.delta", "session_id": "s1", "agent_id": "main", "delta": "two",
	})))
	waitFor(t, "second event journaled", func() bool {
		ch := env.engine.getChannel("s1", "main")
		if ch == nil {
			return false
		}
		ch.mu.Lock()
		defer ch.mu.Unlock()
		return ch.currentSeq == 2
	})
	require.Equal(t, 1, env.deliver.CallCount("c2"))

	// Multi-agent sub.sync handshake and upstream subscribe per agent.
	multiFrames, err := env.engine.HandleSubSync(context.Background(), adminPrincipal(), "c3", map[string]any{
		"session_id": "s1", "agent_ids": []any{"main", "side"},
	})
	require.NoError(t, err)
	require.Len(t, multiFrames, 4)
	require.Equal(t, "sync.ready", multiFrames[0].Type)
	require.Equal(t, "main", multiFrames[0].Payload["agent_id"])
	require.Equal(t, "sync.snapshot", multiFrames[1].Type)
	require.Equal(t, "sync.ready", multiFrames[2].Type)
	require.Equal(t, "side", multiFrames[2].Payload["agent_id"])
	require.Equal(t, "sync.snapshot", multiFrames[3].Type)
	require.Equal(t, 2, env.bridge.count("sub", "c3"))

	env.engine.NotifySessionEpoch("s1", "shard_reconnect")
	waitFor(t, "c3 receives reset for both agent channels", func() bool {
		return len(env.deliver.FramesOfType("c3", "sync.reset_required")) == 2
	})
	agents := map[string]bool{}
	for _, f := range env.deliver.FramesOfType("c3", "sync.reset_required") {
		require.Equal(t, "s1", f.Payload["session_id"])
		require.Equal(t, "shard_reconnect", f.Payload["reason"])
		agents[stringVal(f.Payload["agent_id"])] = true
	}
	require.True(t, agents["main"])
	require.True(t, agents["side"])

	// Unsub without agent_id removes every agent channel held by the client.
	env.engine.HandleUnsub("c3", map[string]any{"session_id": "s1"})
	require.Equal(t, 2, env.bridge.count("unsub", "c3"))
}

func TestHandleDigestValidation(t *testing.T) {
	env := newTestEnv(t, func(cfg *Config) {
		cfg.MaxListChanges = 3
	})
	_, err := env.engine.HandleSubSync(context.Background(), adminPrincipal(), "c1", map[string]any{"session_id": "s1"})
	require.NoError(t, err)
	for i := 1; i <= 3; i++ {
		require.NoError(t, env.engine.IngestUpstreamFrame("", "", flatFrame(t, map[string]any{
			"type": "item.delta", "session_id": "s1", "agent_id": "main", "delta": fmt.Sprintf("d%d", i),
		})))
	}
	waitFor(t, "3 ev frames delivered", func() bool {
		return len(env.deliver.FramesOfType("c1", "ev")) == 3
	})
	evs := env.deliver.FramesOfType("c1", "ev")
	validCursor, _ := evs[2].Payload["last_cursor"].(string)

	ackFrame, err := env.engine.HandleDigest(context.Background(), adminPrincipal(), map[string]any{
		"items": []any{
			map[string]any{"session_id": "s1", "agent_id": "main", "cursor": validCursor},
		},
		"list_rev": int64(0),
	})
	require.NoError(t, err)
	require.Equal(t, "digest_ack", ackFrame.Type)
	require.Equal(t, "sync", ackFrame.Channel)
	require.Equal(t, true, ackFrame.Payload["ok"])
	resets := ackFrame.Payload["reset_channels"].([]map[string]any)
	require.Len(t, resets, 0)
	require.Equal(t, false, ackFrame.Payload["list_reset"])
	require.Equal(t, int64(0), int64Val(t, ackFrame.Payload["list_rev"]))

	badAck, err := env.engine.HandleDigest(context.Background(), adminPrincipal(), map[string]any{
		"items": []any{
			map[string]any{"session_id": "s1", "agent_id": "main", "cursor": "not-a-cursor"},
			map[string]any{"session_id": "unknown-session", "cursor": validCursor},
			map[string]any{"session_id": "s1", "agent_id": "main", "cursor": ""},
		},
		"list_rev": int64(0),
	})
	require.NoError(t, err)
	badResets := badAck.Payload["reset_channels"].([]map[string]any)
	require.Len(t, badResets, 3)
	seenReset := map[string]bool{}
	for _, r := range badResets {
		seenReset[stringVal(r["session_id"])+"::"+stringVal(r["agent_id"])] = true
	}
	require.True(t, seenReset["s1::main"])
	require.True(t, seenReset["unknown-session::main"])

	// Create 10 list changes with retention 3 -> valid since window [7,10].
	for i := 0; i < 10; i++ {
		_, err := env.engine.RecordListChange(context.Background(), "project", "upsert",
			fmt.Sprintf("p%d", i), "w1", map[string]any{"id": fmt.Sprintf("p%d", i), "name": "P"}, false)
		require.NoError(t, err)
	}
	staleAck, err := env.engine.HandleDigest(context.Background(), adminPrincipal(), map[string]any{
		"items":    []any{},
		"list_rev": int64(1),
	})
	require.NoError(t, err)
	require.Equal(t, true, staleAck.Payload["list_reset"])
	require.Equal(t, int64(10), int64Val(t, staleAck.Payload["list_rev"]))

	freshAck, err := env.engine.HandleDigest(context.Background(), adminPrincipal(), map[string]any{
		"items":    []any{},
		"list_rev": int64(10),
	})
	require.NoError(t, err)
	require.Equal(t, false, freshAck.Payload["list_reset"])

	aheadAck, err := env.engine.HandleDigest(context.Background(), adminPrincipal(), map[string]any{
		"items":    []any{},
		"list_rev": int64(999),
	})
	require.NoError(t, err)
	require.Equal(t, true, aheadAck.Payload["list_reset"])
}

func TestHandleSubSyncRequiresReadPermission(t *testing.T) {
	env := newTestEnv(t, nil)
	env.acl.SetSessionWorkspace("s1", "w1")
	env.acl.SetProjectRole("w1", "alice", "viewer")

	_, err := env.engine.HandleSubSync(context.Background(), memberPrincipal("bob"), "c1", map[string]any{"session_id": "s1"})
	require.Error(t, err)
	se, ok := err.(*SyncError)
	require.True(t, ok)
	require.Equal(t, 42010, se.Code)

	frames, err := env.engine.HandleSubSync(context.Background(), memberPrincipal("alice"), "c1", map[string]any{"session_id": "s1"})
	require.NoError(t, err)
	require.Equal(t, "sync.ready", frames[0].Type)
}

func TestRevokeAccessRemovesSubscriptionsAndNotifies(t *testing.T) {
	env := newTestEnv(t, nil)
	env.acl.SetSessionWorkspace("s1", "w1")
	env.acl.SetProjectRole("w1", "alice", tenancy.RoleViewer)
	env.acl.SetProjectRole("w1", "bob", tenancy.RoleViewer)

	_, err := env.engine.HandleSubSync(context.Background(), memberPrincipal("alice"), "c-alice", map[string]any{"session_id": "s1"})
	require.NoError(t, err)
	_, err = env.engine.HandleSubSync(context.Background(), memberPrincipal("bob"), "c-bob", map[string]any{"session_id": "s1"})
	require.NoError(t, err)
	require.Equal(t, 2, env.bridge.count("sub", ""))

	removed := env.engine.RevokeAccess("alice", "", "s1")
	require.Equal(t, 1, removed)
	require.Equal(t, 1, env.bridge.count("unsub", "c-alice"))
	require.Equal(t, 0, env.bridge.count("unsub", "c-bob"))

	require.NoError(t, env.engine.IngestUpstreamFrame("", "", flatFrame(t, map[string]any{
		"type": "item.delta", "session_id": "s1", "agent_id": "main", "delta": "x",
	})))
	waitFor(t, "bob still receives ev", func() bool {
		return len(env.deliver.FramesOfType("c-bob", "ev")) == 1
	})
	require.Empty(t, env.deliver.FramesOfType("c-alice", "ev"))

	revoked := env.deliver.FramesOfType("c-alice", "access.revoked")
	require.Len(t, revoked, 1)
	require.Equal(t, "session", revoked[0].Payload["scope"])
	require.Equal(t, "s1", revoked[0].Payload["session_id"])
}
