package upstream

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func newTestPool(t *testing.T, srv *fakeWSServer, mutate func(*Config)) *Pool {
	t.Helper()
	cfg := Config{
		BaseURL:          srv.URL(),
		TokenProvider:    staticToken("pool-token"),
		Shards:           2,
		SubscribeTimeout: 2 * time.Second,
		CommandTimeout:   2 * time.Second,
		IdleStaleAfter:   5 * time.Second,
		WatchdogInterval: 50 * time.Millisecond,
		ReconnectBase:    10 * time.Millisecond,
		ReconnectCap:     50 * time.Millisecond,
		UnsubGrace:       80 * time.Millisecond,
		Logger:           discardLogger(),
	}
	if mutate != nil {
		mutate(&cfg)
	}
	p, err := NewPool(cfg)
	require.NoError(t, err)
	require.NoError(t, p.Start(context.Background()))
	t.Cleanup(p.Close)
	return p
}

func TestPool_ConfigValidationAndShardHash(t *testing.T) {
	_, err := NewPool(Config{BaseURL: "http://127.0.0.1:1", TokenProvider: staticToken("t"), Shards: 17})
	require.Error(t, err)
	_, err = NewPool(Config{BaseURL: "", TokenProvider: staticToken("t")})
	require.Error(t, err)
	_, err = NewPool(Config{BaseURL: "http://127.0.0.1:1"})
	require.Error(t, err)

	p, err := NewPool(Config{BaseURL: "http://127.0.0.1:1", TokenProvider: staticToken("t")})
	require.NoError(t, err)
	require.Equal(t, 4, p.ShardCount(), "default shards = 4")
	require.True(t, p.ControlShardEnabled(), "default control shard enabled")
	t.Cleanup(p.Close)

	// Same session always maps to the same shard; many sessions spread across shards.
	seen := map[int]bool{}
	for i := 0; i < 200; i++ {
		sid := fmt.Sprintf("session-%d", i)
		idx := p.ShardForSession(sid)
		require.GreaterOrEqual(t, idx, 0)
		require.Less(t, idx, 4)
		require.Equal(t, idx, p.ShardForSession(sid))
		seen[idx] = true
	}
	require.Len(t, seen, 4, "sessions should distribute across all shards")
}

func TestPool_HandshakeAllConnectionsBearerNoOrigin(t *testing.T) {
	srv := newFakeWSServer(t, fakeWSConfig{Token: "pool-token"})
	p := newTestPool(t, srv, func(cfg *Config) { cfg.Shards = 3 })
	eventually(t, 3*time.Second, func() bool { return srv.DialCount() >= 4 }, "3 shards + 1 control connection")
	authMatches, authMismatches, originPresent := srv.HeaderStats()
	require.GreaterOrEqual(t, authMatches, 4)
	require.Equal(t, 0, authMismatches)
	require.Equal(t, 0, originPresent, "upstream WS handshake must not set Origin")
	require.Equal(t, 4, p.ShardCount()+boolInt(p.ControlShardEnabled()))
}

func boolInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

func TestPool_SessionRequestsStickToShardAndControlConnection(t *testing.T) {
	srv := newFakeWSServer(t, fakeWSConfig{Token: "pool-token"})
	p := newTestPool(t, srv, func(cfg *Config) { cfg.Shards = 2 })
	ctx := context.Background()

	resp, err := p.SendRequest(ctx, "session-A", "task.watch", map[string]any{"agent_id": "main", "task_id": "t1"}, time.Second)
	require.NoError(t, err)
	require.Equal(t, 0, resp.Code)

	// CallOnSessionShard with caller-supplied request_id reuses it.
	resp, err = p.CallOnSessionShard(ctx, "session-A", map[string]any{
		"type":       "task.stop",
		"request_id": "fixed-req-1",
		"agent_id":   "main",
		"task_id":    "t1",
	}, time.Second)
	require.NoError(t, err)
	require.Equal(t, "fixed-req-1", resp.RequestID)

	// Another session request on the same session uses the same connection.
	resp, err = p.SendRequest(ctx, "session-A", "task.stop", map[string]any{"agent_id": "main", "task_id": "t1"}, time.Second)
	require.NoError(t, err)
	require.Equal(t, 0, resp.Code)

	// Control connection request (sessionID empty).
	resp, err = p.SendRequest(ctx, "", "task.watch", map[string]any{"agent_id": "main", "task_id": "t2"}, time.Second)
	require.NoError(t, err)
	require.Equal(t, 0, resp.Code)

	frames := srv.Frames()
	var aConnIDs []int
	var controlConnID int
	for _, f := range frames {
		if f.Type != "task.watch" && f.Type != "task.stop" {
			continue
		}
		if f.SessionID == "session-A" {
			aConnIDs = append(aConnIDs, f.ConnID)
		} else if f.Type == "task.watch" && f.SessionID == "" {
			controlConnID = f.ConnID
		}
	}
	require.Len(t, aConnIDs, 3)
	for _, id := range aConnIDs {
		require.Equal(t, aConnIDs[0], id, "same session must stay on the same shard connection")
	}
	require.NotZero(t, controlConnID)
	require.NotEqual(t, aConnIDs[0], controlConnID, "control request goes to dedicated control connection")

	frame := srv.FindFrame("task.stop", "session-A")
	require.NotNil(t, frame)
	require.Equal(t, "fixed-req-1", frame.RequestID, "caller-provided request_id must be reused")
}

func TestPool_TwoClientsShareOneSubscriptionAndGraceUnsubscribe(t *testing.T) {
	srv := newFakeWSServer(t, fakeWSConfig{Token: "pool-token"})
	p := newTestPool(t, srv, nil)
	grace := 80 * time.Millisecond

	require.NoError(t, p.SubscribeDownstream("s-share", []string{"main"}, "A"))
	require.NoError(t, p.SubscribeDownstream("s-share", []string{"main"}, "B"))
	eventually(t, 2*time.Second, func() bool { return srv.CountFrames("subscribe", "s-share") == 1 })
	never(t, 150*time.Millisecond, func() bool { return srv.CountFrames("subscribe", "s-share") > 1 }, "B joining must not resubscribe upstream")

	subscribeFrame := srv.FindFrame("subscribe", "s-share")
	require.NotNil(t, subscribeFrame)
	require.Equal(t, []string{"main"}, subscribeFrame.AgentIDs)
	require.NotEmpty(t, subscribeFrame.RequestID)

	// A leaves while B stays.
	require.NoError(t, p.UnsubscribeDownstream("s-share", []string{"main"}, "A"))
	never(t, 3*grace, func() bool { return srv.CountFrames("unsubscribe", "s-share") > 0 }, "B still subscribed")

	// B leaves -> one upstream unsubscribe after grace.
	require.NoError(t, p.UnsubscribeDownstream("s-share", []string{"main"}, "B"))
	eventually(t, 2*time.Second, func() bool { return srv.CountFrames("unsubscribe", "s-share") == 1 }, "unsubscribe after grace")
	unsubFrame := srv.FindFrame("unsubscribe", "s-share")
	require.NotNil(t, unsubFrame)
	require.Equal(t, []string{"main"}, unsubFrame.AgentIDs)
	require.Equal(t, subscribeFrame.ConnID, unsubFrame.ConnID, "subscribe/unsubscribe stay on the same shard connection")

	// Hard disconnect cleanup via ReleaseClient.
	require.NoError(t, p.SubscribeDownstream("s-release", []string{"main"}, "A"))
	require.NoError(t, p.SubscribeDownstream("s-release", []string{"main"}, "B"))
	eventually(t, 2*time.Second, func() bool { return srv.CountFrames("subscribe", "s-release") == 1 })
	p.ReleaseClient("A")
	never(t, 3*grace, func() bool { return srv.CountFrames("unsubscribe", "s-release") > 0 }, "B still watching s-release")
	p.ReleaseClient("B")
	eventually(t, 2*time.Second, func() bool { return srv.CountFrames("unsubscribe", "s-release") == 1 }, "ReleaseClient cleanup")
}

func TestPool_StrictModeJitterNoOscillation(t *testing.T) {
	srv := newFakeWSServer(t, fakeWSConfig{Token: "pool-token"})
	p := newTestPool(t, srv, nil)
	grace := 80 * time.Millisecond

	require.NoError(t, p.SubscribeDownstream("s-jitter", []string{"main"}, "A"))
	eventually(t, 2*time.Second, func() bool { return srv.CountFrames("subscribe", "s-jitter") == 1 })

	require.NoError(t, p.UnsubscribeDownstream("s-jitter", []string{"main"}, "A"))
	time.Sleep(10 * time.Millisecond) // < UnsubGrace
	require.NoError(t, p.SubscribeDownstream("s-jitter", []string{"main"}, "A"))
	require.NoError(t, p.SubscribeDownstream("s-jitter", []string{"main"}, "B"))

	never(t, 3*grace, func() bool {
		return srv.CountFrames("subscribe", "s-jitter") > 1 || srv.CountFrames("unsubscribe", "s-jitter") > 0
	}, "subscribe->unsubscribe->subscribe within grace must not emit any frames")
}

func TestPool_SubscriptionBeforeConnectDoesNotDuplicate(t *testing.T) {
	srv := newFakeWSServer(t, fakeWSConfig{Token: "pool-token"})
	// Start and immediately subscribe before the shard connection has dialed.
	p := newTestPool(t, srv, nil)
	errCh := make(chan error, 1)
	go func() {
		errCh <- p.SubscribeDownstream("s-race", []string{"main"}, "A")
	}()
	select {
	case err := <-errCh:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("SubscribeDownstream timed out")
	}
	eventually(t, 2*time.Second, func() bool { return srv.CountFrames("subscribe", "s-race") >= 1 })
	never(t, 150*time.Millisecond, func() bool { return srv.CountFrames("subscribe", "s-race") > 1 }, "connect-resubscribe race must not duplicate subscribe")
}

func TestPool_ShardReconnectIsolationAndEpoch(t *testing.T) {
	srv := newFakeWSServer(t, fakeWSConfig{Token: "pool-token"})
	p := newTestPool(t, srv, func(cfg *Config) {
		cfg.Shards = 2
		cfg.UnsubGrace = 80 * time.Millisecond
	})

	// Pick one session per shard.
	var sA, sB string
	for i := 0; i < 200 && (sA == "" || sB == ""); i++ {
		sid := fmt.Sprintf("sess-%d", i)
		if p.ShardForSession(sid) == 0 && sA == "" {
			sA = sid
		}
		if p.ShardForSession(sid) == 1 && sB == "" {
			sB = sid
		}
	}
	require.NotEmpty(t, sA)
	require.NotEmpty(t, sB)
	require.NotEqual(t, p.ShardForSession(sA), p.ShardForSession(sB))

	var mu sync.Mutex
	epochs := map[string][]int{}
	reasons := map[string][]string{}
	p.OnSessionEpoch(func(sessionID string, shard int, reason string) {
		mu.Lock()
		epochs[sessionID] = append(epochs[sessionID], shard)
		reasons[sessionID] = append(reasons[sessionID], reason)
		mu.Unlock()
	})
	epochCount := func(sid string) int {
		mu.Lock()
		defer mu.Unlock()
		return len(epochs[sid])
	}

	require.NoError(t, p.SubscribeDownstream(sA, []string{"main"}, "clientA"))
	require.NoError(t, p.SubscribeDownstream(sB, []string{"main"}, "clientB"))
	eventually(t, 2*time.Second, func() bool {
		return srv.CountFrames("subscribe", sA) == 1 && srv.CountFrames("subscribe", sB) == 1
	})
	eventually(t, 3*time.Second, func() bool { return srv.DialCount() >= 3 }, "2 shards + control connections settled")
	require.Equal(t, 0, epochCount(sA), "initial connect must not fire epoch")
	require.Equal(t, 0, epochCount(sB))

	idsA := srv.ConnIDsForSessionFrame("subscribe", sA)
	idsB := srv.ConnIDsForSessionFrame("subscribe", sB)
	require.Len(t, idsA, 1)
	require.Len(t, idsB, 1)
	require.NotEqual(t, idsA[0], idsB[0], "sessions on different shards use different connections")
	initialDials := srv.DialCount()

	// Force-close only the shard connection of sA.
	require.True(t, srv.CloseConn(idsA[0]))

	eventually(t, 3*time.Second, func() bool {
		return srv.CountFrames("subscribe", sA) >= 2 && epochCount(sA) >= 1
	}, "shard reconnect should resubscribe active session and emit epoch")
	eventually(t, 3*time.Second, func() bool { return srv.DialCount() >= initialDials+1 })

	require.Equal(t, initialDials+1, srv.DialCount(), "only the closed shard should reconnect")
	require.Equal(t, 1, srv.CountFrames("subscribe", sB), "other shard must not resubscribe")
	require.Equal(t, idsB[0], srv.ConnIDsForSessionFrame("subscribe", sB)[0], "unaffected shard connection stays intact")
	require.Equal(t, 0, epochCount(sB), "epoch only fires for sessions on the affected shard")

	mu.Lock()
	gotShards := append([]int(nil), epochs[sA]...)
	gotReasons := append([]string(nil), reasons[sA]...)
	mu.Unlock()
	require.NotEmpty(t, gotShards)
	for i, sh := range gotShards {
		require.Equal(t, p.ShardForSession(sA), sh)
		require.Equal(t, "shard_reconnect", gotReasons[i])
	}
	require.Equal(t, 1, epochCount(sA))

	// The resubscribe went out on the new connection, not the closed one.
	frames := srv.Frames()
	var resubConn int
	for _, f := range frames {
		if f.Type == "subscribe" && f.SessionID == sA {
			resubConn = f.ConnID
		}
	}
	require.NotZero(t, resubConn)
	require.NotEqual(t, idsA[0], resubConn)
}

func TestPool_GlobalAndShardEventCallbacks(t *testing.T) {
	srv := newFakeWSServer(t, fakeWSConfig{Token: "pool-token"})
	p := newTestPool(t, srv, func(cfg *Config) { cfg.Shards = 1 })

	globalCh := make(chan []byte, 4)
	shardCh := make(chan []byte, 4)
	p.OnGlobalEvent(func(frame []byte) { globalCh <- append([]byte(nil), frame...) })
	p.OnShardEvent(func(shard int, frame []byte) { shardCh <- append([]byte(nil), frame...) })

	eventually(t, 3*time.Second, func() bool { return srv.DialCount() >= 2 }, "1 shard + 1 control")
	// Identify session shard connection via a request; the other is control.
	resp, err := p.SendRequest(context.Background(), "sess-identify", "task.watch", map[string]any{"agent_id": "main", "task_id": "t"}, time.Second)
	require.NoError(t, err)
	require.Equal(t, 0, resp.Code)
	sessionConnID := srv.FindFrame("task.watch", "sess-identify").ConnID
	ids := srv.ConnIDs()
	require.Len(t, ids, 2)
	controlConnID := 0
	for _, id := range ids {
		if id != sessionConnID {
			controlConnID = id
		}
	}
	require.NotZero(t, controlConnID)

	require.True(t, srv.SendToConn(controlConnID, map[string]any{"type": "session_event", "session_id": "s-global", "event": "meta"}))
	select {
	case frame := <-globalCh:
		require.Contains(t, string(frame), `"session_event"`)
		require.Contains(t, string(frame), `"s-global"`)
	case <-time.After(2 * time.Second):
		t.Fatal("control connection frame not delivered to OnGlobalEvent")
	}

	require.True(t, srv.SendToConn(sessionConnID, map[string]any{"type": "turns", "session_id": "s-local", "agent_id": "main"}))
	select {
	case frame := <-shardCh:
		require.Contains(t, string(frame), `"turns"`)
		require.Contains(t, string(frame), `"s-local"`)
	case <-time.After(2 * time.Second):
		t.Fatal("session shard frame not delivered to OnShardEvent")
	}
}

func TestPool_ControlShardDisabled(t *testing.T) {
	srv := newFakeWSServer(t, fakeWSConfig{Token: "pool-token"})
	p := newTestPool(t, srv, func(cfg *Config) {
		cfg.Shards = 1
		cfg.DisableControlShard = true
	})
	require.False(t, p.ControlShardEnabled())
	eventually(t, 3*time.Second, func() bool { return srv.DialCount() >= 1 })
	_, err := p.SendRequest(context.Background(), "", "task.watch", map[string]any{"agent_id": "main", "task_id": "t"}, time.Second)
	require.Error(t, err)
	require.Contains(t, err.Error(), "control shard is disabled")
}
