package upstream

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func newTestShard(t *testing.T, srv *fakeWSServer, token string, mutate func(*ShardConfig)) *Shard {
	t.Helper()
	wsURL, err := wsURLFromBase(srv.URL())
	require.NoError(t, err)
	cfg := ShardConfig{
		Index:            0,
		WSURL:            wsURL,
		TokenProvider:    staticToken(token),
		Logger:           discardLogger(),
		SubscribeTimeout: 2 * time.Second,
		CommandTimeout:   2 * time.Second,
		IdleStaleAfter:   5 * time.Second,
		WatchdogInterval: 25 * time.Millisecond,
		ReconnectBase:    10 * time.Millisecond,
		ReconnectCap:     50 * time.Millisecond,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	sh, err := NewShard(cfg)
	require.NoError(t, err)
	require.NoError(t, sh.Start(context.Background()))
	t.Cleanup(sh.Close)
	return sh
}

func TestShard_HandshakeHeadersPingPongAndNoFalseStale(t *testing.T) {
	srv := newFakeWSServer(t, fakeWSConfig{
		Token:        "shard-token",
		PingMode:     "periodic",
		PingInterval: 40 * time.Millisecond,
	})
	sh := newTestShard(t, srv, "shard-token", func(cfg *ShardConfig) {
		cfg.IdleStaleAfter = 200 * time.Millisecond
		cfg.WatchdogInterval = 20 * time.Millisecond
	})
	_ = sh

	// 6 pongs at 40ms intervals > 200ms stale threshold: pings must keep the
	// connection alive and never trigger a reconnect.
	eventually(t, 3*time.Second, func() bool { return srv.Pongs() >= 6 }, "expected ping/pong exchanges")
	require.Equal(t, 1, srv.DialCount(), "periodic pings must not trigger stale reconnect")

	authMatches, authMismatches, originPresent := srv.HeaderStats()
	require.GreaterOrEqual(t, authMatches, 1)
	require.Equal(t, 0, authMismatches)
	require.Equal(t, 0, originPresent, "websocket handshake must not send Origin")
}

func TestShard_StaleConnectionTriggersReconnect(t *testing.T) {
	srv := newFakeWSServer(t, fakeWSConfig{
		Token:    "stale-token",
		PingMode: "once",
	})
	sh := newTestShard(t, srv, "stale-token", func(cfg *ShardConfig) {
		cfg.IdleStaleAfter = 200 * time.Millisecond
		cfg.WatchdogInterval = 20 * time.Millisecond
	})
	_ = sh

	eventually(t, 2*time.Second, func() bool { return srv.Pongs() >= 1 }, "pong reply to server ping")
	// After the single ping, no inbound frames arrive; 25s (shortened to 200ms)
	// stale detection must close and reconnect.
	eventually(t, 3*time.Second, func() bool { return srv.DialCount() >= 2 }, "stale connection should reconnect")

	authMatches, authMismatches, originPresent := srv.HeaderStats()
	require.GreaterOrEqual(t, authMatches, 2)
	require.Equal(t, 0, authMismatches)
	require.Equal(t, 0, originPresent)
}

func TestShard_SubscribeDelayedResponseWithinSubscribeTimeout(t *testing.T) {
	srv := newFakeWSServer(t, fakeWSConfig{
		Token:          "tok",
		SubscribeDelay: 500 * time.Millisecond,
	})
	sh := newTestShard(t, srv, "tok", func(cfg *ShardConfig) {
		cfg.SubscribeTimeout = 2 * time.Second
	})

	start := time.Now()
	resp, err := sh.Subscribe(context.Background(), "sess-cold", []string{"main"}, 2*time.Second)
	elapsed := time.Since(start)
	require.NoError(t, err)
	require.Equal(t, 0, resp.Code)
	require.GreaterOrEqual(t, elapsed, 450*time.Millisecond, "must wait for delayed upstream response")

	frame := srv.FindFrame("subscribe", "sess-cold")
	require.NotNil(t, frame)
	require.NotEmpty(t, frame.RequestID)
	require.Equal(t, frame.RequestID, resp.RequestID, "request_id must match")
	require.Equal(t, []string{"main"}, frame.AgentIDs)
}

func TestShard_RequestTimeoutCleansPendingAndLaterRequestsWork(t *testing.T) {
	srv := newFakeWSServer(t, fakeWSConfig{
		Token:          "tok",
		SubscribeDelay: 300 * time.Millisecond,
	})
	sh := newTestShard(t, srv, "tok", nil)

	_, err := sh.SendRequest(context.Background(), "subscribe",
		map[string]any{"session_id": "slow", "agent_ids": []string{"main"}}, 50*time.Millisecond)
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrRequestTimeout), "got %v", err)

	sh.mu.Lock()
	nPending := len(sh.pending)
	sh.mu.Unlock()
	require.Equal(t, 0, nPending, "timed out request must be removed from pending map")

	// Subsequent request on the same connection succeeds.
	resp, err := sh.SendRequest(context.Background(), "task.watch",
		map[string]any{"session_id": "s1", "agent_id": "main", "task_id": "t1"}, time.Second)
	require.NoError(t, err)
	require.Equal(t, 0, resp.Code)

	// The late response for the timed-out subscribe must be ignored without panic.
	eventually(t, 2*time.Second, func() bool {
		return srv.FindFrame("subscribe", "slow") != nil
	})
}

func TestShard_RequestWithOutChannelAndProvidedRequestID(t *testing.T) {
	srv := newFakeWSServer(t, fakeWSConfig{
		Token: "tok",
		FrameHandler: func(c *fakeWSConn, frame map[string]any, raw []byte) bool {
			typ, _ := frame["type"].(string)
			if typ == "ping" || typ == "pong" {
				return true
			}
			reqID, _ := frame["request_id"].(string)
			_ = c.sendJSON(map[string]any{
				"type":       "response",
				"request_id": reqID,
				"code":       0,
				"msg":        "ok",
				"data":       map[string]any{"kind": typ},
			})
			return true
		},
	})
	sh := newTestShard(t, srv, "tok", nil)

	out := make(chan ResponseFrame, 1)
	reqID, err := sh.Request(context.Background(), "task.watch",
		map[string]any{"session_id": "s1", "request_id": "fixed-req-id"}, out)
	require.NoError(t, err)
	require.Equal(t, "fixed-req-id", reqID)
	select {
	case resp := <-out:
		require.Equal(t, "fixed-req-id", resp.RequestID)
		require.Equal(t, 0, resp.Code)
	case <-time.After(2 * time.Second):
		t.Fatal("no response delivered to out channel")
	}

	// Auto-generated request_id is a non-empty ULID.
	resp, err := sh.SendRequest(context.Background(), "task.stop", map[string]any{"session_id": "s1"}, time.Second)
	require.NoError(t, err)
	require.NotEmpty(t, resp.RequestID)
	require.Len(t, resp.RequestID, 26)
}

func TestShard_OnFrameReceivesBusinessFrames(t *testing.T) {
	srv := newFakeWSServer(t, fakeWSConfig{Token: "tok"})
	var mu sync.Mutex
	var frames [][]byte
	sh := newTestShard(t, srv, "tok", func(cfg *ShardConfig) {
		cfg.OnFrame = func(idx int, frame []byte) {
			mu.Lock()
			frames = append(frames, append([]byte(nil), frame...))
			mu.Unlock()
		}
	})
	_ = sh

	eventually(t, 2*time.Second, func() bool { return srv.DialCount() >= 1 })
	srv.Broadcast(map[string]any{"type": "session_event", "session_id": "s1", "event": "created"})
	eventually(t, 2*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(frames) == 1
	}, "business frame delivered to OnFrame")
	mu.Lock()
	got := string(frames[0])
	mu.Unlock()
	require.Contains(t, got, `"type":"session_event"`)
	require.Contains(t, got, `"session_id":"s1"`)
}
