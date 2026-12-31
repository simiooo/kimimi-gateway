package sync

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestHandleSubSyncIncludesCachedAgentStateInSnapshotAndDelta(t *testing.T) {
	env := newTestEnv(t, nil)
	env.snap.SetData(SnapshotData{
		Turns:  []map[string]any{{"turn_id": "t1"}},
		States: map[string]any{"agent": map[string]any{"status": "idle"}},
	})
	agentFrame := map[string]any{
		"type":            "agent",
		"status":          "idle",
		"model":           "kimi-code/k3.2-flash",
		"thinking":        "high",
		"permission_mode": "auto",
		"plan_mode":       false,
	}
	raw, err := json.Marshal(agentFrame)
	require.NoError(t, err)
	require.NoError(t, env.engine.appendAndBroadcast(context.Background(), "s1", "main", "agent", agentFrame, raw, time.Now().UnixMilli()))

	snapFrames, err := env.engine.HandleSubSync(context.Background(), adminPrincipal(), "c-snap", map[string]any{
		"session_id": "s1",
		"agent_id":   "main",
	})
	require.NoError(t, err)
	var snapPayload map[string]any
	for _, f := range snapFrames {
		if f.Type == "sync.snapshot" {
			snapPayload = f.Payload
		}
	}
	require.NotNil(t, snapPayload)
	states, ok := snapPayload["states"].(map[string]any)
	require.True(t, ok)
	cachedAgent, ok := states["agent"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, "kimi-code/k3.2-flash", cachedAgent["model"])
	require.Equal(t, "auto", cachedAgent["permission_mode"])

	// Advance watermark to seq 2 so cursor from snapshot (seq 1) is inside delta retention.
	agentFrame2 := map[string]any{
		"type": "agent", "status": "idle", "model": "kimi-code/k3", "permission_mode": "yolo",
	}
	raw2, _ := json.Marshal(agentFrame2)
	require.NoError(t, env.engine.appendAndBroadcast(context.Background(), "s1", "main", "agent", agentFrame2, raw2, time.Now().UnixMilli()))

	deltaFrames, err := env.engine.HandleSubSync(context.Background(), adminPrincipal(), "c-delta", map[string]any{
		"session_id": "s1",
		"agent_id":   "main",
		"cursor":     snapPayload["cursor"],
	})
	require.NoError(t, err)
	var readyPayload map[string]any
	for _, f := range deltaFrames {
		if f.Type == "sync.ready" {
			readyPayload = f.Payload
		}
	}
	require.NotNil(t, readyPayload)
	require.Equal(t, "delta", readyPayload["mode"])
	dStates, ok := readyPayload["states"].(map[string]any)
	require.True(t, ok)
	dAgent, ok := dStates["agent"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, "kimi-code/k3", dAgent["model"])
	require.Equal(t, "yolo", dAgent["permission_mode"])
}
