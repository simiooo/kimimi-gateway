package sessions

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/internal/upstream"
	"github.com/simiooo/kimimi-gateway/protocol"
)

type queueFake struct {
	mu       sync.Mutex
	ids      []string
	moveBody []map[string]any
	moves    []map[string]any
	onMove   func(q *queueFake, promptID string, body map[string]any)
	blockCh  chan struct{}
	started  chan struct{}
}

func (q *queueFake) snapshotIDs() []string {
	q.mu.Lock()
	defer q.mu.Unlock()
	return append([]string(nil), q.ids...)
}

func (q *queueFake) handler() func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error) {
	return func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error) {
		if method == http.MethodGet && (path == "/sessions/s1/prompts" || strings.HasPrefix(path, "/sessions/s1/prompts?")) {
			q.mu.Lock()
			queued := make([]map[string]any, 0, len(q.ids))
			for _, id := range q.ids {
				queued = append(queued, map[string]any{
					"prompt_id": id, "user_message_id": "u-" + id, "content": []any{},
				})
			}
			q.mu.Unlock()
			return okResp(map[string]any{"active": nil, "queued": queued}), nil
		}
		if method == http.MethodPost && strings.Contains(path, "/agents/main/queue/") && strings.HasSuffix(path, ":move") {
			if q.blockCh != nil {
				select {
				case q.started <- struct{}{}:
				default:
				}
				<-q.blockCh
			}
			var m map[string]any
			_ = json.Unmarshal(body, &m)
			prefix := "/sessions/s1/agents/main/queue/"
			rest := strings.TrimPrefix(path, prefix)
			promptID := strings.TrimSuffix(rest, ":move")
			q.mu.Lock()
			q.moveBody = append(q.moveBody, m)
			q.moves = append(q.moves, map[string]any{"prompt_id": promptID, "before_prompt_id": m["before_prompt_id"]})
			// apply move
			idx := indexOf(q.ids, promptID)
			if idx >= 0 {
				q.ids = append(q.ids[:idx], q.ids[idx+1:]...)
				before, _ := m["before_prompt_id"].(string)
				if before == "" {
					q.ids = append(q.ids, promptID)
				} else if bi := indexOf(q.ids, before); bi >= 0 {
					q.ids = append(q.ids[:bi], append([]string{promptID}, q.ids[bi:]...)...)
				}
			}
			if q.onMove != nil {
				q.onMove(q, promptID, m)
			}
			q.mu.Unlock()
			return okResp(map[string]any{}), nil
		}
		return okResp(map[string]any{}), nil
	}
}

func queueInputIDs(snap AgentQueueSnapshot) []string {
	out := make([]string, 0, len(snap.Inputs))
	for _, in := range snap.Inputs {
		out = append(out, stringField(in, "prompt_id"))
	}
	return out
}

func TestQueueOrderRelativeTailAndStaleRebase(t *testing.T) {
	env := newTestEnv(t, nil)
	env.grant("ws1", "alice", tenancy.RoleEditor)
	env.sessionACL("s1", "ws1", "inherited", nil)
	qf := &queueFake{ids: []string{"a", "b", "c", "d"}}
	env.fake.setHandler(qf.handler())

	// Move d before b.
	rec, eb := env.request(http.MethodPost, "/api/v1/sessions/s1/agents/main/queue:order", "alice",
		map[string]any{"mode": "relative", "prompt_id": "d", "before_prompt_id": "b", "base_queue_rev": 0})
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	out := mustDecode[QueueOrderData](t, eb.Data)
	require.True(t, out.Applied)
	require.Equal(t, 1, out.MovedCount)
	require.Equal(t, []string{"a", "d", "b", "c"}, qf.snapshotIDs())
	require.Equal(t, []string{"a", "d", "b", "c"}, queueInputIDs(out.Queue))
	require.Equal(t, int64(1), out.Queue.QueueRev)
	require.Equal(t, "b", qf.moveBody[0]["before_prompt_id"])
	require.Equal(t, "alice", out.Queue.ReorderedBy["user_id"])

	// Move a to tail: upstream body must omit before_prompt_id entirely.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/s1/agents/main/queue:order", "alice",
		map[string]any{"mode": "relative", "prompt_id": "a", "base_queue_rev": out.Queue.QueueRev})
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	out = mustDecode[QueueOrderData](t, eb.Data)
	require.True(t, out.Applied)
	require.Equal(t, []string{"d", "b", "c", "a"}, qf.snapshotIDs())
	lastBody := qf.moveBody[len(qf.moveBody)-1]
	_, hasBefore := lastBody["before_prompt_id"]
	require.False(t, hasBefore, "tail move must omit before_prompt_id, got %v", lastBody)
	require.Empty(t, lastBody)
	require.Equal(t, "", out.Moves[0].BeforePromptID)
	require.Equal(t, int64(2), out.Queue.QueueRev)

	// Stale base_queue_rev rebases against latest queue and marks merged_with_concurrent.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/s1/agents/main/queue:order", "alice",
		map[string]any{"mode": "relative", "prompt_id": "c", "before_prompt_id": "d", "base_queue_rev": 0})
	require.Equal(t, 200, rec.Code)
	out = mustDecode[QueueOrderData](t, eb.Data)
	require.True(t, out.Applied)
	require.True(t, out.MergedWithConcurrent)
	require.Equal(t, []string{"c", "d", "b", "a"}, qf.snapshotIDs())

	// Anchor gone -> applied false + latest queue.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/s1/agents/main/queue:order", "alice",
		map[string]any{"mode": "relative", "prompt_id": "missing", "base_queue_rev": out.Queue.QueueRev})
	require.Equal(t, 200, rec.Code)
	out = mustDecode[QueueOrderData](t, eb.Data)
	require.False(t, out.Applied)
	require.Equal(t, "prompt_started_or_gone", out.Reason)
	require.Contains(t, out.SkippedPromptIDs, "missing")
	require.Equal(t, []string{"c", "d", "b", "a"}, queueInputIDs(out.Queue))

	// Target gone -> reason prompt_started_or_gone.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/s1/agents/main/queue:order", "alice",
		map[string]any{"mode": "relative", "prompt_id": "a", "before_prompt_id": "gone", "base_queue_rev": out.Queue.QueueRev})
	require.Equal(t, 200, rec.Code)
	out = mustDecode[QueueOrderData](t, eb.Data)
	require.False(t, out.Applied)
	require.Equal(t, "prompt_started_or_gone", out.Reason)

	// base_queue_rev ahead of current -> 42004 QUEUE_VERSION_CONFLICT.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/s1/agents/main/queue:order", "alice",
		map[string]any{"mode": "relative", "prompt_id": "a", "base_queue_rev": 999})
	require.Equal(t, http.StatusConflict, rec.Code)
	require.Equal(t, protocol.CodeQueueVersionConflict, eb.Code)
	require.Equal(t, "QUEUE_VERSION_CONFLICT", eb.Details["reason"])

	// Always at least 25ms conditional polling budget for async; no-op assertion keeps helper linked.
	_ = waitFor
}

func TestQueueOrderReorderMergesConcurrentNewItems(t *testing.T) {
	env := newTestEnv(t, nil)
	env.grant("ws1", "alice", tenancy.RoleEditor)
	env.sessionACL("s1", "ws1", "inherited", nil)
	qf := &queueFake{ids: []string{"a", "b", "c"}}
	qf.onMove = func(q *queueFake, promptID string, body map[string]any) {
		if len(q.moves) == 1 {
			q.ids = append(q.ids, "new1")
		}
	}
	env.fake.setHandler(qf.handler())

	rec, eb := env.request(http.MethodPost, "/api/v1/sessions/s1/agents/main/queue:order", "alice",
		map[string]any{
			"mode":               "reorder",
			"ordered_prompt_ids": []string{"c", "a", "b", "ghost"},
			"base_queue_rev":     0,
		})
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	out := mustDecode[QueueOrderData](t, eb.Data)
	require.True(t, out.Applied)
	require.Equal(t, []string{"ghost"}, out.SkippedPromptIDs)
	require.Equal(t, []string{"c", "a", "b", "new1"}, qf.snapshotIDs())
	require.Equal(t, []string{"c", "a", "b", "new1"}, queueInputIDs(out.Queue))
	require.True(t, out.MergedWithConcurrent)
	require.Equal(t, 1, out.MovedCount)
	// Reorder move sequence found the minimal single move.
	require.Equal(t, []QueueMoveOp{{PromptID: "c", BeforePromptID: "a"}}, out.Moves)
}

func TestQueueMoveAndAbortEndpoints(t *testing.T) {
	env := newTestEnv(t, nil)
	env.grant("ws1", "alice", tenancy.RoleEditor)
	env.sessionACL("s1", "ws1", "inherited", nil)
	qf := &queueFake{ids: []string{"p1", "p2", "p3"}}
	env.fake.setHandler(func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error) {
		if method == http.MethodPost && path == "/sessions/s1/agents/main/queue/p1:abort" {
			return okResp(map[string]any{"aborted": true}), nil
		}
		return qf.handler()(ctx, method, path, body)
	})

	// Move p1 to tail with empty body -> upstream body {}.
	rec, eb := env.request(http.MethodPost, "/api/v1/sessions/s1/agents/main/queue/p1:move", "alice", map[string]any{})
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	out := mustDecode[QueueOrderData](t, eb.Data)
	require.True(t, out.Applied)
	require.Equal(t, []string{"p2", "p3", "p1"}, qf.snapshotIDs())
	lastBody := qf.moveBody[len(qf.moveBody)-1]
	require.Empty(t, lastBody)
	require.Equal(t, "", out.Moves[0].BeforePromptID)

	// Move p3 before p2.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/s1/agents/main/queue/p3:move", "alice",
		map[string]any{"before_prompt_id": "p2"})
	require.Equal(t, 200, rec.Code)
	out = mustDecode[QueueOrderData](t, eb.Data)
	require.Equal(t, []string{"p3", "p2", "p1"}, qf.snapshotIDs())
	require.Equal(t, "p2", qf.moveBody[len(qf.moveBody)-1]["before_prompt_id"])

	// Abort.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/s1/agents/main/queue/p2:abort", "alice", nil)
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	ad := mustDecode[QueueAbortData](t, eb.Data)
	require.Equal(t, "p2", ad.PromptID)
	require.True(t, ad.Aborted)
	require.NotNil(t, ad.Queue)
}

func TestSteerStripsGatewayPrivateFieldsAndSingleFlight(t *testing.T) {
	env := newTestEnv(t, nil)
	env.grant("ws1", "alice", tenancy.RoleEditor)
	env.sessionACL("s1", "ws1", "inherited", nil)
	env.fake.setHandler(func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error) {
		switch {
		case method == http.MethodPost && path == "/sessions/s1/prompts::steer":
			return okResp(map[string]any{"steered": true, "prompt_ids": []string{"p1"}}), nil
		case method == http.MethodPost && path == "/sessions/s1/steer":
			return okResp(map[string]any{"prompt_id": "p1", "status": "running"}), nil
		}
		return okResp(map[string]any{}), nil
	})
	rec, eb := env.request(http.MethodPost, "/api/v1/sessions/s1/prompts:steer", "alice", map[string]any{
		"prompt_ids":      []string{"p1"},
		"agent_id":        "main",
		"mode":            "steer",
		"base_queue_rev":  42,
		"payload_source":  "consume_room",
		"client_metadata": map[string]any{"k": "v"},
	})
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	require.Equal(t, 0, eb.Code)
	call := env.fake.find(http.MethodPost, "/sessions/s1/prompts::steer")
	require.NotNil(t, call)
	_, hasMode := call.RawMap["mode"]
	_, hasRev := call.RawMap["base_queue_rev"]
	_, hasSource := call.RawMap["payload_source"]
	require.False(t, hasMode)
	require.False(t, hasRev)
	require.False(t, hasSource)
	require.Contains(t, call.RawMap, "prompt_ids")
	require.Equal(t, "main", call.RawMap["agent_id"])

	// Direct /steer path sanitizes as well.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/s1/steer", "alice", map[string]any{
		"content":        []map[string]any{{"type": "text", "text": "hi"}},
		"mode":           "x",
		"payload_source": "fixed_payload",
	})
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	directCall := env.fake.find(http.MethodPost, "/sessions/s1/steer")
	require.NotNil(t, directCall)
	_, hasMode = directCall.RawMap["mode"]
	_, hasSource = directCall.RawMap["payload_source"]
	require.False(t, hasMode)
	require.False(t, hasSource)

	// Single-flight held -> 409 42001.
	rel, ok := env.locks.TryAcquireSingleFlight("steer:s1:main", 0)
	require.True(t, ok)
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/s1/prompts:steer", "alice", map[string]any{"prompt_ids": []string{"p1"}})
	rel()
	require.Equal(t, http.StatusConflict, rec.Code)
	require.Equal(t, protocol.CodeMutationLocked, eb.Code)
	require.Equal(t, "STEER_IN_PROGRESS", eb.Details["reason"])
}
