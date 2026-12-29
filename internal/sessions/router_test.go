package sessions

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/require"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/internal/upstream"
)

func TestQueueMovesForReorder(t *testing.T) {
	t.Run("already ordered yields no moves", func(t *testing.T) {
		moves := QueueMovesForReorder([]string{"a", "b", "c"}, []string{"a", "b", "c"})
		require.Len(t, moves, 0)
	})
	t.Run("single move to head", func(t *testing.T) {
		moves := QueueMovesForReorder([]string{"a", "b", "c"}, []string{"c", "a", "b"})
		require.Len(t, moves, 1)
		require.Equal(t, []QueueMoveOp{{PromptID: "c", BeforePromptID: "a"}}, moves)
	})
	t.Run("single move to tail omits before_prompt_id", func(t *testing.T) {
		moves := QueueMovesForReorder([]string{"a", "b", "c"}, []string{"a", "c", "b"})
		require.Equal(t, []QueueMoveOp{{PromptID: "b", BeforePromptID: ""}}, moves)
	})
	t.Run("minimum moves equals n minus LCS", func(t *testing.T) {
		cases := []struct {
			current, target []string
		}{
			{[]string{"a", "b", "c", "d"}, []string{"d", "a", "b", "c"}},
			{[]string{"a", "b", "c", "d"}, []string{"b", "d", "a", "c"}},
			{[]string{"x", "k1", "y", "k2"}, []string{"k1", "k2", "x", "y"}},
			{[]string{"1", "2", "3", "4", "5"}, []string{"5", "4", "3", "2", "1"}},
		}
		for _, c := range cases {
			moves := QueueMovesForReorder(c.current, c.target)
			lcs := LCSLength(c.current, c.target)
			require.Equalf(t, len(c.current)-lcs, len(moves), "current=%v target=%v moves=%v", c.current, c.target, moves)
			require.Equal(t, c.target, simulateMoves(c.current, moves), "moves=%v", moves)
		}
	})
	t.Run("concurrent additions stay at tail", func(t *testing.T) {
		current := []string{"a", "b", "new1", "c", "new2"}
		target := []string{"c", "a", "b", "new1", "new2"}
		moves := QueueMovesForReorder(current, target)
		require.Equal(t, target, simulateMoves(current, moves))
		require.LessOrEqual(t, len(moves), 2)
	})
}

func simulateMoves(current []string, moves []QueueMoveOp) []string {
	list := append([]string(nil), current...)
	for _, mv := range moves {
		idx := indexOf(list, mv.PromptID)
		if idx < 0 {
			continue
		}
		list = append(list[:idx], list[idx+1:]...)
		if mv.BeforePromptID == "" {
			list = append(list, mv.PromptID)
			continue
		}
		b := indexOf(list, mv.BeforePromptID)
		if b < 0 {
			list = append(list, mv.PromptID)
			continue
		}
		list = append(list[:b], append([]string{mv.PromptID}, list[b:]...)...)
	}
	return list
}

func TestChiColonRouteParametersAreClean(t *testing.T) {
	r := chi.NewRouter()
	var gotSid, gotAid, gotPrompt string
	r.Post("/sessions/{sid}:archive", func(w http.ResponseWriter, req *http.Request) {
		gotSid = chi.URLParam(req, "sid")
		w.WriteHeader(204)
	})
	r.Post("/sessions/{sid}:fork", func(w http.ResponseWriter, req *http.Request) {
		gotSid = chi.URLParam(req, "sid")
		w.WriteHeader(204)
	})
	r.Post("/sessions/{sid}/agents/{aid}:close", func(w http.ResponseWriter, req *http.Request) {
		gotSid, gotAid = chi.URLParam(req, "sid"), chi.URLParam(req, "aid")
		w.WriteHeader(204)
	})
	r.Post("/sessions/{sid}/prompts:steer", func(w http.ResponseWriter, req *http.Request) {
		gotSid = chi.URLParam(req, "sid")
		w.WriteHeader(204)
	})
	r.Post("/sessions/{sid}/agents/{aid}/queue:order", func(w http.ResponseWriter, req *http.Request) {
		gotSid, gotAid = chi.URLParam(req, "sid"), chi.URLParam(req, "aid")
		w.WriteHeader(204)
	})
	r.Post("/sessions/{sid}/agents/{aid}/queue/{prompt_id}:move", func(w http.ResponseWriter, req *http.Request) {
		gotSid, gotAid, gotPrompt = chi.URLParam(req, "sid"), chi.URLParam(req, "aid"), chi.URLParam(req, "prompt_id")
		w.WriteHeader(204)
	})
	for _, c := range []struct {
		path string
		want string
	}{
		{"/sessions/s1:archive", "s1"},
		{"/sessions/s2:fork", "s2"},
		{"/sessions/s3/agents/a1:close", "s3"},
		{"/sessions/s4/prompts:steer", "s4"},
		{"/sessions/s5/agents/a2/queue:order", "s5"},
		{"/sessions/s6/agents/a3/queue/p1:move", "s6"},
	} {
		gotSid, gotAid, gotPrompt = "", "", ""
		req := httptest.NewRequest("POST", c.path, nil)
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		require.Equalf(t, 204, rec.Code, "path %s", c.path)
		require.Equalf(t, c.want, gotSid, "path %s sid", c.path)
		if c.path == "/sessions/s3/agents/a1:close" {
			require.Equal(t, "a1", gotAid)
		}
		if c.path == "/sessions/s5/agents/a2/queue:order" {
			require.Equal(t, "a2", gotAid)
		}
		if c.path == "/sessions/s6/agents/a3/queue/p1:move" {
			require.Equal(t, "a3", gotAid)
			require.Equal(t, "p1", gotPrompt)
		}
	}
}

func TestHandlerColonRoutesReachHandlersAndUpstreamPaths(t *testing.T) {
	env := newTestEnv(t, nil)
	env.grant("ws1", "alice", tenancy.RoleEditor)
	env.sessionACL("s1", "ws1", "inherited", nil)
	env.fake.setHandler(func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error) {
		switch {
		case method == http.MethodGet && path == "/sessions/s1/agents/a1/prompts":
			return okResp(map[string]any{"active": nil, "queued": []any{
				map[string]any{"prompt_id": "p1", "user_message_id": "m1", "content": []any{}},
			}}), nil
		case method == http.MethodGet && path == "/sessions/s1/prompts":
			return okResp(map[string]any{"active": nil, "queued": []any{
				map[string]any{"prompt_id": "p1", "user_message_id": "m1", "content": []any{}},
			}}), nil
		case method == http.MethodGet && path == "/sessions/s1":
			return okResp(map[string]any{"id": "s1", "workspace_id": "ws1", "title": "S1"}), nil
		case method == http.MethodPost && path == "/sessions/s1:archive":
			return okResp(map[string]any{"archived": true}), nil
		case method == http.MethodPost && path == "/sessions/s1:fork":
			return okResp(map[string]any{"id": "s2", "workspace_id": "ws1"}), nil
		case method == http.MethodPost && path == "/sessions/s1:compact":
			return okResp(map[string]any{"accepted_as": "compact", "prompt_id": "cp1"}), nil
		case method == http.MethodPost && path == "/sessions/s1:btw":
			return okResp(map[string]any{"agent_id": "a2"}), nil
		case method == http.MethodPost && path == "/sessions/s1/agents/a1:close":
			return okResp(map[string]any{"closed": true}), nil
		case method == http.MethodPost && path == "/sessions/s1/prompts::steer":
			return okResp(map[string]any{"steered": true, "prompt_ids": []string{"p1"}}), nil
		case method == http.MethodPost && path == "/sessions/s1/agents/a1/queue/p1:move":
			return okResp(map[string]any{}), nil
		case method == http.MethodPost && path == "/sessions/s1/agents/a1/queue/p1:abort":
			return okResp(map[string]any{"aborted": true}), nil
		case method == http.MethodPost && path == "/sessions/s1/agents/a1/queue/p1/move":
			return okResp(map[string]any{}), nil
		default:
			return okResp(map[string]any{}), nil
		}
	})

	// Archive parses sid without ":archive" suffix.
	rec, envBody := env.request(http.MethodPost, "/api/v1/sessions/s1:archive", "alice", nil, nil)
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	require.Equal(t, 0, envBody.Code)
	require.NotNil(t, env.fake.find(http.MethodPost, "/sessions/s1:archive"), "archive upstream path")

	// Fork parses sid cleanly.
	rec, envBody = env.request(http.MethodPost, "/api/v1/sessions/s1:fork", "alice", map[string]any{"mode": "clone"}, map[string]string{"Idempotency-Key": "fk-route"})
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	require.Equal(t, 0, envBody.Code)
	require.NotNil(t, env.fake.find(http.MethodPost, "/sessions/s1:fork"))

	// compact
	rec, envBody = env.request(http.MethodPost, "/api/v1/sessions/s1:compact", "alice", map[string]any{"prompt_id": "cp1"}, nil)
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	require.Equal(t, 0, envBody.Code)
	require.NotNil(t, env.fake.find(http.MethodPost, "/sessions/s1:compact"))

	// btw
	rec, envBody = env.request(http.MethodPost, "/api/v1/sessions/s1:btw", "alice", map[string]any{"client_request_id": "c1"}, nil)
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	require.Equal(t, 0, envBody.Code)
	require.NotNil(t, env.fake.find(http.MethodPost, "/sessions/s1:btw"))

	// prompts:steer
	rec, envBody = env.request(http.MethodPost, "/api/v1/sessions/s1/prompts:steer", "alice", map[string]any{"prompt_ids": []string{"p1"}}, nil)
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	require.Equal(t, 0, envBody.Code)
	require.NotNil(t, env.fake.find(http.MethodPost, "/sessions/s1/prompts::steer"))

	// queue:order parses aid cleanly.
	rec, envBody = env.request(http.MethodPost, "/api/v1/sessions/s1/agents/a1/queue:order", "alice",
		map[string]any{"mode": "relative", "prompt_id": "p1", "base_queue_rev": 0}, nil)
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	require.Equal(t, 0, envBody.Code)
	require.Nil(t, env.fake.find(http.MethodPost, "/sessions/s1/agents/a1/queue:order"))

	// queue move and abort parse prompt_id cleanly.
	rec, envBody = env.request(http.MethodPost, "/api/v1/sessions/s1/agents/a1/queue/p1:move", "alice", map[string]any{}, nil)
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	require.Equal(t, 0, envBody.Code)
	require.NotNil(t, env.fake.find(http.MethodPost, "/sessions/s1/agents/a1/queue/p1:move"))

	rec, envBody = env.request(http.MethodPost, "/api/v1/sessions/s1/agents/a1/queue/p1:abort", "alice", nil, nil)
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	require.Equal(t, 0, envBody.Code)
	require.NotNil(t, env.fake.find(http.MethodPost, "/sessions/s1/agents/a1/queue/p1:abort"))

	// agent close
	rec, envBody = env.request(http.MethodPost, "/api/v1/sessions/s1/agents/a1:close", "alice", nil, nil)
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	require.Equal(t, 0, envBody.Code)
	require.NotNil(t, env.fake.find(http.MethodPost, "/sessions/s1/agents/a1:close"))
}

func TestHandlerRouteContractPathsExistInOpenAPI(t *testing.T) {
	rawBytes, err := os.ReadFile("../../protocol/openapi.yaml")
	require.NoError(t, err)
	raw := string(rawBytes)
	for _, p := range []string{
		"'/api/v1/sessions'",
		"'/api/v1/sessions/{session_id}'",
		"'/api/v1/sessions/{session_id}/profile'",
		"'/api/v1/sessions/{sid}/acl'",
		"'/api/v1/sessions/{sid}:markRead'",
		"'/api/v1/sessions/{sid}:archive'",
		"'/api/v1/sessions/{sid}:restore'",
		"'/api/v1/sessions/{sid}:delete'",
		"'/api/v1/sessions/{sid}:compact'",
		"'/api/v1/sessions/{sid}:undo'",
		"'/api/v1/sessions/{sid}:takeover'",
		"'/api/v1/sessions/{sid}:btw'",
		"'/api/v1/sessions/{sid}/agents/{aid}:close'",
		"'/api/v1/sessions/{sid}:fork'",
		"'/api/v1/sessions/{sid}/agents/{aid}/queue:order'",
		"'/api/v1/sessions/{sid}/agents/{aid}/queue/{prompt_id}:abort'",
		"'/api/v1/sessions/{sid}/agents/{aid}/queue/{prompt_id}:move'",
	} {
		require.Contains(t, raw, p)
	}
}

func TestHandlerAuthRequired(t *testing.T) {
	env := newTestEnv(t, nil)
	rec, body := env.request(http.MethodGet, "/api/v1/sessions", "", nil, nil)
	require.Equal(t, http.StatusUnauthorized, rec.Code)
	require.Equal(t, 40101, body.Code)
}

func TestQueryFilterWhitelists(t *testing.T) {
	in := url.Values{"agent_id": {"main"}, "role": {"system", "user"}, "evil": {"x"}}
	out := filterQuery(in, "agent_id", "role", "offset", "limit")
	require.Equal(t, []string{"main"}, out["agent_id"])
	require.Equal(t, []string{"system", "user"}, out["role"])
	require.Empty(t, out["evil"])
}
