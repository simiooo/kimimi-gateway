package sessions

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/internal/upstream"
	"github.com/simiooo/kimimi-gateway/protocol"
)

func TestContextSkillsModelsProxyWhitelist(t *testing.T) {
	env := newTestEnv(t, nil)
	env.grant("ws1", "alice", tenancy.RoleEditor)
	env.sessionACL("s1", "ws1", "inherited", nil)

	env.fake.setHandler(func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error) {
		u, _ := url.Parse(path)
		switch u.Path {
		case "/sessions/s1/context/summary":
			return okResp(map[string]any{"session_id": "s1", "agent_id": "bob", "tokens": map[string]any{"used": 1}}), nil
		case "/sessions/s1/context/items":
			return okResp(map[string]any{"items": []any{}, "total": 0}), nil
		case "/sessions/s1/context/items/item-1":
			return okResp(map[string]any{"id": "item-1", "parts": []any{}}), nil
		case "/sessions/s1/skills":
			return okResp(map[string]any{"skills": []any{}}), nil
		case "/skills":
			return okResp(map[string]any{"skills": []any{}}), nil
		case "/models":
			return okResp(map[string]any{"items": []any{}}), nil
		}
		return okResp(map[string]any{}), nil
	})

	rec, eb := env.request(http.MethodGet, "/api/v1/sessions/s1/context/summary?agent_id=bob&evil=1", "alice", nil, nil)
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	summary := mustDecode[map[string]any](t, eb.Data)
	require.Equal(t, "s1", summary["session_id"])
	call := env.fake.find(http.MethodGet, "/sessions/s1/context/summary?agent_id=bob")
	require.NotNil(t, call)

	rec, _ = env.request(http.MethodGet, "/api/v1/sessions/s1/context/items?agent_id=main&role=user&role=system&offset=1&limit=5&evil=x", "alice", nil, nil)
	require.Equal(t, 200, rec.Code)
	var itemsCall *recordedCall
	for _, c := range env.fake.snapshot() {
		if strings.HasPrefix(c.Path, "/sessions/s1/context/items?") {
			cc := c
			itemsCall = &cc
		}
	}
	require.NotNil(t, itemsCall)
	q := queryOf(itemsCall.Path)
	require.Equal(t, "main", q.Get("agent_id"))
	require.Equal(t, []string{"user", "system"}, q["role"])
	require.Equal(t, "1", q.Get("offset"))
	require.Equal(t, "5", q.Get("limit"))
	require.Empty(t, q.Get("evil"))

	rec, _ = env.request(http.MethodGet, "/api/v1/sessions/s1/context/items/item-1?agent_id=main&evil=1", "alice", nil, nil)
	require.Equal(t, 200, rec.Code)
	require.NotNil(t, env.fake.find(http.MethodGet, "/sessions/s1/context/items/item-1?agent_id=main"))

	rec, _ = env.request(http.MethodGet, "/api/v1/sessions/s1/skills", "alice", nil, nil)
	require.Equal(t, 200, rec.Code)
	require.NotNil(t, env.fake.find(http.MethodGet, "/sessions/s1/skills"))

	rec, _ = env.request(http.MethodGet, "/api/v1/skills?source=custom&scope=global&project_id=ws1&evil=1", "alice", nil, nil)
	require.Equal(t, 200, rec.Code)
	skillsCall := env.fake.find(http.MethodGet, "/skills?project_id=ws1&scope=global&source=custom")
	require.NotNil(t, skillsCall)

	rec, _ = env.request(http.MethodGet, "/api/v1/models", "alice", nil, nil)
	require.Equal(t, 200, rec.Code)
	require.NotNil(t, env.fake.find(http.MethodGet, "/models"))

	// ACL denied session context read.
	rec, eb = env.request(http.MethodGet, "/api/v1/sessions/s1/context/summary", "dave", nil, nil)
	require.Equal(t, http.StatusForbidden, rec.Code)
	require.Equal(t, 42010, eb.Code)
}

func TestListAgentTurnsProxy(t *testing.T) {
	env := newTestEnv(t, nil)
	env.grant("ws1", "alice", tenancy.RoleEditor)
	env.sessionACL("s1", "ws1", "inherited", nil)

	upstreamPage := map[string]any{
		"turns": []map[string]any{
			{"turn_id": "turn-1", "ordinal": 1},
			{"turn_id": "turn-2", "ordinal": 2},
		},
		"has_more": true,
	}
	env.fake.setHandler(func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error) {
		u, _ := url.Parse(path)
		if method == http.MethodGet && u.Path == "/sessions/s1/agents/main/turns" {
			return okResp(upstreamPage), nil
		}
		return okResp(map[string]any{}), nil
	})

	rec, eb := env.request(http.MethodGet, "/api/v1/sessions/s1/agents/main/turns?page_size=50&before_ordinal=120&evil=1", "alice", nil, nil)
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	require.Equal(t, 0, eb.Code)
	var turnsCall *recordedCall
	for _, c := range env.fake.snapshot() {
		if c.Method == http.MethodGet && strings.HasPrefix(c.Path, "/sessions/s1/agents/main/turns?") {
			cc := c
			turnsCall = &cc
		}
	}
	require.NotNil(t, turnsCall)
	u, err := url.Parse(turnsCall.Path)
	require.NoError(t, err)
	require.Equal(t, "/sessions/s1/agents/main/turns", u.Path)
	q := u.Query()
	require.Equal(t, "50", q.Get("page_size"))
	require.Equal(t, "120", q.Get("before_ordinal"))
	require.Empty(t, q.Get("evil"))
	wantData, err := json.Marshal(upstreamPage)
	require.NoError(t, err)
	require.JSONEq(t, string(wantData), string(eb.Data))

	// Non-member without read access is rejected before calling upstream.
	rec, eb = env.request(http.MethodGet, "/api/v1/sessions/s1/agents/main/turns?page_size=50", "dave", nil, nil)
	require.Equal(t, http.StatusForbidden, rec.Code)
	require.Equal(t, 42010, eb.Code)
	require.Nil(t, env.fake.find(http.MethodGet, "/sessions/s1/agents/main/turns?page_size=50"))

	// Unauthenticated request returns 401.
	rec, eb = env.request(http.MethodGet, "/api/v1/sessions/s1/agents/main/turns", "", nil, nil)
	require.Equal(t, http.StatusUnauthorized, rec.Code)
	require.Equal(t, 40101, eb.Code)
}

func TestFileHistoryProxy(t *testing.T) {
	env := newTestEnv(t, nil)
	env.grant("ws1", "alice", tenancy.RoleEditor)
	env.sessionACL("s1", "ws1", "inherited", nil)

	upstreamChanges := map[string]any{
		"changes": []map[string]any{
			{"path": "a.txt", "status": "modified", "additions": 12, "deletions": 3, "binary": false},
			{"path": "b.bin", "status": "added", "additions": 0, "deletions": 0, "binary": true, "oversize": true},
		},
		"recorded": true,
	}
	upstreamContent := map[string]any{
		"content": map[string]any{"version": 3, "content": "hello", "binary": false},
	}
	upstreamNullContent := map[string]any{"content": nil}

	env.fake.setHandler(func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error) {
		u, _ := url.Parse(path)
		if method == http.MethodGet {
			switch u.Path {
			case "/sessions/s1/file-history/changes":
				return okResp(upstreamChanges), nil
			case "/sessions/s1/file-history/content":
				if u.Query().Get("phase") == "end" {
					return okResp(upstreamContent), nil
				}
				return okResp(upstreamNullContent), nil
			}
		}
		return okResp(map[string]any{}), nil
	})

	// Invalid inputs must fail before any upstream call.
	for _, reqPath := range []string{
		"/api/v1/sessions/s1/file-history/changes",
		"/api/v1/sessions/s1/file-history/changes?turn_number=",
		"/api/v1/sessions/s1/file-history/changes?turn_number=-1",
		"/api/v1/sessions/s1/file-history/changes?turn_number=abc",
		"/api/v1/sessions/s1/file-history/content?turn_number=3",
		"/api/v1/sessions/s1/file-history/content?turn_number=3&path=%20%20",
		"/api/v1/sessions/s1/file-history/content?turn_number=3&path=foo&phase=middle",
		"/api/v1/sessions/s1/file-history/content?turn_number=-1&path=foo",
		"/api/v1/sessions/s1/file-history/content?path=foo",
	} {
		rec, eb := env.request(http.MethodGet, reqPath, "alice", nil, nil)
		require.Equalf(t, http.StatusBadRequest, rec.Code, "path=%s body=%s", reqPath, rec.Body.String())
		require.Equalf(t, 40001, eb.Code, "path=%s", reqPath)
	}
	require.Empty(t, env.fake.snapshot())

	rec, eb := env.request(http.MethodGet, "/api/v1/sessions/s1/file-history/changes?turn_number=2&evil=1", "alice", nil, nil)
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	require.Equal(t, 0, eb.Code)
	calls := env.fake.snapshot()
	require.Len(t, calls, 1)
	require.Equal(t, http.MethodGet, calls[0].Method)
	require.Equal(t, "/sessions/s1/file-history/changes?turn_number=2", calls[0].Path)
	wantChanges, err := json.Marshal(upstreamChanges)
	require.NoError(t, err)
	require.JSONEq(t, string(wantChanges), string(eb.Data))

	contentPath := "中文 文件.txt"
	contentQuery := url.Values{
		"turn_number": {"3"},
		"path":        {contentPath},
		"phase":       {"end"},
		"evil":        {"1"},
	}.Encode()
	rec, eb = env.request(http.MethodGet, "/api/v1/sessions/s1/file-history/content?"+contentQuery, "alice", nil, nil)
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	calls = env.fake.snapshot()
	require.Len(t, calls, 2)
	wantContentQuery := url.Values{
		"turn_number": {"3"},
		"path":        {contentPath},
		"phase":       {"end"},
	}.Encode()
	require.Equal(t, "/sessions/s1/file-history/content?"+wantContentQuery, calls[1].Path)
	u, err := url.Parse(calls[1].Path)
	require.NoError(t, err)
	require.Equal(t, contentPath, u.Query().Get("path"))
	require.Empty(t, u.Query().Get("evil"))
	wantContent, err := json.Marshal(upstreamContent)
	require.NoError(t, err)
	require.JSONEq(t, string(wantContent), string(eb.Data))

	// Empty phase is omitted from the upstream query; null content passes through.
	rec, eb = env.request(http.MethodGet, "/api/v1/sessions/s1/file-history/content?turn_number=0&path=foo&phase=", "alice", nil, nil)
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	calls = env.fake.snapshot()
	require.Len(t, calls, 3)
	require.Equal(t, "/sessions/s1/file-history/content?path=foo&turn_number=0", calls[2].Path)
	require.JSONEq(t, `{"content":null}`, string(eb.Data))

	// Non-member without read access is rejected before calling upstream.
	before := len(env.fake.snapshot())
	rec, eb = env.request(http.MethodGet, "/api/v1/sessions/s1/file-history/changes?turn_number=2", "dave", nil, nil)
	require.Equal(t, http.StatusForbidden, rec.Code)
	require.Equal(t, 42010, eb.Code)
	rec, eb = env.request(http.MethodGet, "/api/v1/sessions/s1/file-history/content?turn_number=2&path=foo", "dave", nil, nil)
	require.Equal(t, http.StatusForbidden, rec.Code)
	require.Equal(t, 42010, eb.Code)
	require.Len(t, env.fake.snapshot(), before)

	// Unauthenticated requests return 401 without calling upstream.
	rec, eb = env.request(http.MethodGet, "/api/v1/sessions/s1/file-history/changes?turn_number=2", "", nil, nil)
	require.Equal(t, http.StatusUnauthorized, rec.Code)
	require.Equal(t, 40101, eb.Code)
	rec, eb = env.request(http.MethodGet, "/api/v1/sessions/s1/file-history/content?turn_number=2&path=foo", "", nil, nil)
	require.Equal(t, http.StatusUnauthorized, rec.Code)
	require.Equal(t, 40101, eb.Code)
	require.Len(t, env.fake.snapshot(), before)
}

func TestExportFallbackAndPreparingRejected(t *testing.T) {
	env := newTestEnv(t, nil)
	env.grant("ws1", "alice", tenancy.RoleEditor)
	env.sessionACL("s1", "ws1", "inherited", nil)
	zipBytes := []byte("PK\x03\x04ZIPDATA")
	env.fake.setHandler(func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error) {
		if method == http.MethodPost && path == "/sessions/s1/export" {
			hdr := http.Header{}
			hdr.Set("Content-Type", "application/zip")
			hdr.Set("Content-Disposition", `attachment; filename="kimi-session-s1.zip"`)
			return &upstream.UpstreamResponse{HTTPStatus: 200, Code: 0, RawBody: zipBytes, Header: hdr}, nil
		}
		return okResp(map[string]any{}), nil
	})
	rec, _ := env.request(http.MethodGet, "/api/v1/sessions/s1/export", "alice", nil, nil)
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	require.Equal(t, "application/zip", rec.Header().Get("Content-Type"))
	require.Equal(t, `attachment; filename="kimi-session-s1.zip"`, rec.Header().Get("Content-Disposition"))
	require.Equal(t, zipBytes, rec.Body.Bytes())
	require.Equal(t, 1, env.fake.count(http.MethodPost, "/sessions/s1/export"))

	// preparing_fork rejects export with 409.
	require.NoError(t, env.svc.setPreparingFork(context.Background(), "s1", true, env.svc.nowMs()+60000, env.svc.nowMs()))
	rec, eb := env.request(http.MethodGet, "/api/v1/sessions/s1/export", "alice", nil, nil)
	require.Equal(t, http.StatusConflict, rec.Code)
	require.Equal(t, protocol.CodeMutationLocked, eb.Code)
	require.Equal(t, "SESSION_PREPARING_FORK", eb.Details["reason"])
	require.Equal(t, 1, env.fake.count(http.MethodPost, "/sessions/s1/export"))
	require.NoError(t, env.svc.setPreparingFork(context.Background(), "s1", false, 0, env.svc.nowMs()))

	// archived rejects export with 409.
	require.NoError(t, env.svc.setArchivedByGateway(context.Background(), "s1", true, env.svc.nowMs()))
	rec, eb = env.request(http.MethodGet, "/api/v1/sessions/s1/export", "alice", nil, nil)
	require.Equal(t, http.StatusConflict, rec.Code)
	require.Equal(t, "SESSION_ARCHIVED", eb.Details["reason"])
	require.NoError(t, env.svc.setArchivedByGateway(context.Background(), "s1", false, env.svc.nowMs()))

	// Viewer cannot export.
	rec, eb = env.request(http.MethodGet, "/api/v1/sessions/s1/export", "dave", nil, nil)
	require.Equal(t, http.StatusForbidden, rec.Code)
}

func TestExportRawStreamingProxiesTokenAndHeaders(t *testing.T) {
	var gotAuth, gotMethod, gotPath, gotBody string
	rawSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotMethod = r.Method
		gotPath = r.URL.Path
		raw, _ := io.ReadAll(r.Body)
		gotBody = string(raw)
		w.Header().Set("Content-Type", "application/zip")
		w.Header().Set("Content-Disposition", `attachment; filename="kimi-session-s1.zip"`)
		_, _ = w.Write([]byte("STREAMZIP"))
	}))
	defer rawSrv.Close()

	env := newTestEnv(t, func(cfg *Config) {
		cfg.RawExport = &RawUpstream{
			BaseURL:    rawSrv.URL,
			HTTPClient: rawSrv.Client(),
			TokenSource: func(ctx context.Context) (string, error) {
				return "tok-secret-123", nil
			},
		}
	})
	env.grant("ws1", "alice", tenancy.RoleEditor)
	env.sessionACL("s1", "ws1", "inherited", nil)

	rec, _ := env.request(http.MethodGet, "/api/v1/sessions/s1/export", "alice", nil, nil)
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	require.Equal(t, "STREAMZIP", rec.Body.String())
	require.Equal(t, "application/zip", rec.Header().Get("Content-Type"))
	require.Equal(t, "Bearer tok-secret-123", gotAuth)
	require.Equal(t, http.MethodPost, gotMethod)
	require.Equal(t, "/api/v1/sessions/s1/export", gotPath)
	require.Equal(t, "{}", gotBody)
	require.NotContains(t, rec.Body.String(), "tok-secret-123")
}

func TestExportRawStreamingErrorEnvelope(t *testing.T) {
	rawSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"code":40401,"msg":"session does not exist","request_id":"r1"}`))
	}))
	defer rawSrv.Close()
	env := newTestEnv(t, func(cfg *Config) {
		cfg.RawExport = &RawUpstream{
			BaseURL:    rawSrv.URL,
			HTTPClient: rawSrv.Client(),
			TokenSource: func(ctx context.Context) (string, error) {
				return "tok", nil
			},
		}
	})
	env.grant("ws1", "alice", tenancy.RoleEditor)
	env.sessionACL("s1", "ws1", "inherited", nil)
	rec, eb := env.request(http.MethodGet, "/api/v1/sessions/s1/export", "alice", nil, nil)
	require.Equal(t, http.StatusNotFound, rec.Code)
	require.Equal(t, 40401, eb.Code)
}

func TestServiceCloseCancelsBackgroundCreate(t *testing.T) {
	env := newTestEnv(t, func(cfg *Config) {
		cfg.CreateSyncWait = 50 * time.Millisecond
	})
	env.grant("ws1", "alice", tenancy.RoleEditor)
	started := make(chan struct{}, 1)
	env.fake.setHandler(func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error) {
		if method == http.MethodPost && path == "/sessions" {
			started <- struct{}{}
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return okResp(map[string]any{}), nil
	})
	rec, eb := env.request(http.MethodPost, "/api/v1/sessions", "alice",
		map[string]any{"draft_ulid": "draft-close", "workspace_id": "ws1"},
		map[string]string{"Idempotency-Key": "idem-close"})
	<-started
	require.Equal(t, http.StatusAccepted, rec.Code)
	require.Equal(t, 0, eb.Code)
	done := make(chan struct{})
	go func() {
		env.svc.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Service.Close did not cancel background create goroutine")
	}
	// The row remains creating for restart/resume rather than being marked failed.
	row, ok, err := env.svc.getDraftBindingByDraft(context.Background(), "alice", "draft-close")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, "creating", row.State)
}
