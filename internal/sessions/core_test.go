package sessions

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/internal/upstream"
	"github.com/simiooo/kimimi-gateway/protocol"
)

func queryOf(path string) url.Values {
	u, err := url.Parse(path)
	if err != nil {
		return url.Values{}
	}
	return u.Query()
}

func TestListSessionsVisibilityAndACLMapping(t *testing.T) {
	env := newTestEnv(t, nil)
	env.grant("ws1", "alice", tenancy.RoleEditor)
	env.grant("ws2", "bob", tenancy.RoleOwner)
	// ws3 is unclaimed.

	sessions := map[string]map[string]any{
		"s1": {"id": "s1", "workspace_id": "ws1", "title": "One", "activity": "idle", "updated_at": "2026-01-01T00:00:00Z"},
		"s2": {"id": "s2", "workspace_id": "ws2", "title": "Two", "activity": "turn", "updated_at": "2026-01-02T00:00:00Z"},
		"s3": {"id": "s3", "workspace_id": "ws3", "title": "Three", "activity": "idle", "updated_at": "2026-01-03T00:00:00Z"},
	}
	env.fake.setHandler(func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error) {
		if method == http.MethodGet && path == "/workspaces" {
			return okResp(map[string]any{"items": []map[string]any{
				{"id": "ws1"}, {"id": "ws2"}, {"id": "ws3"},
			}}), nil
		}
		if method == http.MethodGet && strings.HasPrefix(path, "/sessions") {
			q := queryOf(path)
			ws := q.Get("workspace_id")
			items := []map[string]any{}
			for _, s := range sessions {
				if ws == "" || s["workspace_id"] == ws {
					items = append(items, s)
				}
			}
			return okResp(map[string]any{"items": items, "total": len(items), "has_more": false}), nil
		}
		return okResp(map[string]any{}), nil
	})

	// Non-admin without workspace_id: intersects visible workspaces, only ws1 queried.
	rec, envBody := env.request(http.MethodGet, "/api/v1/sessions", "alice", nil, nil)
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	require.Equal(t, 0, envBody.Code)
	list := mustDecode[SessionList](t, envBody.Data)
	require.Len(t, list.Items, 1)
	require.Equal(t, "s1", list.Items[0]["id"])
	require.Equal(t, "editor", list.Items[0]["my_role"])
	require.Equal(t, "inherited", list.Items[0]["visibility"])
	require.Equal(t, false, list.Items[0]["busy"])

	// No unfiltered /sessions query was issued for the non-admin.
	for _, c := range env.fake.snapshot() {
		if c.Method == http.MethodGet && c.Path == "/sessions" {
			t.Fatalf("non-admin must not issue unfiltered upstream list call")
		}
	}
	// Workspace mapping was upserted for s1, but not for invisible s2/s3.
	row, err := env.svc.getSessionACLRow(context.Background(), "s1")
	require.NoError(t, err)
	require.True(t, row.Found)
	require.Equal(t, "ws1", row.WorkspaceID)
	require.Equal(t, "inherited", row.Mode)
	row2, err := env.svc.getSessionACLRow(context.Background(), "s2")
	require.NoError(t, err)
	require.False(t, row2.Found)

	// Non-admin requesting an invisible workspace: empty page, no upstream list call.
	before := len(env.fake.snapshot())
	rec, envBody = env.request(http.MethodGet, "/api/v1/sessions?workspace_id=ws2", "alice", nil, nil)
	require.Equal(t, 200, rec.Code)
	list = mustDecode[SessionList](t, envBody.Data)
	require.Empty(t, list.Items)
	require.Equal(t, before, len(env.fake.snapshot()))

	// Admin sees unclaimed sessions too and records the workspace mapping.
	rec, envBody = env.request(http.MethodGet, "/api/v1/sessions", "admin", nil, nil)
	require.Equal(t, 200, rec.Code)
	list = mustDecode[SessionList](t, envBody.Data)
	require.Len(t, list.Items, 3)
	row3, err := env.svc.getSessionACLRow(context.Background(), "s3")
	require.NoError(t, err)
	require.True(t, row3.Found)
	require.Equal(t, "ws3", row3.WorkspaceID)

	// Existing custom ACL mode is preserved by list sync.
	env.sessionACL("s1", "ws1", "members", map[string]tenancy.Role{"alice": tenancy.RoleEditor})
	rec, envBody = env.request(http.MethodGet, "/api/v1/sessions?workspace_id=ws1", "alice", nil, nil)
	require.Equal(t, 200, rec.Code)
	list = mustDecode[SessionList](t, envBody.Data)
	require.Len(t, list.Items, 1)
	require.Equal(t, "members", list.Items[0]["visibility"])
	row, err = env.svc.getSessionACLRow(context.Background(), "s1")
	require.NoError(t, err)
	require.Equal(t, "members", row.Mode)
}

func TestGetSessionACLAndUnclaimedDenied(t *testing.T) {
	env := newTestEnv(t, nil)
	env.grant("ws1", "alice", tenancy.RoleEditor)
	env.grant("ws1", "bob", tenancy.RoleViewer)
	env.grant("ws1", "carol", tenancy.RoleOwner)

	env.fake.setHandler(func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error) {
		switch {
		case method == http.MethodGet && path == "/sessions/s1":
			return okResp(map[string]any{"id": "s1", "workspace_id": "ws1", "title": "One", "activity": "background"}), nil
		case method == http.MethodGet && path == "/sessions/s3":
			return okResp(map[string]any{"id": "s3", "workspace_id": "ws-unclaimed", "title": "Unclaimed"}), nil
		}
		return okResp(map[string]any{}), nil
	})

	// Existing inherited mapping.
	env.sessionACL("s1", "ws1", "inherited", nil)
	rec, envBody := env.request(http.MethodGet, "/api/v1/sessions/s1", "alice", nil, nil)
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	require.Equal(t, 0, envBody.Code)
	sess := mustDecode[map[string]any](t, envBody.Data)
	require.Equal(t, "s1", sess["id"])
	require.Equal(t, "editor", sess["my_role"])
	require.Equal(t, true, sess["busy"])
	require.Equal(t, "inherited", sess["visibility"])

	// Viewer can read.
	rec, envBody = env.request(http.MethodGet, "/api/v1/sessions/s1", "bob", nil, nil)
	require.Equal(t, 200, rec.Code)
	sess = mustDecode[map[string]any](t, envBody.Data)
	require.Equal(t, "viewer", sess["my_role"])

	// Outsider denied (mapping exists, project denied).
	rec, envBody = env.request(http.MethodGet, "/api/v1/sessions/s1", "dave", nil, nil)
	require.Equal(t, http.StatusForbidden, rec.Code)
	require.Equal(t, protocol.CodeTenantForbidden, envBody.Code)

	// Unclaimed workspace: non-admin 403, mapping still recorded.
	rec, envBody = env.request(http.MethodGet, "/api/v1/sessions/s3", "alice", nil, nil)
	require.Equal(t, http.StatusForbidden, rec.Code)
	require.Equal(t, protocol.CodeTenantForbidden, envBody.Code)
	row, err := env.svc.getSessionACLRow(context.Background(), "s3")
	require.NoError(t, err)
	require.True(t, row.Found)
	require.Equal(t, "ws-unclaimed", row.WorkspaceID)

	// Admin bypasses ACL for unclaimed session.
	rec, envBody = env.request(http.MethodGet, "/api/v1/sessions/s3", "admin", nil, nil)
	require.Equal(t, 200, rec.Code)
	sess = mustDecode[map[string]any](t, envBody.Data)
	require.Equal(t, "admin", sess["my_role"])

	// Members-mode session denies non-member project editor, allows members.
	env.sessionACL("s1", "ws1", "members", map[string]tenancy.Role{"bob": tenancy.RoleViewer})
	rec, envBody = env.request(http.MethodGet, "/api/v1/sessions/s1", "alice", nil, nil)
	require.Equal(t, http.StatusForbidden, rec.Code)
	require.Equal(t, protocol.CodeTenantForbidden, envBody.Code)
	rec, envBody = env.request(http.MethodGet, "/api/v1/sessions/s1", "bob", nil, nil)
	require.Equal(t, 200, rec.Code)
	sess = mustDecode[map[string]any](t, envBody.Data)
	require.Equal(t, "viewer", sess["my_role"])
	require.Equal(t, "members", sess["visibility"])
}

func TestCreateSessionIdempotentConcurrency(t *testing.T) {
	env := newTestEnv(t, nil)
	env.grant("ws1", "alice", tenancy.RoleEditor)
	env.grant("ws1", "bob", tenancy.RoleEditor)

	release := make(chan struct{})
	started := make(chan struct{}, 32)
	var calls int32
	env.fake.setHandler(func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error) {
		if method == http.MethodPost && path == "/sessions" {
			n := atomic.AddInt32(&calls, 1)
			started <- struct{}{}
			<-release
			return okResp(map[string]any{
				"id":           "sess-" + string(rune('0'+n)),
				"workspace_id": "ws1",
				"title":        "Created",
			}), nil
		}
		return okResp(map[string]any{}), nil
	})

	const workers = 20
	var wg sync.WaitGroup
	results := make([]envelopeBody, workers)
	codes := make([]int, workers)
	entered := make(chan struct{}, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			entered <- struct{}{}
			rec, eb := env.request(http.MethodPost, "/api/v1/sessions", "alice",
				map[string]any{"draft_ulid": "draft-shared", "workspace_id": "ws1", "title": "Created"},
				map[string]string{"Idempotency-Key": "idem-shared"})
			codes[idx] = rec.Code
			results[idx] = eb
		}(i)
	}
	for i := 0; i < workers; i++ {
		<-entered
	}
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("upstream create did not start")
	}
	// Wait until the DB claim is visible, then release the upstream call.
	waitFor(t, 2*time.Second, func() bool {
		row, ok, err := env.svc.getDraftBindingByDraft(context.Background(), "alice", "draft-shared")
		return err == nil && ok && row.State == "creating"
	})
	close(release)
	wg.Wait()

	require.Equal(t, int32(1), atomic.LoadInt32(&calls), "exactly one upstream create")
	require.Equal(t, 1, env.fake.count(http.MethodPost, "/sessions"))
	for i := 0; i < workers; i++ {
		require.Equalf(t, 200, codes[i], "worker %d", i)
		require.Equal(t, 0, results[i].Code)
		data := mustDecode[CreateSessionData](t, results[i].Data)
		require.Equal(t, "created", data.State)
		require.Equal(t, "draft-shared", data.DraftULID)
		require.Equal(t, "sess-1", data.SessionID)
	}
	call := env.fake.find(http.MethodPost, "/sessions")
	require.NotNil(t, call)
	_, leaked := call.RawMap["draft_ulid"]
	require.False(t, leaked, "draft_ulid must not be forwarded upstream")
	row, err := env.svc.getSessionACLRow(context.Background(), "sess-1")
	require.NoError(t, err)
	require.True(t, row.Found)
	require.Equal(t, "ws1", row.WorkspaceID)

	// Replay after ready does not call upstream again.
	rec, eb := env.request(http.MethodPost, "/api/v1/sessions", "alice",
		map[string]any{"draft_ulid": "draft-shared", "workspace_id": "ws1", "title": "Created"},
		map[string]string{"Idempotency-Key": "idem-shared"})
	require.Equal(t, 200, rec.Code)
	data := mustDecode[CreateSessionData](t, eb.Data)
	require.Equal(t, "sess-1", data.SessionID)
	require.Equal(t, 1, env.fake.count(http.MethodPost, "/sessions"))

	// Cross-user same draft_ulid is isolated.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions", "bob",
		map[string]any{"draft_ulid": "draft-shared", "workspace_id": "ws1", "title": "Bob"},
		map[string]string{"Idempotency-Key": "idem-bob"})
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	data = mustDecode[CreateSessionData](t, eb.Data)
	require.NotEqual(t, "sess-1", data.SessionID)
	require.Equal(t, 2, env.fake.count(http.MethodPost, "/sessions"))

	// Same key with different body -> 42002.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions", "alice",
		map[string]any{"draft_ulid": "draft-shared", "workspace_id": "ws1", "title": "Different"},
		map[string]string{"Idempotency-Key": "idem-shared"})
	require.Equal(t, http.StatusConflict, rec.Code)
	require.Equal(t, protocol.CodeIdempotencyKeyReused, eb.Code)
	require.Equal(t, 2, env.fake.count(http.MethodPost, "/sessions"))

	// Missing draft_ulid and Idempotency-Key -> 400 40001.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions", "alice",
		map[string]any{"workspace_id": "ws1"})
	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.Equal(t, protocol.CodeValidationFailed, eb.Code)
}

func TestCreateSessionAsync202AndStoredResult(t *testing.T) {
	env := newTestEnv(t, func(cfg *Config) {
		cfg.CreateSyncWait = 80 * time.Millisecond
	})
	env.grant("ws1", "alice", tenancy.RoleEditor)
	release := make(chan struct{})
	started := make(chan struct{}, 1)
	env.fake.setHandler(func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error) {
		if method == http.MethodPost && path == "/sessions" {
			started <- struct{}{}
			<-release
			return okResp(map[string]any{"id": "sess-async", "workspace_id": "ws1"}), nil
		}
		return okResp(map[string]any{}), nil
	})

	rec, eb := env.request(http.MethodPost, "/api/v1/sessions", "alice",
		map[string]any{"draft_ulid": "draft-async", "workspace_id": "ws1"},
		map[string]string{"Idempotency-Key": "idem-async"})
	<-started
	require.Equalf(t, http.StatusAccepted, rec.Code, rec.Body.String())
	require.Equal(t, 0, eb.Code)
	accepted := mustDecode[CreateSessionAcceptedData](t, eb.Data)
	require.Equal(t, "creating", accepted.State)
	require.Equal(t, "draft-async", accepted.DraftULID)
	require.NotEmpty(t, accepted.JobID)

	// Replay while still creating returns 202 with the same job_id.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions", "alice",
		map[string]any{"draft_ulid": "draft-async", "workspace_id": "ws1"},
		map[string]string{"Idempotency-Key": "idem-async"})
	require.Equal(t, http.StatusAccepted, rec.Code)
	accepted2 := mustDecode[CreateSessionAcceptedData](t, eb.Data)
	require.Equal(t, accepted.JobID, accepted2.JobID)

	close(release)
	waitFor(t, 2*time.Second, func() bool {
		row, ok, err := env.svc.getDraftBindingByDraft(context.Background(), "alice", "draft-async")
		return err == nil && ok && row.State == "ready"
	})
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions", "alice",
		map[string]any{"draft_ulid": "draft-async", "workspace_id": "ws1"},
		map[string]string{"Idempotency-Key": "idem-async"})
	require.Equal(t, 200, rec.Code)
	data := mustDecode[CreateSessionData](t, eb.Data)
	require.Equal(t, "sess-async", data.SessionID)
	require.Equal(t, 1, env.fake.count(http.MethodPost, "/sessions"))
}

func TestCreateSessionFailedRetry(t *testing.T) {
	env := newTestEnv(t, nil)
	env.grant("ws1", "alice", tenancy.RoleEditor)
	var calls int32
	env.fake.setHandler(func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error) {
		if method == http.MethodPost && path == "/sessions" {
			if atomic.AddInt32(&calls, 1) == 1 {
				return errResp(protocol.CodeHostUnavailable, "upstream down"), nil
			}
			return okResp(map[string]any{"id": "sess-retry", "workspace_id": "ws1"}), nil
		}
		return okResp(map[string]any{}), nil
	})
	req := map[string]any{"draft_ulid": "draft-retry", "workspace_id": "ws1"}
	headers := map[string]string{"Idempotency-Key": "idem-retry"}
	rec, eb := env.request(http.MethodPost, "/api/v1/sessions", "alice", req, headers)
	require.GreaterOrEqual(t, rec.Code, 500)
	require.Equal(t, protocol.CodeHostUnavailable, eb.Code)

	// Same key retry succeeds and does not create a second session.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions", "alice", req, headers)
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	data := mustDecode[CreateSessionData](t, eb.Data)
	require.Equal(t, "sess-retry", data.SessionID)
	require.Equal(t, int32(2), atomic.LoadInt32(&calls))

	// Replay after success stays on the ready row.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions", "alice", req, headers)
	require.Equal(t, 200, rec.Code)
	data = mustDecode[CreateSessionData](t, eb.Data)
	require.Equal(t, "sess-retry", data.SessionID)
	require.Equal(t, int32(2), atomic.LoadInt32(&calls))
}

func TestUpdateProfileOptimisticLocks(t *testing.T) {
	env := newTestEnv(t, nil)
	env.grant("ws1", "alice", tenancy.RoleEditor)
	env.sessionACL("s1", "ws1", "inherited", nil)

	current := map[string]any{
		"id": "s1", "workspace_id": "ws1", "title": "Old",
		"metadata": map[string]any{"a": 1.0},
	}
	env.fake.setHandler(func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error) {
		switch {
		case method == http.MethodGet && path == "/sessions/s1":
			raw, _ := json.Marshal(current)
			var m map[string]any
			_ = json.Unmarshal(raw, &m)
			return okResp(m), nil
		case method == http.MethodPost && path == "/sessions/s1/profile":
			var m map[string]any
			_ = json.Unmarshal(body, &m)
			if t, ok := m["title"].(string); ok {
				current["title"] = t
			}
			if md, ok := m["metadata"].(map[string]any); ok {
				current["metadata"] = md
			}
			if ac, ok := m["agent_config"].(map[string]any); ok {
				if model, ok := ac["model"].(string); ok {
					// keep snapshot for response agent
					_ = model
				}
			}
			return okResp(map[string]any{
				"session": current,
				"agent":   map[string]any{"agent_id": "main", "model": "kimi-test"},
			}), nil
		}
		return okResp(map[string]any{}), nil
	})

	// No-op title: short-circuit without POST /profile.
	rec, eb := env.request(http.MethodPost, "/api/v1/sessions/s1/profile", "alice",
		map[string]any{"title": "Old", "expected_metadata_rev": 0})
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	res := mustDecode[ProfileUpdateData](t, eb.Data)
	require.Equal(t, "Old", res.Session["title"])
	require.Equal(t, 0, env.fake.count(http.MethodPost, "/sessions/s1/profile"))

	// Metadata optimistic conflict (expected 5 vs current 0).
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/s1/profile", "alice",
		map[string]any{"metadata": map[string]any{"b": 2}, "expected_metadata_rev": 5})
	require.Equal(t, http.StatusConflict, rec.Code)
	require.Equal(t, protocol.CodeMetadataConflict, eb.Code)
	require.Equal(t, 0, env.fake.count(http.MethodPost, "/sessions/s1/profile"))

	// Metadata update succeeds at rev 0.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/s1/profile", "alice",
		map[string]any{"metadata": map[string]any{"b": 2}, "expected_metadata_rev": 0})
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	require.Equal(t, 1, env.fake.count(http.MethodPost, "/sessions/s1/profile"))
	call := env.fake.find(http.MethodPost, "/sessions/s1/profile")
	require.NotNil(t, call.RawMap["metadata"])
	require.NotContains(t, call.RawMap, "title")

	// Stale metadata revision now conflicts.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/s1/profile", "alice",
		map[string]any{"metadata": map[string]any{"b": 3}, "expected_metadata_rev": 0})
	require.Equal(t, http.StatusConflict, rec.Code)
	require.Equal(t, protocol.CodeMetadataConflict, eb.Code)

	// L3 agent_config field update with expected_field_rev 0.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/s1/profile", "alice",
		map[string]any{"agent_config": map[string]any{"model": "kimi-x"}, "expected_field_rev": map[string]any{"model": 0}})
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	require.Equal(t, 2, env.fake.count(http.MethodPost, "/sessions/s1/profile"))

	// Stale field revision conflict -> 42003.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/s1/profile", "alice",
		map[string]any{"agent_config": map[string]any{"model": "kimi-y"}, "expected_field_rev": map[string]any{"model": 0}})
	require.Equal(t, http.StatusConflict, rec.Code)
	require.Equal(t, protocol.CodeFieldConflict, eb.Code)
	require.Equal(t, "model", eb.Details["field"])
	require.Equal(t, float64(0), eb.Details["expected_field_rev"])
	require.Equal(t, float64(1), eb.Details["current_field_rev"])
	require.Equal(t, 2, env.fake.count(http.MethodPost, "/sessions/s1/profile"))

	// Same value as current short-circuits even with stale expected_field_rev.
	rec, eb = env.request(http.MethodPost, "/api/v1/sessions/s1/profile", "alice",
		map[string]any{"agent_config": map[string]any{"model": "kimi-x"}, "expected_field_rev": map[string]any{"model": 99}})
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	require.Equal(t, 2, env.fake.count(http.MethodPost, "/sessions/s1/profile"))
}

func TestMarkReadPersistsAndListMergesUnread(t *testing.T) {
	env := newTestEnv(t, nil)
	env.grant("ws1", "alice", tenancy.RoleViewer)
	env.sessionACL("s1", "ws1", "inherited", nil)

	updated := "2026-01-02T00:00:00Z"
	updatedMs := parseISOMs(updated)
	env.fake.setHandler(func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error) {
		if method == http.MethodGet && path == "/workspaces" {
			return okResp(map[string]any{"items": []map[string]any{{"id": "ws1"}}}), nil
		}
		if method == http.MethodGet && strings.HasPrefix(path, "/sessions") {
			return okResp(map[string]any{"items": []map[string]any{
				{"id": "s1", "workspace_id": "ws1", "title": "One", "updated_at": updated},
			}}), nil
		}
		return okResp(map[string]any{}), nil
	})

	// Mark read after the session's updated_at -> unread false.
	rec, eb := env.request(http.MethodPost, "/api/v1/sessions/s1:markRead", "alice",
		map[string]any{"last_read_seq": 7, "read_at_ms": updatedMs + 1000})
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	md := mustDecode[MarkReadData](t, eb.Data)
	require.Equal(t, "s1", md.SessionID)
	require.False(t, md.Unread)
	require.Equal(t, updatedMs+1000, md.LastReadAtMs)

	rec, eb = env.request(http.MethodGet, "/api/v1/sessions", "alice", nil, nil)
	require.Equal(t, 200, rec.Code)
	list := mustDecode[SessionList](t, eb.Data)
	require.Len(t, list.Items, 1)
	require.Equal(t, false, list.Items[0]["unread"])
	require.Equal(t, float64(updatedMs+1000), list.Items[0]["last_read_at_ms"])

	// Newer upstream update makes it unread again.
	updated = "2026-01-03T00:00:00Z"
	rec, eb = env.request(http.MethodGet, "/api/v1/sessions", "alice", nil, nil)
	require.Equal(t, 200, rec.Code)
	list = mustDecode[SessionList](t, eb.Data)
	require.Equal(t, true, list.Items[0]["unread"])
	require.Equal(t, float64(1), list.Items[0]["unread_count"])
}
