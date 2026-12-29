package sync

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/require"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

func setupListACL(t *testing.T, env *testEnv) {
	t.Helper()
	env.acl.SetSessionWorkspace("s1", "w1")
	env.acl.SetSessionWorkspace("s2", "w2")
	env.acl.SetProjectRole("w1", "alice", tenancy.RoleViewer)
	env.acl.SetProjectRole("w2", "bob", tenancy.RoleViewer)
}

func TestSyncListFullIncrementalResetAndACL(t *testing.T) {
	env := newTestEnv(t, func(cfg *Config) {
		cfg.MaxListChanges = 4
	})
	setupListACL(t, env)
	ctx := context.Background()

	require.NoError(t, env.engine.UpsertSessionSummary(ctx, map[string]any{
		"id": "s1", "workspace_id": "w1", "title": "Alpha", "activity": "idle",
		"busy": false, "pending_approval_count": 0, "unread": false,
	}))
	require.NoError(t, env.engine.UpsertSessionSummary(ctx, map[string]any{
		"id": "s2", "workspace_id": "w2", "title": "Beta", "activity": "idle",
		"busy": false, "pending_approval_count": 0, "unread": false,
	}))

	// Full projection (since_rev=0): all visible sessions sorted, schema fields present.
	fullAdmin, err := env.engine.SyncList(ctx, adminPrincipal(), 0)
	require.NoError(t, err)
	require.False(t, fullAdmin.ResetRequired)
	require.Equal(t, int64(2), fullAdmin.NextRev)
	require.Len(t, fullAdmin.Changes, 2)
	require.Equal(t, "s1", fullAdmin.Changes[0].ID)
	require.Equal(t, "s2", fullAdmin.Changes[1].ID)
	for _, ch := range fullAdmin.Changes {
		require.Equal(t, "session", ch.Entity)
		require.Equal(t, "upsert", ch.Op)
		require.NotEmpty(t, ch.ID)
		require.NotNil(t, ch.Data)
		require.Equal(t, ch.ID, ch.Data["id"])
		require.NotEmpty(t, ch.Data["workspace_id"])
		require.NotEmpty(t, ch.Data["title"])
		for _, key := range []string{
			"busy", "activity", "pending_approval_count", "pending_question_count",
			"pending_interaction", "unread", "unread_count", "running_subagent_count",
			"side_chat_count", "updated_at_ms",
		} {
			require.Containsf(t, ch.Data, key, "session list data missing %s", key)
		}
	}

	fullAlice, err := env.engine.SyncList(ctx, memberPrincipal("alice"), 0)
	require.NoError(t, err)
	require.Len(t, fullAlice.Changes, 1)
	require.Equal(t, "s1", fullAlice.Changes[0].ID)
	fullBob, err := env.engine.SyncList(ctx, memberPrincipal("bob"), 0)
	require.NoError(t, err)
	require.Len(t, fullBob.Changes, 1)
	require.Equal(t, "s2", fullBob.Changes[0].ID)

	// Incremental update on s2 (rev 3).
	require.NoError(t, env.engine.UpsertSessionSummary(ctx, map[string]any{
		"id": "s2", "workspace_id": "w2", "title": "Beta2", "activity": "turn", "busy": true,
	}))
	adminInc, err := env.engine.SyncList(ctx, adminPrincipal(), 2)
	require.NoError(t, err)
	require.False(t, adminInc.ResetRequired)
	require.Equal(t, int64(3), adminInc.NextRev)
	require.Len(t, adminInc.Changes, 1)
	require.Equal(t, "s2", adminInc.Changes[0].ID)
	require.Equal(t, int64(3), adminInc.Changes[0].Rev)
	require.Equal(t, "Beta2", adminInc.Changes[0].Data["title"])

	// Cross-tenant: alice must not receive s2's change.
	aliceInc, err := env.engine.SyncList(ctx, memberPrincipal("alice"), 2)
	require.NoError(t, err)
	require.False(t, aliceInc.ResetRequired)
	require.Equal(t, int64(3), aliceInc.NextRev)
	require.Len(t, aliceInc.Changes, 0)

	bobInc, err := env.engine.SyncList(ctx, memberPrincipal("bob"), 2)
	require.NoError(t, err)
	require.Len(t, bobInc.Changes, 1)
	require.Equal(t, "s2", bobInc.Changes[0].ID)

	// Project change in w2 must not leak to alice.
	_, err = env.engine.RecordListChange(ctx, "project", "upsert", "w2", "w2",
		map[string]any{"workspace_id": "w2", "name": "ProjectB"}, false)
	require.NoError(t, err)
	aliceProj, err := env.engine.SyncList(ctx, memberPrincipal("alice"), 3)
	require.NoError(t, err)
	require.Len(t, aliceProj.Changes, 0)
	adminProj, err := env.engine.SyncList(ctx, adminPrincipal(), 3)
	require.NoError(t, err)
	require.Len(t, adminProj.Changes, 1)
	require.Equal(t, "project", adminProj.Changes[0].Entity)
	require.Equal(t, "w2", adminProj.Changes[0].ID)
	bobProj, err := env.engine.SyncList(ctx, memberPrincipal("bob"), 3)
	require.NoError(t, err)
	require.Len(t, bobProj.Changes, 1)

	// Push current_rev to 9; retention 4 -> earliest valid since_rev is 5.
	for i := 0; i < 5; i++ {
		_, err := env.engine.RecordListChange(ctx, "project", "upsert", "w1", "w1",
			map[string]any{"workspace_id": "w1", "name": "ProjectA"}, false)
		require.NoError(t, err)
	}
	stale, err := env.engine.SyncList(ctx, memberPrincipal("alice"), 4)
	require.NoError(t, err)
	require.True(t, stale.ResetRequired)
	require.Len(t, stale.Changes, 0)
	require.Equal(t, int64(9), stale.NextRev)

	valid, err := env.engine.SyncList(ctx, adminPrincipal(), 5)
	require.NoError(t, err)
	require.False(t, valid.ResetRequired)
	require.Equal(t, int64(9), valid.NextRev)
	require.Len(t, valid.Changes, 4)
	for _, ch := range valid.Changes {
		require.Greater(t, ch.Rev, int64(5))
	}

	ahead, err := env.engine.SyncList(ctx, adminPrincipal(), 100)
	require.NoError(t, err)
	require.True(t, ahead.ResetRequired)
	require.Len(t, ahead.Changes, 0)
	require.Equal(t, int64(9), ahead.NextRev)
}

type listEnvelope struct {
	Code      int            `json:"code"`
	Msg       string         `json:"msg"`
	Data      map[string]any `json:"data"`
	RequestID string         `json:"request_id"`
}

func doListRequest(t *testing.T, h http.Handler, target, user, reqID string) (*httptest.ResponseRecorder, listEnvelope) {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, target, nil)
	if user != "" {
		req.Header.Set("X-Test-User", user)
	}
	if reqID != "" {
		req.Header.Set("X-Request-ID", reqID)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var env listEnvelope
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &env))
	return rec, env
}

func TestSyncListHTTPHandler(t *testing.T) {
	env := newTestEnv(t, nil)
	setupListACL(t, env)
	ctx := context.Background()
	require.NoError(t, env.engine.UpsertSessionSummary(ctx, map[string]any{
		"id": "s1", "workspace_id": "w1", "title": "Alpha", "activity": "idle",
	}))
	require.NoError(t, env.engine.UpsertSessionSummary(ctx, map[string]any{
		"id": "s2", "workspace_id": "w2", "title": "Beta", "activity": "idle",
	}))

	h := NewHTTPHandler(env.engine, func(r *http.Request) (tenancy.Principal, bool) {
		user := r.Header.Get("X-Test-User")
		if user == "" {
			return tenancy.Principal{}, false
		}
		if user == "admin" {
			return adminPrincipal(), true
		}
		return memberPrincipal(user), true
	})

	rec, resp := doListRequest(t, h, "/api/v1/sync/list?since_rev=0", "alice", "req-1")
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, 0, resp.Code)
	require.Equal(t, "ok", resp.Msg)
	require.Equal(t, "req-1", resp.RequestID)
	changes, ok := resp.Data["changes"].([]any)
	require.True(t, ok)
	require.Len(t, changes, 1)
	first := changes[0].(map[string]any)
	require.Equal(t, "session", first["entity"])
	require.Equal(t, "upsert", first["op"])
	require.Equal(t, "s1", first["id"])
	data := first["data"].(map[string]any)
	require.Equal(t, "w1", data["workspace_id"])
	require.Equal(t, "Alpha", data["title"])
	require.Equal(t, "s1", data["id"])
	require.Equal(t, false, resp.Data["reset_required"])
	nextRev, _ := intVal(resp.Data["next_rev"])
	require.Equal(t, int64(2), nextRev)

	// Admin incremental request.
	_, adminResp := doListRequest(t, h, "/api/v1/sync/list?since_rev=1", "admin", "")
	require.Equal(t, 0, adminResp.Code)
	adminChanges := adminResp.Data["changes"].([]any)
	require.Len(t, adminChanges, 1)
	require.Equal(t, "s2", adminChanges[0].(map[string]any)["id"])

	// Missing principal -> 401 envelope.
	recNoUser, noUser := doListRequest(t, h, "/api/v1/sync/list", "", "")
	require.Equal(t, http.StatusUnauthorized, recNoUser.Code)
	require.Equal(t, 40101, noUser.Code)

	// Invalid since_rev -> 400 envelope.
	recBad, bad := doListRequest(t, h, "/api/v1/sync/list?since_rev=abc", "admin", "")
	require.Equal(t, http.StatusBadRequest, recBad.Code)
	require.Equal(t, 40001, bad.Code)

	// MountAPIv1 allows wiring into an existing /api/v1 router.
	apiHandler := h.(*HTTPHandler)
	r := chi.NewRouter()
	r.Route("/api/v1", func(r chi.Router) {
		apiHandler.MountAPIv1(r)
	})
	recMounted, mountedResp := doListRequest(t, r, "/api/v1/sync/list?since_rev=0", "bob", "")
	require.Equal(t, http.StatusOK, recMounted.Code)
	require.Equal(t, 0, mountedResp.Code)
	require.Len(t, mountedResp.Data["changes"].([]any), 1)
}
