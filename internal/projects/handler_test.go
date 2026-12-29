package projects

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

func TestHandlerContractRoutesRegisteredAndOpenAPIPaths(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	ws := "wd_contract"
	env.fake.addWorkspace(fakeWorkspace{ID: ws, Root: env.allowedDir + "/proj1", Name: "Contract"})
	env.grant(ws, "alice", tenancy.RoleOwner)
	h := env.handler()

	bobReq, err := env.svc.CreateJoinRequest(ctx, memberPrincipal("bob"), ws, "viewer", "hi", "")
	require.NoError(t, err)
	carolReq, err := env.svc.CreateJoinRequest(ctx, memberPrincipal("carol"), ws, "viewer", "hi", "")
	require.NoError(t, err)

	type routeCheck struct {
		method string
		path   string
		body   any
		user   string
	}
	checks := []routeCheck{
		{"GET", "/api/v1/projects", nil, ""},
		{"GET", "/api/v1/projects/" + ws + "/members", nil, ""},
		{"PUT", "/api/v1/projects/" + ws + "/members/dave", map[string]any{"role": "viewer"}, ""},
		{"DELETE", "/api/v1/projects/" + ws + "/members/dave", nil, ""},
		{"GET", "/api/v1/projects/" + ws + "/join-requests", nil, ""},
		{"POST", "/api/v1/projects/" + ws + "/join-requests", map[string]any{"message": "let me in"}, "eve"},
		{"POST", "/api/v1/join-requests/" + bobReq.ID + ":approve", nil, ""},
		{"POST", "/api/v1/join-requests/" + carolReq.ID + ":reject", nil, ""},
		{"POST", "/api/v1/projects/" + ws + ":archive", nil, ""},
		{"POST", "/api/v1/projects/" + ws + ":restore", nil, ""},
	}
	for _, c := range checks {
		user := c.user
		if user == "" {
			user = "alice"
		}
		rec, resp := doRequest(t, h, testRequest{method: c.method, path: c.path, body: c.body, user: user})
		require.NotEqualf(t, http.StatusNotFound, rec.Code, "%s %s must not be 404", c.method, c.path)
		require.NotEqualf(t, http.StatusMethodNotAllowed, rec.Code, "%s %s must not be 405", c.method, c.path)
		require.Equalf(t, 0, resp.Code, "%s %s failed: %s", c.method, c.path, rec.Body.String())
		require.NotEmpty(t, resp.RequestID)
	}

	// Every contract path must exist verbatim in protocol/openapi.yaml.
	raw, err := os.ReadFile(filepath.Join("..", "..", "protocol", "openapi.yaml"))
	require.NoError(t, err)
	openapiText := string(raw)
	contractPaths := []string{
		"/api/v1/projects",
		"/api/v1/projects/{workspace_id}/members",
		"/api/v1/projects/{workspace_id}/members/{user_id}",
		"/api/v1/projects/{workspace_id}/join-requests",
		"/api/v1/join-requests/{req_id}:approve",
		"/api/v1/join-requests/{req_id}:reject",
		"/api/v1/projects/{workspace_id}:archive",
		"/api/v1/projects/{workspace_id}:restore",
	}
	for _, p := range contractPaths {
		require.Containsf(t, openapiText, "'"+p+"'", "openapi.yaml must define %s", p)
	}
}

func TestHandlerAdditionalRoutes(t *testing.T) {
	env := newTestEnv(t)
	ws := "wd_unclaimed_extra"
	env.fake.addWorkspace(fakeWorkspace{ID: ws, Root: env.allowedDir + "/proj2", Name: "Unclaimed"})
	h := env.handler()
	root := env.allowedDir + "/proj1"
	extra := env.allowedDir + "/extra1"
	newPrimary := env.allowedDir + "/proj3"

	// POST /projects creates a project.
	rec, resp := doRequest(t, h, testRequest{
		method: "POST", path: "/api/v1/projects", user: "alice",
		body: map[string]any{"root": root, "name": "Created", "additional_dirs": []string{extra}},
	})
	require.Equal(t, 200, rec.Code, rec.Body.String())
	require.Equal(t, 0, resp.Code)
	var created ProjectSummary
	require.NoError(t, json.Unmarshal(resp.Data, &created))
	require.NotEmpty(t, created.WorkspaceID)
	require.Equal(t, "owner", created.MyRole)
	id := created.WorkspaceID

	// GET /projects/{workspace_id}.
	rec, resp = doRequest(t, h, testRequest{method: "GET", path: "/api/v1/projects/" + id, user: "alice"})
	require.Equal(t, 200, rec.Code)
	var detail ProjectDetail
	require.NoError(t, json.Unmarshal(resp.Data, &detail))
	require.Equal(t, id, detail.WorkspaceID)
	require.Equal(t, 1, detail.MemberCount)

	// PATCH /projects/{workspace_id}.
	rec, resp = doRequest(t, h, testRequest{
		method: "PATCH", path: "/api/v1/projects/" + id, user: "alice",
		body: map[string]any{"name": "Renamed HTTP"},
	})
	require.Equal(t, 200, rec.Code, rec.Body.String())
	var updated ProjectSummary
	require.NoError(t, json.Unmarshal(resp.Data, &updated))
	require.Equal(t, "Renamed HTTP", updated.Name)

	// POST /projects/{id}:primary.
	rec, resp = doRequest(t, h, testRequest{
		method: "POST", path: "/api/v1/projects/" + id + ":primary", user: "alice",
		body: map[string]any{"path": newPrimary},
	})
	require.Equal(t, 200, rec.Code, rec.Body.String())
	var primaried ProjectSummary
	require.NoError(t, json.Unmarshal(resp.Data, &primaried))
	require.Equal(t, newPrimary, primaried.Root)
	require.True(t, primaried.ExistingSessionsCwdUnchanged)

	// POST /projects/{id}:claim (admin).
	rec, resp = doRequest(t, h, testRequest{
		method: "POST", path: "/api/v1/projects/" + ws + ":claim", user: "admin", systemRole: "admin",
		body: map[string]any{"owner_user_id": "bob", "members": map[string]string{"carol": "viewer"}},
	})
	require.Equal(t, 200, rec.Code, rec.Body.String())
	require.Equal(t, 0, resp.Code)
	require.Equal(t, true, resp.Data != nil)

	// GET /join-requests/mine.
	rec, resp = doRequest(t, h, testRequest{method: "GET", path: "/api/v1/join-requests/mine", user: "bob"})
	require.Equal(t, 200, rec.Code)

	// Filesystem routes.
	rec, resp = doRequest(t, h, testRequest{method: "GET", path: "/api/v1/fs::browse?path=" + env.allowedDir + "/sub", user: "alice"})
	require.Equal(t, 200, rec.Code, rec.Body.String())
	var browse BrowseResult
	require.NoError(t, json.Unmarshal(resp.Data, &browse))
	require.Equal(t, env.allowedDir+"/sub", browse.Path)

	rec, resp = doRequest(t, h, testRequest{method: "GET", path: "/api/v1/fs::home", user: "alice"})
	require.Equal(t, 200, rec.Code, rec.Body.String())
	var home HomeResult
	require.NoError(t, json.Unmarshal(resp.Data, &home))
	require.Equal(t, env.allowedDir, home.Home)

	rec, resp = doRequest(t, h, testRequest{
		method: "POST", path: "/api/v1/fs::mkdir", user: "alice",
		body: map[string]any{"parent_path": env.allowedDir, "name": "httpdir"},
	})
	require.Equal(t, 200, rec.Code, rec.Body.String())
	var mk MkdirResult
	require.NoError(t, json.Unmarshal(resp.Data, &mk))
	require.Equal(t, filepath.Join(env.allowedDir, "httpdir"), mk.Path)

	rec, _ = doRequest(t, h, testRequest{
		method: "POST", path: "/api/v1/fs::mkdir", user: "alice",
		body: map[string]any{"path": filepath.Join(env.allowedDir, "viapath")},
	})
	require.Equal(t, 200, rec.Code, rec.Body.String())

	rec, _ = doRequest(t, h, testRequest{
		method: "POST", path: "/api/v1/fs::suggest", user: "alice",
		body: map[string]any{"roots": []string{env.allowedDir}, "query": "main", "limit": 5, "stream": true},
	})
	require.Equal(t, 200, rec.Code, rec.Body.String())
	lastSuggest := env.fake.suggestBodies[len(env.fake.suggestBodies)-1]
	require.Equal(t, false, lastSuggest["stream"])

	// UI preferences routes.
	rec, _ = doRequest(t, h, testRequest{method: "GET", path: "/api/v1/ui-preferences", user: "alice"})
	require.Equal(t, 200, rec.Code, rec.Body.String())
	rec, _ = doRequest(t, h, testRequest{
		method: "PATCH", path: "/api/v1/ui-preferences", user: "alice",
		body: map[string]any{"ops": []map[string]any{{"op": "set", "key": "composer.running_send_mode", "value": "steer"}}},
	})
	require.Equal(t, 200, rec.Code, rec.Body.String())
}

func TestHandlerUnauthorized(t *testing.T) {
	env := newTestEnv(t)
	h := env.handler()
	rec, resp := doRequest(t, h, testRequest{method: "GET", path: "/api/v1/projects"})
	require.Equal(t, 401, rec.Code)
	require.Equal(t, 40101, resp.Code)
	require.NotEmpty(t, resp.RequestID)

	// nil extractor also yields 401.
	hNil := NewHandler(env.svc, nil)
	rec, resp = doRequest(t, hNil, testRequest{method: "GET", path: "/api/v1/projects", user: "alice"})
	require.Equal(t, 401, rec.Code)
	require.Equal(t, 40101, resp.Code)
}

func TestHandlerErrorMapping(t *testing.T) {
	env := newTestEnv(t)
	ws := "wd_err"
	env.fake.addWorkspace(fakeWorkspace{ID: ws, Root: env.allowedDir + "/proj1", Name: "Err"})
	env.grant(ws, "alice", tenancy.RoleOwner)
	env.grant(ws, "carol", tenancy.RoleViewer)
	h := env.handler()

	// Viewer editing project -> 403 42010.
	rec, resp := doRequest(t, h, testRequest{
		method: "PATCH", path: "/api/v1/projects/" + ws, user: "carol",
		body: map[string]any{"name": "Nope"},
	})
	require.Equal(t, 403, rec.Code)
	require.Equal(t, 42010, resp.Code)
	require.Equal(t, "TENANT_FORBIDDEN", resp.Details["reason"])

	// Browse forbidden path -> 403 42007.
	rec, resp = doRequest(t, h, testRequest{method: "GET", path: "/api/v1/fs::browse?path=%2F", user: "alice"})
	require.Equal(t, 403, rec.Code)
	require.Equal(t, 42007, resp.Code)
	require.NotEmpty(t, resp.Details["reason"])

	// Duplicate dir on create -> 400 40006.
	rec, resp = doRequest(t, h, testRequest{
		method: "POST", path: "/api/v1/projects", user: "alice",
		body: map[string]any{"root": env.allowedDir + "/proj1", "additional_dirs": []string{env.allowedDir + "/proj1"}},
	})
	require.Equal(t, 400, rec.Code)
	require.Equal(t, 40006, resp.Code)
	require.Equal(t, "WORKSPACE_DUPLICATE_DIR", resp.Details["reason"])

	// Whitelist violation on create -> 403 42007.
	rec, resp = doRequest(t, h, testRequest{
		method: "POST", path: "/api/v1/projects", user: "alice",
		body: map[string]any{"root": env.outsideDir},
	})
	require.Equal(t, 403, rec.Code)
	require.Equal(t, 42007, resp.Code)

	// Last owner protection via DELETE and PUT -> 409 42003 reason LAST_OWNER.
	rec, resp = doRequest(t, h, testRequest{method: "DELETE", path: "/api/v1/projects/" + ws + "/members/alice", user: "alice"})
	require.Equal(t, 409, rec.Code)
	require.Equal(t, 42003, resp.Code)
	require.Equal(t, "LAST_OWNER", resp.Details["reason"])
	rec, resp = doRequest(t, h, testRequest{
		method: "PUT", path: "/api/v1/projects/" + ws + "/members/alice", user: "alice",
		body: map[string]any{"role": "viewer"},
	})
	require.Equal(t, 409, rec.Code)
	require.Equal(t, 42003, resp.Code)
	require.Equal(t, "LAST_OWNER", resp.Details["reason"])

	// Non-owner archive -> 403 42010.
	rec, resp = doRequest(t, h, testRequest{method: "POST", path: "/api/v1/projects/" + ws + ":archive", user: "carol"})
	require.Equal(t, 403, rec.Code)
	require.Equal(t, 42010, resp.Code)

	// Editor can edit directories but cannot manage member ACL -> 403 42010.
	env.grant(ws, "bob", tenancy.RoleEditor)
	rec, resp = doRequest(t, h, testRequest{
		method: "PUT", path: "/api/v1/projects/" + ws + "/members/dave", user: "bob",
		body: map[string]any{"role": "viewer"},
	})
	require.Equal(t, 403, rec.Code)
	require.Equal(t, 42010, resp.Code)
	rec, _ = doRequest(t, h, testRequest{
		method: "PATCH", path: "/api/v1/projects/" + ws, user: "bob",
		body: map[string]any{"name": "Editor Renamed"},
	})
	require.Equal(t, 200, rec.Code, rec.Body.String())

	// Invalid JSON -> 400 40001.
	rec, resp = doRequest(t, h, testRequest{method: "POST", path: "/api/v1/projects", user: "alice", body: "{bad"})
	require.Equal(t, 400, rec.Code)
	require.Equal(t, 40001, resp.Code)
	require.Equal(t, "VALIDATION_FAILED", resp.Details["reason"])

	// Invalid include_archived query -> 400 40001.
	rec, resp = doRequest(t, h, testRequest{method: "GET", path: "/api/v1/projects?include_archived=maybe", user: "alice"})
	require.Equal(t, 400, rec.Code)
	require.Equal(t, 40001, resp.Code)

	// Invalid mkdir name -> 400 40001, upstream untouched.
	mkdirBefore := env.fake.mkdirCalls
	rec, resp = doRequest(t, h, testRequest{
		method: "POST", path: "/api/v1/fs::mkdir", user: "alice",
		body: map[string]any{"parent_path": env.allowedDir, "name": "../escape"},
	})
	require.Equal(t, 400, rec.Code)
	require.Equal(t, 40001, resp.Code)
	require.Equal(t, mkdirBefore, env.fake.mkdirCalls)

	// Unknown join request -> 404 40400.
	rec, resp = doRequest(t, h, testRequest{method: "POST", path: "/api/v1/join-requests/nope:approve", user: "alice"})
	require.Equal(t, 404, rec.Code)
	require.Equal(t, 40400, resp.Code)
	require.Equal(t, "JOIN_REQUEST_NOT_FOUND", resp.Details["reason"])

	// UI preference type mismatch -> 400 40942; forbidden key -> 403 42010.
	rec, resp = doRequest(t, h, testRequest{
		method: "PATCH", path: "/api/v1/ui-preferences", user: "alice",
		body: map[string]any{"ops": []map[string]any{{"op": "add", "key": "sidebar.pinned_sessions", "value": []string{"s1"}}}},
	})
	require.Equal(t, 400, rec.Code)
	require.Equal(t, 40942, resp.Code)
	require.Equal(t, "UI_PREFERENCE_TYPE_MISMATCH", resp.Details["reason"])
	rec, resp = doRequest(t, h, testRequest{
		method: "PATCH", path: "/api/v1/ui-preferences", user: "alice",
		body: map[string]any{"ops": []map[string]any{{"op": "set", "key": "auth.secret", "value": "x"}}},
	})
	require.Equal(t, 403, rec.Code)
	require.Equal(t, 42010, resp.Code)
	require.Equal(t, "UI_PREFERENCE_KEY_FORBIDDEN", resp.Details["reason"])

	// Already-member join request -> 409 42003 reason ALREADY_MEMBER.
	rec, resp = doRequest(t, h, testRequest{
		method: "POST", path: "/api/v1/projects/" + ws + "/join-requests", user: "carol",
		body: map[string]any{"message": "hi"},
	})
	require.Equal(t, 409, rec.Code)
	require.Equal(t, 42003, resp.Code)
	require.Equal(t, "ALREADY_MEMBER", resp.Details["reason"])
}

func TestHandlerCreateProjectIdempotencyHeader(t *testing.T) {
	env := newTestEnv(t)
	h := env.handler()
	body := map[string]any{"root": env.allowedDir + "/proj1", "name": "Idem HTTP"}
	headers := map[string]string{"Idempotency-Key": "http-idem-key"}

	rec1, resp1 := doRequest(t, h, testRequest{method: "POST", path: "/api/v1/projects", user: "alice", body: body, headers: headers})
	require.Equal(t, 200, rec1.Code, rec1.Body.String())
	var s1 ProjectSummary
	require.NoError(t, json.Unmarshal(resp1.Data, &s1))

	rec2, resp2 := doRequest(t, h, testRequest{method: "POST", path: "/api/v1/projects", user: "alice", body: body, headers: headers})
	require.Equal(t, 200, rec2.Code, rec2.Body.String())
	var s2 ProjectSummary
	require.NoError(t, json.Unmarshal(resp2.Data, &s2))
	require.Equal(t, s1.WorkspaceID, s2.WorkspaceID)
	require.Equal(t, 1, env.fake.createRequests)
}

func TestHandlerUIPreferencesIgnoredDetailsAndFiltering(t *testing.T) {
	env := newTestEnv(t)
	env.grant("wd_a", "alice", tenancy.RoleViewer)
	seedSessionVisibility(t, env, "s_visible", "wd_a")
	env.grant("wd_b", "bob", tenancy.RoleOwner)
	seedSessionVisibility(t, env, "s_private", "wd_b")
	env.fake.mu.Lock()
	env.fake.prefsRevision = 3
	env.fake.prefsValues = map[string]any{
		"sidebar.pinned_sessions": []any{"s_visible", "s_private"},
	}
	env.fake.mu.Unlock()
	h := env.handler()

	rec, resp := doRequest(t, h, testRequest{method: "GET", path: "/api/v1/ui-preferences", user: "alice"})
	require.Equal(t, 200, rec.Code)
	require.Equal(t, 0, resp.Code)
	require.Contains(t, rec.Body.String(), "s_visible")
	require.NotContains(t, rec.Body.String(), "s_private")

	rec, resp = doRequest(t, h, testRequest{
		method: "PATCH", path: "/api/v1/ui-preferences", user: "alice",
		body: map[string]any{"ops": []map[string]any{
			{"op": "add", "key": "sidebar.pinned_sessions", "value": "s_private"},
		}},
	})
	require.Equal(t, 200, rec.Code, rec.Body.String())
	require.Equal(t, 0, resp.Code)
	require.Equal(t, float64(1), resp.Details["ignored_ops"])
	var patchRes PatchUIPreferencesResult
	require.NoError(t, json.Unmarshal(resp.Data, &patchRes))
	require.Equal(t, 1, patchRes.IgnoredOps)
	require.Equal(t, 0, env.fake.prefsPatchCallCount)
	require.NotContains(t, rec.Body.String(), "s_private")
}

func TestHandlerUIPreferencesStandaloneHandler(t *testing.T) {
	env := newTestEnv(t)
	h := NewUIPreferencesHandler(env.svc, func(r *http.Request) (tenancy.Principal, bool) {
		user := r.Header.Get("X-Test-User")
		if user == "" {
			return tenancy.Principal{}, false
		}
		role := tenancy.SystemRole(r.Header.Get("X-Test-System-Role"))
		if role == "" {
			role = tenancy.SystemRoleMember
		}
		return tenancy.Principal{UserID: user, SystemRole: role}, true
	})
	rec, _ := doRequest(t, h, testRequest{method: "GET", path: "/api/v1/ui-preferences", user: "alice"})
	require.Equal(t, 200, rec.Code)
	rec, _ = doRequest(t, h, testRequest{method: "GET", path: "/api/v1/projects", user: "alice"})
	require.Equal(t, 404, rec.Code)
}

func TestHandlerArchiveRestoreAndListFiltering(t *testing.T) {
	env := newTestEnv(t)
	ws := "wd_arch"
	env.fake.addWorkspace(fakeWorkspace{ID: ws, Root: env.allowedDir + "/proj1", Name: "Archivable"})
	env.grant(ws, "alice", tenancy.RoleOwner)
	h := env.handler()

	rec, resp := doRequest(t, h, testRequest{method: "POST", path: "/api/v1/projects/" + ws + ":archive", user: "alice"})
	require.Equal(t, 200, rec.Code, rec.Body.String())
	var arch ArchiveResult
	require.NoError(t, json.Unmarshal(resp.Data, &arch))
	require.Equal(t, ws, arch.WorkspaceID)
	require.True(t, arch.Archived)
	require.True(t, arch.Changed)

	rec, resp = doRequest(t, h, testRequest{method: "GET", path: "/api/v1/projects", user: "alice"})
	require.Equal(t, 200, rec.Code)
	var list ProjectList
	require.NoError(t, json.Unmarshal(resp.Data, &list))
	require.Empty(t, list.Projects)

	rec, resp = doRequest(t, h, testRequest{method: "GET", path: "/api/v1/projects?include_archived=true", user: "alice"})
	require.Equal(t, 200, rec.Code)
	require.NoError(t, json.Unmarshal(resp.Data, &list))
	require.Len(t, list.Projects, 1)
	require.True(t, list.Projects[0].Archived)

	rec, resp = doRequest(t, h, testRequest{method: "POST", path: "/api/v1/projects/" + ws + ":restore", user: "alice"})
	require.Equal(t, 200, rec.Code)
	var restored ArchiveResult
	require.NoError(t, json.Unmarshal(resp.Data, &restored))
	require.False(t, restored.Archived)
	require.True(t, restored.Changed)
}

func TestHandlerJoinRequestEndToEnd(t *testing.T) {
	env := newTestEnv(t)
	ws := "wd_join"
	env.fake.addWorkspace(fakeWorkspace{ID: ws, Root: env.allowedDir + "/proj1", Name: "Joinable"})
	env.grant(ws, "alice", tenancy.RoleOwner)
	h := env.handler()

	headers := map[string]string{"Idempotency-Key": "join-http-1"}
	body := map[string]any{"message": "please", "requested_role": "editor"}
	rec, resp := doRequest(t, h, testRequest{
		method: "POST", path: "/api/v1/projects/" + ws + "/join-requests", user: "bob", body: body, headers: headers,
	})
	require.Equal(t, 200, rec.Code, rec.Body.String())
	var jr JoinRequest
	require.NoError(t, json.Unmarshal(resp.Data, &jr))
	require.NotEmpty(t, jr.ID)
	require.Equal(t, "pending", jr.Status)
	require.Equal(t, "editor", jr.RequestedRole)
	// JSON uses req_id per OpenAPI contract.
	require.Contains(t, rec.Body.String(), `"req_id"`)

	rec, resp = doRequest(t, h, testRequest{
		method: "POST", path: "/api/v1/projects/" + ws + "/join-requests", user: "bob", body: body, headers: headers,
	})
	require.Equal(t, 200, rec.Code)
	var jr2 JoinRequest
	require.NoError(t, json.Unmarshal(resp.Data, &jr2))
	require.Equal(t, jr.ID, jr2.ID)

	// Owner lists join requests.
	rec, resp = doRequest(t, h, testRequest{method: "GET", path: "/api/v1/projects/" + ws + "/join-requests?status=pending", user: "alice"})
	require.Equal(t, 200, rec.Code)
	var reqList JoinRequestList
	require.NoError(t, json.Unmarshal(resp.Data, &reqList))
	require.Len(t, reqList.Requests, 1)

	// Approve -> bob becomes editor.
	rec, resp = doRequest(t, h, testRequest{method: "POST", path: "/api/v1/join-requests/" + jr.ID + ":approve", user: "alice"})
	require.Equal(t, 200, rec.Code, rec.Body.String())
	var approved JoinRequest
	require.NoError(t, json.Unmarshal(resp.Data, &approved))
	require.Equal(t, "approved", approved.Status)

	rec, resp = doRequest(t, h, testRequest{method: "GET", path: "/api/v1/projects/" + ws + "/members", user: "bob"})
	require.Equal(t, 200, rec.Code)
	var members MemberList
	require.NoError(t, json.Unmarshal(resp.Data, &members))
	foundBob := false
	for _, m := range members.Members {
		if m.UserID == "bob" {
			foundBob = true
			require.Equal(t, "editor", m.Role)
		}
	}
	require.True(t, foundBob)
}

func TestHandlerRequestIDPropagated(t *testing.T) {
	env := newTestEnv(t)
	h := env.handler()
	rec, resp := doRequest(t, h, testRequest{
		method: "GET", path: "/api/v1/projects", user: "alice",
		headers: map[string]string{"X-Request-ID": "req-abc-123"},
	})
	require.Equal(t, 200, rec.Code)
	require.Equal(t, "req-abc-123", resp.RequestID)
	require.Equal(t, "req-abc-123", rec.Header().Get("X-Request-ID"))
}
