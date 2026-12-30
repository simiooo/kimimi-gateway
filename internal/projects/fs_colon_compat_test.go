package projects

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestUpstreamFsSingleColonAndGatewayAliases(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	admin := adminPrincipal("admin")

	res, err := env.svc.SuggestFS(ctx, admin, []string{env.allowedDir}, "main", 5)
	require.NoError(t, err)
	require.NotNil(t, res)
	require.Equal(t, 1, env.fake.suggestCalls)

	h := env.handler()
	for _, path := range []string{"/api/v1/fs:suggest", "/api/v1/fs::suggest"} {
		rec, resp := doRequest(t, h, testRequest{
			method: "POST", path: path, user: "alice",
			body: map[string]any{"roots": []string{env.allowedDir}, "query": "main", "limit": 5},
		})
		require.Equal(t, 200, rec.Code, rec.Body.String())
		require.Equal(t, 0, resp.Code)
	}
	for _, path := range []string{"/api/v1/fs:home", "/api/v1/fs::home"} {
		rec, _ := doRequest(t, h, testRequest{method: "GET", path: path, user: "alice"})
		require.Equal(t, 200, rec.Code, rec.Body.String())
	}
	for _, path := range []string{"/api/v1/fs:browse", "/api/v1/fs::browse"} {
		rec, _ := doRequest(t, h, testRequest{method: "GET", path: path + "?path=" + env.allowedDir, user: "alice"})
		require.Equal(t, 200, rec.Code, rec.Body.String())
	}

	rec, resp := doRequest(t, h, testRequest{
		method: "POST", path: "/api/v1/fs:mkdir", user: "alice",
		body: map[string]any{"parent_path": env.allowedDir, "name": "singlecolon"},
	})
	require.Equal(t, 200, rec.Code, rec.Body.String())
	var mk MkdirResult
	require.NoError(t, json.Unmarshal(resp.Data, &mk))
	require.Equal(t, env.allowedDir+"/singlecolon", mk.Path)
}

func TestUpstreamFsFallsBackToDoubleColonOn404(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	admin := adminPrincipal("admin")

	env.fake.mu.Lock()
	env.fake.fsLegacyDoubleColon = true
	env.fake.mu.Unlock()

	res, err := env.svc.SuggestFS(ctx, admin, []string{env.allowedDir}, "main", 5)
	require.NoError(t, err)
	require.NotNil(t, res)
	require.Equal(t, 1, env.fake.suggestCalls)

	br, err := env.svc.BrowseFS(ctx, admin, env.allowedDir)
	require.NoError(t, err)
	require.NotNil(t, br)

	home, err := env.svc.HomeFS(ctx, admin)
	require.NoError(t, err)
	require.NotNil(t, home)

	mk, err := env.svc.MkdirFS(ctx, admin, env.allowedDir, "fallback")
	require.NoError(t, err)
	require.NotNil(t, mk)
}
