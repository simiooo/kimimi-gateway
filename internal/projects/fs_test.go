package projects

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

func TestBrowseFSAllowedAndForbidden(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	alice := memberPrincipal("alice")
	allowedSub := env.allowedDir + "/sub"
	env.fake.mu.Lock()
	env.fake.browseByPath[allowedSub] = BrowseResult{
		Path:   allowedSub,
		Parent: &env.allowedDir,
		Entries: []BrowseEntry{
			{Name: "child", Path: allowedSub + "/child", IsDir: true},
		},
	}
	env.fake.mu.Unlock()

	res, err := env.svc.BrowseFS(ctx, alice, allowedSub)
	require.NoError(t, err)
	require.Equal(t, allowedSub, res.Path)
	require.Len(t, res.Entries, 1)
	require.Equal(t, "child", res.Entries[0].Name)
	require.Equal(t, []string{allowedSub}, env.fake.browseCalls)

	badPaths := []string{"/", "/etc", "../", env.outsideDir, env.outsideDir + "/secret", filepath.Dir(env.base)}
	for _, bad := range badPaths {
		_, err := env.svc.BrowseFS(ctx, alice, bad)
		require.Errorf(t, err, "path %q should be rejected", bad)
		var pfe *tenancy.PathForbiddenError
		require.ErrorAs(t, err, &pfe)
		require.Equal(t, tenancy.CodePathForbidden, pfe.GatewayCode())
		require.Equal(t, 42007, pfe.GatewayCode())
	}
	// No additional upstream browse call happened for rejected paths.
	require.Equal(t, []string{allowedSub}, env.fake.browseCalls)
}

func TestBrowseFSAdminAnyPathAndEmptyPath(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	admin := adminPrincipal("admin")
	target := env.outsideDir + "/secret"
	env.fake.mu.Lock()
	env.fake.browseByPath[target] = BrowseResult{
		Path: target,
		Entries: []BrowseEntry{
			{Name: "secret.txt", Path: target + "/secret.txt", IsDir: true},
		},
	}
	env.fake.mu.Unlock()

	res, err := env.svc.BrowseFS(ctx, admin, target)
	require.NoError(t, err)
	require.Equal(t, target, res.Path)
	require.Len(t, res.Entries, 1)

	// Admin empty path passes through without a path query.
	_, err = env.svc.BrowseFS(ctx, admin, "")
	require.NoError(t, err)
	require.Equal(t, []string{target, ""}, env.fake.browseCalls)
}

func TestBrowseFSEmptyPathUsesDefaultHomeForNonAdmin(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	res, err := env.svc.BrowseFS(ctx, memberPrincipal("alice"), "")
	require.NoError(t, err)
	require.Equal(t, env.allowedDir, res.Path)
	require.Equal(t, []string{env.allowedDir}, env.fake.browseCalls)
}

func TestBrowseFSUsesUserAuthorizedProjectRoots(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	projectRoot := env.outsideDir + "/secret"
	env.fake.addWorkspace(fakeWorkspace{ID: "wd_secret", Root: projectRoot, Name: "Secret"})
	env.grant("wd_secret", "alice", tenancy.RoleViewer)
	alice := memberPrincipal("alice")

	res, err := env.svc.BrowseFS(ctx, alice, projectRoot)
	require.NoError(t, err)
	require.Equal(t, projectRoot, res.Path)
	require.Equal(t, []string{projectRoot}, env.fake.browseCalls)

	// Sibling outside the project root remains forbidden.
	_, err = env.svc.BrowseFS(ctx, alice, env.outsideDir)
	var pfe *tenancy.PathForbiddenError
	require.ErrorAs(t, err, &pfe)
	require.Equal(t, 42007, pfe.GatewayCode())
	require.Len(t, env.fake.browseCalls, 1)
}

func TestHomeFSFiltersRecentRootsNoLeak(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	privatePath := env.outsideDir + "/private-other"
	projectPath := env.outsideDir + "/secret"
	env.fake.mu.Lock()
	env.fake.home = HomeResult{
		Home: privatePath,
		RecentRoots: []string{
			privatePath,
			env.allowedDir + "/proj1",
			env.allowedDir + "/proj2",
			env.allowedDir + "/proj1",
			projectPath,
		},
	}
	env.fake.mu.Unlock()

	alice := memberPrincipal("alice")
	res, err := env.svc.HomeFS(ctx, alice)
	require.NoError(t, err)
	require.Equal(t, env.allowedDir, res.Home)
	require.Equal(t, []string{env.allowedDir + "/proj1", env.allowedDir + "/proj2"}, res.RecentRoots)

	raw, err := json.Marshal(res)
	require.NoError(t, err)
	require.NotContains(t, string(raw), "private-other")
	require.NotContains(t, string(raw), projectPath)
	require.NotContains(t, string(raw), env.outsideDir)

	// Once alice is authorized on the project root it may appear.
	env.fake.addWorkspace(fakeWorkspace{ID: "wd_secret", Root: projectPath, Name: "Secret"})
	env.grant("wd_secret", "alice", tenancy.RoleViewer)
	res, err = env.svc.HomeFS(ctx, alice)
	require.NoError(t, err)
	require.Equal(t, env.allowedDir, res.Home)
	require.Contains(t, res.RecentRoots, projectPath)
	require.NotContains(t, res.RecentRoots, privatePath)
}

func TestHomeFSAdminPassesFilteredThrough(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	outside := env.outsideDir + "/secret"
	env.fake.mu.Lock()
	env.fake.home = HomeResult{
		Home:        outside,
		RecentRoots: []string{outside, env.allowedDir + "/proj1", outside, ""},
	}
	env.fake.mu.Unlock()

	res, err := env.svc.HomeFS(ctx, adminPrincipal("admin"))
	require.NoError(t, err)
	require.Equal(t, outside, res.Home)
	require.Equal(t, []string{outside, env.allowedDir + "/proj1"}, res.RecentRoots)
}

func TestHomeFSNoAllowedRootsForbidden(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	emptyPolicy, err := tenancy.NewPathPolicy(nil)
	require.NoError(t, err)
	env.svc.policy = emptyPolicy
	env.fake.mu.Lock()
	env.fake.home = HomeResult{Home: env.outsideDir, RecentRoots: []string{env.outsideDir + "/secret"}}
	env.fake.mu.Unlock()

	_, err = env.svc.HomeFS(ctx, memberPrincipal("alice"))
	var pfe *tenancy.PathForbiddenError
	require.ErrorAs(t, err, &pfe)
	require.Equal(t, 42007, pfe.GatewayCode())
}

func TestMkdirFSRejectsTraversalNames(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	alice := memberPrincipal("alice")
	badNames := []string{"", "   ", ".", "..", "../evil", "a/b", "a\\b", "x\x00y"}
	for _, name := range badNames {
		_, err := env.svc.MkdirFS(ctx, alice, env.allowedDir, name)
		require.Errorf(t, err, "name %q must be rejected", name)
		require.True(t, errors.Is(err, ErrInvalidName) || errors.Is(err, ErrInvalidInput), "unexpected error %v", err)
	}
	require.Equal(t, 0, env.fake.mkdirCalls)
	require.Empty(t, env.fake.callsFor("POST", "/api/v1/fs::mkdir"))
}

func TestMkdirFSWhitelistAndSuccess(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	alice := memberPrincipal("alice")
	res, err := env.svc.MkdirFS(ctx, alice, env.allowedDir, "newfolder")
	require.NoError(t, err)
	expected := filepath.Join(env.allowedDir, "newfolder")
	require.Equal(t, expected, res.Path)
	require.Equal(t, 1, env.fake.mkdirCalls)
	call := env.fake.callsFor("POST", "/api/v1/fs::mkdir")[0]
	require.Equal(t, expected, call.Body["path"])

	// Outside allowed parent roots -> 42007, no upstream call.
	_, err = env.svc.MkdirFS(ctx, alice, env.outsideDir, "bad")
	var pfe *tenancy.PathForbiddenError
	require.ErrorAs(t, err, &pfe)
	require.Equal(t, 42007, pfe.GatewayCode())
	require.Equal(t, 1, env.fake.mkdirCalls)

	// Invalid parent inputs.
	_, err = env.svc.MkdirFS(ctx, alice, "", "x")
	require.ErrorIs(t, err, ErrInvalidInput)
	_, err = env.svc.MkdirFS(ctx, alice, "relative/parent", "x")
	require.ErrorIs(t, err, ErrInvalidInput)
	require.Equal(t, 1, env.fake.mkdirCalls)

	// Admin may mkdir outside allowed parent roots.
	res, err = env.svc.MkdirFS(ctx, adminPrincipal("admin"), env.outsideDir, "adminnew")
	require.NoError(t, err)
	require.Equal(t, filepath.Join(env.outsideDir, "adminnew"), res.Path)
	require.Equal(t, 2, env.fake.mkdirCalls)
}

func TestSuggestFSWhitelistAndStreamForcedFalse(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	alice := memberPrincipal("alice")
	root := env.allowedDir + "/proj1"
	res, err := env.svc.SuggestFS(ctx, alice, []string{root}, "main", 10)
	require.NoError(t, err)
	require.NotNil(t, res)
	require.Equal(t, 1, env.fake.suggestCalls)
	body := env.fake.suggestBodies[0]
	require.Equal(t, "main", body["query"])
	require.Equal(t, false, body["stream"])
	_, hasStream := body["stream"]
	require.True(t, hasStream)
	require.Equal(t, false, body["follow_gitignore"])
	require.Equal(t, false, body["show_hidden"])
	require.Equal(t, 10, floatToInt(body["limit"]))
	roots, ok := body["roots"].([]any)
	require.True(t, ok)
	require.Equal(t, []any{root}, roots)

	// Lying stream:true in request is ignored; limit is clamped to 200.
	_, err = env.svc.SuggestFS(ctx, alice, []string{root}, "q", 999)
	require.NoError(t, err)
	body = env.fake.suggestBodies[1]
	require.Equal(t, false, body["stream"])
	require.Equal(t, 200, floatToInt(body["limit"]))

	// Out-of-whitelist roots reject the whole request without upstream call.
	for _, roots := range [][]string{
		{env.outsideDir},
		{root, env.outsideDir + "/secret"},
		{"/"},
	} {
		_, err := env.svc.SuggestFS(ctx, alice, roots, "q", 10)
		require.Error(t, err)
		var pfe *tenancy.PathForbiddenError
		require.ErrorAs(t, err, &pfe)
		require.Equal(t, 42007, pfe.GatewayCode())
	}
	require.Equal(t, 2, env.fake.suggestCalls)

	// Relative root rejected.
	_, err = env.svc.SuggestFS(ctx, alice, []string{"relative/path"}, "q", 10)
	require.Error(t, err)
	require.Equal(t, 2, env.fake.suggestCalls)
}

func TestSuggestFSDefaultsRootsForNonAdmin(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	alice := memberPrincipal("alice")

	_, err := env.svc.SuggestFS(ctx, alice, nil, "q", 0)
	require.NoError(t, err)
	require.Equal(t, 1, env.fake.suggestCalls)
	body := env.fake.suggestBodies[0]
	require.Equal(t, 50, floatToInt(body["limit"]))
	roots, ok := body["roots"].([]any)
	require.True(t, ok)
	require.NotEmpty(t, roots)
	require.Equal(t, []any{env.allowedDir}, roots)
	for _, r := range roots {
		s, _ := r.(string)
		require.True(t, strings.HasPrefix(s, env.allowedDir))
	}

	// Authorized project roots outside AllowedParentRoots join the default set.
	projectRoot := env.outsideDir + "/secret"
	env.fake.addWorkspace(fakeWorkspace{ID: "wd_secret", Root: projectRoot, Name: "Secret"})
	env.grant("wd_secret", "alice", tenancy.RoleViewer)
	_, err = env.svc.SuggestFS(ctx, alice, []string{}, "q", 5)
	require.NoError(t, err)
	body = env.fake.suggestBodies[1]
	roots, _ = body["roots"].([]any)
	require.Contains(t, roots, any(env.allowedDir))
	require.Contains(t, roots, any(projectRoot))

	// Admin with empty roots uses configured allowed parent roots.
	_, err = env.svc.SuggestFS(ctx, adminPrincipal("admin"), nil, "q", 5)
	require.NoError(t, err)
	body = env.fake.suggestBodies[2]
	roots, _ = body["roots"].([]any)
	require.Equal(t, []any{env.allowedDir}, roots)

	// No allowed roots at all -> PathForbidden for non-admin.
	emptyPolicy, perr := tenancy.NewPathPolicy(nil)
	require.NoError(t, perr)
	env.svc.policy = emptyPolicy
	_, err = env.svc.SuggestFS(ctx, memberPrincipal("nobody"), nil, "q", 5)
	var pfe *tenancy.PathForbiddenError
	require.ErrorAs(t, err, &pfe)
}
