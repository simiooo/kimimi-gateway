package projects

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/simiooo/kimimi-gateway/internal/locks"
	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

func TestListProjectsUnclaimedHiddenFromMemberAdminSees(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	claimedRoot := env.allowedDir + "/proj1"
	unclaimedRoot := env.allowedDir + "/proj2"
	env.fake.addWorkspace(fakeWorkspace{ID: "wd_claimed", Root: claimedRoot, Name: "proj1"})
	env.fake.addWorkspace(fakeWorkspace{ID: "wd_unclaimed", Root: unclaimedRoot, Name: "proj2"})
	env.grant("wd_claimed", "alice", tenancy.RoleViewer)

	alice := memberPrincipal("alice")
	list, err := env.svc.ListProjects(ctx, alice, ListOptions{})
	require.NoError(t, err)
	require.Len(t, list, 1)
	require.Equal(t, "wd_claimed", list[0].WorkspaceID)
	require.Equal(t, "viewer", list[0].MyRole)
	require.True(t, list[0].IsMember)
	require.True(t, list[0].Claimed)
	require.False(t, list[0].Unclaimed)
	require.False(t, list[0].Archived)

	// Non-member sees nothing.
	bobList, err := env.svc.ListProjects(ctx, memberPrincipal("bob"), ListOptions{})
	require.NoError(t, err)
	require.Empty(t, bobList)

	// Admin sees both; unclaimed flagged claimed=false/unclaimed=true.
	admin := adminPrincipal("admin")
	adminList, err := env.svc.ListProjects(ctx, admin, ListOptions{})
	require.NoError(t, err)
	require.Len(t, adminList, 2)
	byID := map[string]ProjectSummary{}
	for _, p := range adminList {
		byID[p.WorkspaceID] = p
	}
	require.False(t, byID["wd_unclaimed"].Claimed)
	require.True(t, byID["wd_unclaimed"].Unclaimed)
	require.Equal(t, "admin", byID["wd_unclaimed"].MyRole)
	require.False(t, byID["wd_unclaimed"].IsMember)
	require.True(t, byID["wd_claimed"].Claimed)
	require.Equal(t, "admin", byID["wd_claimed"].MyRole)
}

func TestListProjectsArchivedFilterAndQuery(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	env.fake.addWorkspace(fakeWorkspace{ID: "wd_a", Root: env.allowedDir + "/proj1", Name: "Alpha"})
	env.fake.addWorkspace(fakeWorkspace{ID: "wd_b", Root: env.allowedDir + "/proj2", Name: "Beta"})
	env.grant("wd_a", "alice", tenancy.RoleOwner)
	env.grant("wd_b", "alice", tenancy.RoleOwner)
	alice := memberPrincipal("alice")

	// Custom name override and sort by meta updated_at desc.
	_, err := env.st.SQLDB().ExecContext(ctx,
		`INSERT INTO project_meta (workspace_id, archived, custom_name, created_at_ms, updated_at_ms)
		 VALUES ('wd_a', 0, 'Zebra Custom', 1, 500)`)
	require.NoError(t, err)
	_, err = env.st.SQLDB().ExecContext(ctx,
		`INSERT INTO project_meta (workspace_id, archived, custom_name, created_at_ms, updated_at_ms)
		 VALUES ('wd_b', 0, NULL, 1, 300)`)
	require.NoError(t, err)

	list, err := env.svc.ListProjects(ctx, alice, ListOptions{})
	require.NoError(t, err)
	require.Len(t, list, 2)
	require.Equal(t, "wd_a", list[0].WorkspaceID)
	require.Equal(t, "Zebra Custom", list[0].Name)
	require.Equal(t, "Beta", list[1].Name)

	// Query filtering matches custom name and root.
	filtered, err := env.svc.ListProjects(ctx, alice, ListOptions{Query: "zebra"})
	require.NoError(t, err)
	require.Len(t, filtered, 1)
	require.Equal(t, "wd_a", filtered[0].WorkspaceID)

	byRoot, err := env.svc.ListProjects(ctx, alice, ListOptions{Query: "proj2"})
	require.NoError(t, err)
	require.Len(t, byRoot, 1)
	require.Equal(t, "wd_b", byRoot[0].WorkspaceID)

	// Archive hides by default, include_archived exposes with archived=true.
	_, err = env.svc.ArchiveProject(ctx, alice, "wd_b")
	require.NoError(t, err)
	list, err = env.svc.ListProjects(ctx, alice, ListOptions{})
	require.NoError(t, err)
	require.Len(t, list, 1)
	require.Equal(t, "wd_a", list[0].WorkspaceID)

	list, err = env.svc.ListProjects(ctx, alice, ListOptions{IncludeArchived: true})
	require.NoError(t, err)
	require.Len(t, list, 2)
	for _, p := range list {
		if p.WorkspaceID == "wd_b" {
			require.True(t, p.Archived)
		}
	}
}

func TestListProjectsActivityCounter(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	env.fake.addWorkspace(fakeWorkspace{ID: "wd_a", Root: env.allowedDir + "/proj1", Name: "A"})
	env.fake.addWorkspace(fakeWorkspace{ID: "wd_b", Root: env.allowedDir + "/proj2", Name: "B"})
	env.grant("wd_a", "alice", tenancy.RoleOwner)
	env.grant("wd_b", "alice", tenancy.RoleOwner)

	// Default (no counter injected) yields zeros.
	list, err := env.svc.ListProjects(ctx, memberPrincipal("alice"), ListOptions{})
	require.NoError(t, err)
	require.Len(t, list, 2)
	for _, p := range list {
		require.Zero(t, p.BusySessionCount)
		require.Zero(t, p.PendingInteractionCount)
	}

	env.svc.activity = func(_ context.Context, wsID string) (int, int, error) {
		if wsID == "wd_a" {
			return 3, 2, nil
		}
		if wsID == "wd_b" {
			return 0, 0, errors.New("counter failure")
		}
		return 0, 0, nil
	}
	list, err = env.svc.ListProjects(ctx, memberPrincipal("alice"), ListOptions{})
	require.NoError(t, err)
	byID := map[string]ProjectSummary{}
	for _, p := range list {
		byID[p.WorkspaceID] = p
	}
	require.Equal(t, 3, byID["wd_a"].BusySessionCount)
	require.Equal(t, 2, byID["wd_a"].PendingInteractionCount)
	require.NotNil(t, byID["wd_a"].AggregateActivity)
	require.Equal(t, 3, byID["wd_a"].AggregateActivity.Running)
	require.Equal(t, 2, byID["wd_a"].AggregateActivity.Approvals)
	require.Equal(t, "approval", byID["wd_a"].IconBadge)
	require.Zero(t, byID["wd_b"].BusySessionCount)
	require.Zero(t, byID["wd_b"].PendingInteractionCount)
}

func TestListProjectsBatchChunkingOver200(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	const total = 210
	for i := 0; i < total; i++ {
		id := "wd_bulk_" + pad4(i)
		env.fake.addWorkspace(fakeWorkspace{ID: id, Root: env.allowedDir + "/proj1", Name: "Bulk " + pad4(i)})
	}
	env.grant("wd_bulk_0000", "alice", tenancy.RoleOwner)
	env.grant("wd_bulk_0209", "alice", tenancy.RoleOwner)

	list, err := env.svc.ListProjects(ctx, memberPrincipal("alice"), ListOptions{})
	require.NoError(t, err)
	require.Len(t, list, 2)

	adminList, err := env.svc.ListProjects(ctx, adminPrincipal("admin"), ListOptions{})
	require.NoError(t, err)
	require.Len(t, adminList, total)
}

func TestGetProjectDetailPermissionAndTrust(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	root := env.allowedDir + "/proj1"
	extra := env.allowedDir + "/extra1"
	env.fake.addWorkspace(fakeWorkspace{ID: "wd_a", Root: root, Name: "Alpha", AdditionalDirs: []string{extra}})
	env.fake.trust["wd_a"] = true
	env.addUser("bob", "bobuser")
	env.grant("wd_a", "alice", tenancy.RoleViewer)
	env.grant("wd_a", "bob", tenancy.RoleEditor)

	detail, err := env.svc.GetProject(ctx, memberPrincipal("alice"), "wd_a")
	require.NoError(t, err)
	require.Equal(t, "wd_a", detail.WorkspaceID)
	require.Equal(t, "viewer", detail.MyRole)
	require.Equal(t, 2, detail.MemberCount)
	require.Equal(t, "managed", detail.Kind)
	require.Equal(t, []string{extra}, detail.AdditionalDirs)
	require.NotNil(t, detail.Trusted)
	require.True(t, *detail.Trusted)

	// Non-member denied.
	_, err = env.svc.GetProject(ctx, memberPrincipal("charlie"), "wd_a")
	require.ErrorIs(t, err, ErrTenantForbidden)

	// Unclaimed workspace denied for non-admin, visible for admin.
	env.fake.addWorkspace(fakeWorkspace{ID: "wd_unclaimed", Root: env.allowedDir + "/proj2", Name: "TUI"})
	_, err = env.svc.GetProject(ctx, memberPrincipal("alice"), "wd_unclaimed")
	require.ErrorIs(t, err, ErrTenantForbidden)
	unclaimed, err := env.svc.GetProject(ctx, adminPrincipal("admin"), "wd_unclaimed")
	require.NoError(t, err)
	require.False(t, unclaimed.Claimed)
	require.True(t, unclaimed.Unclaimed)

	// Trust read failure is tolerated (field omitted).
	env.fake.mu.Lock()
	env.fake.failTrust = true
	env.fake.mu.Unlock()
	detail2, err := env.svc.GetProject(ctx, memberPrincipal("alice"), "wd_a")
	require.NoError(t, err)
	require.Nil(t, detail2.Trusted)

	// Unknown workspace for admin -> ErrWorkspaceNotFound.
	_, err = env.svc.GetProject(ctx, adminPrincipal("admin"), "wd_missing")
	require.ErrorIs(t, err, ErrWorkspaceNotFound)
}

func TestCreateProjectMultiFolderSuccess(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	root := env.allowedDir + "/proj1"
	extra1 := env.allowedDir + "/extra1"
	extra2 := env.allowedDir + "/extra2"
	alice := memberPrincipal("alice")

	summary, err := env.svc.CreateProject(ctx, alice, CreateProjectInput{
		Root:           root,
		Name:           "My Project",
		AdditionalDirs: []string{extra1, extra2},
	})
	require.NoError(t, err)
	require.NotEmpty(t, summary.WorkspaceID)
	require.Equal(t, "My Project", summary.Name)
	require.Equal(t, "owner", summary.MyRole)
	require.True(t, summary.IsMember)
	require.True(t, summary.Claimed)
	require.False(t, summary.Unclaimed)
	require.Equal(t, root, summary.Root)
	require.Equal(t, []string{extra1, extra2}, summary.AdditionalDirs)
	require.False(t, summary.ExistingSessionsCwdUnchanged)

	require.Equal(t, 1, env.fake.createRequests)
	require.Equal(t, 1, env.fake.createCalls)
	createCall := env.fake.callsFor("POST", "/api/v1/workspaces")
	require.Len(t, createCall, 1)
	require.Equal(t, root, createCall[0].Body["root"])
	require.Equal(t, "My Project", createCall[0].Body["name"])
	dirs, ok := createCall[0].Body["additional_dirs"].([]any)
	require.True(t, ok)
	require.Equal(t, []any{extra1, extra2}, dirs)
	_, hasIdem := createCall[0].Body["idempotency_key"]
	require.False(t, hasIdem)

	// Creator became owner in project_members.
	role, found, err := env.acl.ProjectMembership(ctx, summary.WorkspaceID, "alice")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, tenancy.RoleOwner, role)

	// Shows up in ListProjects.
	list, err := env.svc.ListProjects(ctx, alice, ListOptions{})
	require.NoError(t, err)
	require.Len(t, list, 1)
	require.Equal(t, summary.WorkspaceID, list[0].WorkspaceID)
}

func TestCreateProjectDuplicateDirsRejected(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	root := env.allowedDir + "/proj1"
	extra1 := env.allowedDir + "/extra1"
	alice := memberPrincipal("alice")

	_, err := env.svc.CreateProject(ctx, alice, CreateProjectInput{
		Root:           root,
		AdditionalDirs: []string{extra1, extra1},
	})
	require.ErrorIs(t, err, ErrDuplicateDir)
	var dup *DuplicateDirError
	require.ErrorAs(t, err, &dup)
	require.Equal(t, 1, dup.Index)
	require.Equal(t, 0, env.fake.createRequests)

	_, err = env.svc.CreateProject(ctx, alice, CreateProjectInput{
		Root:           root,
		AdditionalDirs: []string{root},
	})
	require.ErrorIs(t, err, ErrDuplicateDir)
	require.Equal(t, 0, env.fake.createRequests)
}

func TestCreateProjectMissingAndNotDirectory(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	alice := memberPrincipal("alice")

	_, err := env.svc.CreateProject(ctx, alice, CreateProjectInput{Root: env.allowedDir + "/nope"})
	require.ErrorIs(t, err, ErrDirNotFound)

	filePath := env.allowedDir + "/file.txt"
	require.NoError(t, os.WriteFile(filePath, []byte("x"), 0o644))
	_, err = env.svc.CreateProject(ctx, alice, CreateProjectInput{Root: filePath})
	require.ErrorIs(t, err, ErrDirNotDirectory)

	// Additional dirs must exist and be directories too.
	_, err = env.svc.CreateProject(ctx, alice, CreateProjectInput{
		Root:           env.allowedDir + "/proj1",
		AdditionalDirs: []string{env.allowedDir + "/missing-extra"},
	})
	require.ErrorIs(t, err, ErrDirNotFound)
	_, err = env.svc.CreateProject(ctx, alice, CreateProjectInput{
		Root:           env.allowedDir + "/proj1",
		AdditionalDirs: []string{filePath},
	})
	require.ErrorIs(t, err, ErrDirNotDirectory)
	require.Equal(t, 0, env.fake.createRequests)
}

func TestCreateProjectWhitelistAndAdminAssignOwner(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	alice := memberPrincipal("alice")

	// Non-admin root outside allowed parent roots -> 42007 PathForbidden.
	_, err := env.svc.CreateProject(ctx, alice, CreateProjectInput{Root: env.outsideDir})
	var pfe *tenancy.PathForbiddenError
	require.ErrorAs(t, err, &pfe)
	require.Equal(t, tenancy.CodePathForbidden, pfe.GatewayCode())
	require.Equal(t, 0, env.fake.createRequests)

	// Non-admin additional dir outside allowed roots -> 42007.
	_, err = env.svc.CreateProject(ctx, alice, CreateProjectInput{
		Root:           env.allowedDir + "/proj1",
		AdditionalDirs: []string{env.outsideDir + "/secret"},
	})
	require.ErrorAs(t, err, &pfe)
	require.Equal(t, 0, env.fake.createRequests)

	// Relative root rejected.
	_, err = env.svc.CreateProject(ctx, alice, CreateProjectInput{Root: "relative/path"})
	require.ErrorIs(t, err, ErrInvalidInput)

	// Admin may create any valid directory and assign another owner + members.
	admin := adminPrincipal("admin")
	summary, err := env.svc.CreateProject(ctx, admin, CreateProjectInput{
		Root:           env.outsideDir + "/secret",
		OwnerUserID:    "bob",
		Members:        map[string]tenancy.Role{"bob": tenancy.RoleViewer, "carol": tenancy.RoleEditor},
		IdempotencyKey: "",
	})
	require.NoError(t, err)
	require.Equal(t, "admin", summary.MyRole)
	require.Equal(t, 1, env.fake.createRequests)
	roles, err := env.svc.loadProjectRoles(ctx, summary.WorkspaceID)
	require.NoError(t, err)
	require.Equal(t, tenancy.RoleOwner, roles["bob"])
	require.Equal(t, tenancy.RoleEditor, roles["carol"])

	// Invalid member role rejected before upstream.
	_, err = env.svc.CreateProject(ctx, admin, CreateProjectInput{
		Root:    env.outsideDir,
		Members: map[string]tenancy.Role{"dave": tenancy.Role("superuser")},
	})
	require.ErrorIs(t, err, tenancy.ErrInvalidRole)
	require.Equal(t, 1, env.fake.createRequests)
}

func TestCreateProjectCreateRootIfMissing(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	newRoot := env.allowedDir + "/freshproj"
	alice := memberPrincipal("alice")

	_, err := env.svc.CreateProject(ctx, alice, CreateProjectInput{Root: newRoot})
	require.ErrorIs(t, err, ErrDirNotFound)
	require.Equal(t, 0, env.fake.createRequests)

	summary, err := env.svc.CreateProject(ctx, alice, CreateProjectInput{Root: newRoot, CreateRootIfMissing: true})
	require.NoError(t, err)
	require.Equal(t, newRoot, summary.Root)
	info, statErr := os.Stat(newRoot)
	require.NoError(t, statErr)
	require.True(t, info.IsDir())
	require.Equal(t, 1, env.fake.createRequests)
}

func TestCreateProjectIdempotencySequentialReplayAndMismatch(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	alice := memberPrincipal("alice")
	input := CreateProjectInput{
		Root:           env.allowedDir + "/proj1",
		Name:           "Idem",
		IdempotencyKey: "idem-key-1",
	}
	first, err := env.svc.CreateProject(ctx, alice, input)
	require.NoError(t, err)
	env.advance(100)
	second, err := env.svc.CreateProject(ctx, alice, input)
	require.NoError(t, err)
	require.Equal(t, first.WorkspaceID, second.WorkspaceID)
	require.Equal(t, 1, env.fake.createRequests)
	require.Equal(t, 1, env.fake.createCalls)

	// Upstream idempotency_key passed as a fixed derived value.
	call := env.fake.callsFor("POST", "/api/v1/workspaces")[0]
	upstreamKey, _ := call.Body["idempotency_key"].(string)
	require.True(t, strings.HasPrefix(upstreamKey, "gw-"))
	require.Len(t, upstreamKey, len("gw-")+64)

	// Same key with a different body -> 42002 (store.ErrIdempotencyKeyReused).
	mismatch := CreateProjectInput{
		Root:           env.allowedDir + "/proj2",
		Name:           "Different",
		IdempotencyKey: "idem-key-1",
	}
	_, err = env.svc.CreateProject(ctx, alice, mismatch)
	require.ErrorIs(t, err, store.ErrIdempotencyKeyReused)
	require.Equal(t, 1, env.fake.createRequests)

	// A different key creates a second workspace.
	_, err = env.svc.CreateProject(ctx, alice, CreateProjectInput{
		Root:           env.allowedDir + "/proj2",
		IdempotencyKey: "idem-key-2",
	})
	require.NoError(t, err)
	require.Equal(t, 2, env.fake.createRequests)
}

func TestCreateProjectIdempotencyConcurrent(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	alice := memberPrincipal("alice")
	input := CreateProjectInput{
		Root:           env.allowedDir + "/proj1",
		Name:           "Concurrent",
		IdempotencyKey: "idem-concurrent",
	}
	const workers = 10
	type result struct {
		summary *ProjectSummary
		err     error
	}
	results := make(chan result, workers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			s, err := env.svc.CreateProject(ctx, alice, input)
			results <- result{summary: s, err: err}
		}()
	}
	close(start)
	wg.Wait()
	close(results)

	ids := map[string]bool{}
	for r := range results {
		require.NoError(t, r.err)
		require.NotNil(t, r.summary)
		ids[r.summary.WorkspaceID] = true
	}
	require.Len(t, ids, 1)
	require.Equal(t, 1, env.fake.createRequests)
	require.Equal(t, 1, env.fake.createCalls)
}

func TestUpdateProjectEditorAllowedViewerForbidden(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	root := env.allowedDir + "/proj1"
	extra1 := env.allowedDir + "/extra1"
	extra2 := env.allowedDir + "/extra2"
	env.fake.addWorkspace(fakeWorkspace{ID: "wd_a", Root: root, Name: "Alpha"})
	env.grant("wd_a", "alice", tenancy.RoleOwner)
	env.grant("wd_a", "bob", tenancy.RoleEditor)
	env.grant("wd_a", "carol", tenancy.RoleViewer)

	bob := memberPrincipal("bob")
	dirs := []string{extra1, extra2}
	summary, err := env.svc.UpdateProject(ctx, bob, "wd_a", UpdateProjectInput{AdditionalDirs: &dirs})
	require.NoError(t, err)
	require.Equal(t, []string{extra1, extra2}, summary.AdditionalDirs)
	require.Equal(t, "editor", summary.MyRole)
	require.Equal(t, 1, env.fake.patchCalls)
	patchCall := env.fake.callsFor("PATCH", "/api/v1/workspaces/wd_a")[0]
	_, hasName := patchCall.Body["name"]
	require.False(t, hasName)
	gotDirs, ok := patchCall.Body["additional_dirs"].([]any)
	require.True(t, ok)
	require.Equal(t, []any{extra1, extra2}, gotDirs)

	// Viewer cannot edit dirs/name.
	_, err = env.svc.UpdateProject(ctx, memberPrincipal("carol"), "wd_a", UpdateProjectInput{Name: strPtr("Nope")})
	require.ErrorIs(t, err, ErrTenantForbidden)
	// Non-member denied.
	_, err = env.svc.UpdateProject(ctx, memberPrincipal("dave"), "wd_a", UpdateProjectInput{Name: strPtr("Nope")})
	require.ErrorIs(t, err, ErrTenantForbidden)
	require.Equal(t, 1, env.fake.patchCalls)

	// Invalid input: neither field, empty name, duplicate dirs.
	_, err = env.svc.UpdateProject(ctx, bob, "wd_a", UpdateProjectInput{})
	require.ErrorIs(t, err, ErrInvalidInput)
	_, err = env.svc.UpdateProject(ctx, bob, "wd_a", UpdateProjectInput{Name: strPtr("   ")})
	require.ErrorIs(t, err, ErrInvalidInput)
	dupDirs := []string{root}
	_, err = env.svc.UpdateProject(ctx, bob, "wd_a", UpdateProjectInput{AdditionalDirs: &dupDirs})
	require.ErrorIs(t, err, ErrDuplicateDir)
	dupDirs2 := []string{extra1, extra1}
	_, err = env.svc.UpdateProject(ctx, bob, "wd_a", UpdateProjectInput{AdditionalDirs: &dupDirs2})
	require.ErrorIs(t, err, ErrDuplicateDir)
	require.Equal(t, 1, env.fake.patchCalls)

	// Name update works.
	summary, err = env.svc.UpdateProject(ctx, bob, "wd_a", UpdateProjectInput{Name: strPtr("Renamed")})
	require.NoError(t, err)
	require.Equal(t, "Renamed", summary.Name)
	require.Equal(t, 2, env.fake.patchCalls)

	// Clearing additional_dirs sends an explicit empty array.
	empty := []string{}
	summary, err = env.svc.UpdateProject(ctx, bob, "wd_a", UpdateProjectInput{AdditionalDirs: &empty})
	require.NoError(t, err)
	require.Empty(t, summary.AdditionalDirs)
	require.Equal(t, 3, env.fake.patchCalls)
	emptyCall := env.fake.callsFor("PATCH", "/api/v1/workspaces/wd_a")[2]
	emptyDirs, ok := emptyCall.Body["additional_dirs"].([]any)
	require.True(t, ok)
	require.Empty(t, emptyDirs)
}

func strPtr(s string) *string { return &s }

func TestUpdateProjectMetadataRevConflict(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	env.fake.addWorkspace(fakeWorkspace{ID: "wd_a", Root: env.allowedDir + "/proj1", Name: "Alpha"})
	env.grant("wd_a", "alice", tenancy.RoleOwner)
	alice := memberPrincipal("alice")

	// First update initializes project_meta.updated_at_ms to current clock.
	_, err := env.svc.UpdateProject(ctx, alice, "wd_a", UpdateProjectInput{Name: strPtr("First")})
	require.NoError(t, err)
	meta, _, err := env.svc.loadMeta(ctx, "wd_a")
	require.NoError(t, err)
	require.Equal(t, env.clockNow().UnixMilli(), meta.UpdatedAtMs)

	// A second update without a version check advances the metadata revision.
	staleRev := meta.UpdatedAtMs
	env.advance(500)
	_, err = env.svc.UpdateProject(ctx, alice, "wd_a", UpdateProjectInput{Name: strPtr("Second")})
	require.NoError(t, err)

	// Stale expected rev conflicts with 42005/409.
	_, err = env.svc.UpdateProject(ctx, alice, "wd_a", UpdateProjectInput{
		Name:        strPtr("Stale"),
		MetadataRev: &staleRev,
	})
	var mce *locks.MetadataConflictError
	require.ErrorAs(t, err, &mce)
	require.Equal(t, 42005, mce.GatewayCode())
	require.Equal(t, 409, mce.HTTPStatus())
	require.Equal(t, 2, env.fake.patchCalls)

	// Correct expected rev succeeds and bumps meta revision.
	meta2, _, err := env.svc.loadMeta(ctx, "wd_a")
	require.NoError(t, err)
	require.Greater(t, meta2.UpdatedAtMs, staleRev)
	currentRev := meta2.UpdatedAtMs
	env.advance(500)
	summary, err := env.svc.UpdateProject(ctx, alice, "wd_a", UpdateProjectInput{
		Name:        strPtr("Third"),
		MetadataRev: &currentRev,
	})
	require.NoError(t, err)
	require.Equal(t, "Third", summary.Name)
	require.Equal(t, 3, env.fake.patchCalls)
	meta3, _, err := env.svc.loadMeta(ctx, "wd_a")
	require.NoError(t, err)
	require.Greater(t, meta3.UpdatedAtMs, currentRev)
}

func TestUpdateProjectIdempotencyReplay(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	env.fake.addWorkspace(fakeWorkspace{ID: "wd_a", Root: env.allowedDir + "/proj1", Name: "Alpha"})
	env.grant("wd_a", "alice", tenancy.RoleOwner)
	alice := memberPrincipal("alice")

	in := UpdateProjectInput{Name: strPtr("Once"), IdempotencyKey: "upd-key"}
	first, err := env.svc.UpdateProject(ctx, alice, "wd_a", in)
	require.NoError(t, err)
	second, err := env.svc.UpdateProject(ctx, alice, "wd_a", in)
	require.NoError(t, err)
	require.Equal(t, first.Name, second.Name)
	require.Equal(t, 1, env.fake.patchCalls)

	_, err = env.svc.UpdateProject(ctx, alice, "wd_a", UpdateProjectInput{Name: strPtr("Other"), IdempotencyKey: "upd-key"})
	require.ErrorIs(t, err, store.ErrIdempotencyKeyReused)
	require.Equal(t, 1, env.fake.patchCalls)

	// Replay with an idempotency key combined with metadata_rev returns the
	// cached result instead of tripping on the bumped revision.
	meta, _, err := env.svc.loadMeta(ctx, "wd_a")
	require.NoError(t, err)
	rev := meta.UpdatedAtMs
	env.advance(100)
	inRev := UpdateProjectInput{Name: strPtr("WithRev"), MetadataRev: &rev, IdempotencyKey: "upd-rev-key"}
	firstRev, err := env.svc.UpdateProject(ctx, alice, "wd_a", inRev)
	require.NoError(t, err)
	secondRev, err := env.svc.UpdateProject(ctx, alice, "wd_a", inRev)
	require.NoError(t, err)
	require.Equal(t, firstRev.Name, secondRev.Name)
	require.Equal(t, 2, env.fake.patchCalls)
}

func TestSetPrimaryDirNewPathPatchesBeforePrimary(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	oldRoot := env.allowedDir + "/proj1"
	newRoot := env.allowedDir + "/proj3"
	env.fake.addWorkspace(fakeWorkspace{ID: "wd_a", Root: oldRoot, Name: "Alpha"})
	env.grant("wd_a", "alice", tenancy.RoleOwner)
	env.grant("wd_a", "bob", tenancy.RoleEditor)

	summary, err := env.svc.SetPrimaryDir(ctx, memberPrincipal("bob"), "wd_a", newRoot)
	require.NoError(t, err)
	require.Equal(t, newRoot, summary.Root)
	require.Contains(t, summary.AdditionalDirs, oldRoot)
	require.NotContains(t, summary.AdditionalDirs, newRoot)
	require.True(t, summary.ExistingSessionsCwdUnchanged)

	// JSON contract field existing_sessions_cwd_unchanged=true.
	raw, err := json.Marshal(summary)
	require.NoError(t, err)
	require.Contains(t, string(raw), `"existing_sessions_cwd_unchanged":true`)

	env.fake.mu.Lock()
	events := append([]string{}, env.fake.patchEvents...)
	patchCalls := env.fake.patchCalls
	primaryCalls := env.fake.primaryCalls
	env.fake.mu.Unlock()
	require.Equal(t, []string{"patch", "primary"}, events)
	require.Equal(t, 1, patchCalls)
	require.Equal(t, 1, primaryCalls)

	patchCall := env.fake.callsFor("PATCH", "/api/v1/workspaces/wd_a")[0]
	dirs, ok := patchCall.Body["additional_dirs"].([]any)
	require.True(t, ok)
	require.Contains(t, dirs, any(newRoot))
	primaryCall := env.fake.callsFor("POST", "/api/v1/workspaces/wd_a/primary")[0]
	require.Equal(t, newRoot, primaryCall.Body["path"])
}

func TestSetPrimaryDirExistingAdditionalSkipsPatch(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	root := env.allowedDir + "/proj1"
	extra := env.allowedDir + "/proj2"
	env.fake.addWorkspace(fakeWorkspace{ID: "wd_a", Root: root, Name: "Alpha", AdditionalDirs: []string{extra}})
	env.grant("wd_a", "alice", tenancy.RoleOwner)
	alice := memberPrincipal("alice")

	summary, err := env.svc.SetPrimaryDir(ctx, alice, "wd_a", extra)
	require.NoError(t, err)
	require.Equal(t, extra, summary.Root)
	require.Contains(t, summary.AdditionalDirs, root)
	require.True(t, summary.ExistingSessionsCwdUnchanged)
	require.Equal(t, 0, env.fake.patchCalls)
	require.Equal(t, 1, env.fake.primaryCalls)

	// Setting the same primary again is accepted and stays patch-free.
	summary, err = env.svc.SetPrimaryDir(ctx, alice, "wd_a", extra)
	require.NoError(t, err)
	require.Equal(t, extra, summary.Root)
	require.Equal(t, 0, env.fake.patchCalls)
	require.Equal(t, 2, env.fake.primaryCalls)
}

func TestSetPrimaryDirPermissionsValidationAndImplicit(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	root := env.allowedDir + "/proj1"
	env.fake.addWorkspace(fakeWorkspace{ID: "wd_a", Root: root, Name: "Alpha"})
	env.fake.addWorkspace(fakeWorkspace{ID: "wd_impl", Root: env.allowedDir + "/proj2", Name: "Implicit", Kind: "implicit"})
	env.grant("wd_a", "alice", tenancy.RoleOwner)
	env.grant("wd_a", "carol", tenancy.RoleViewer)
	env.grant("wd_impl", "alice", tenancy.RoleOwner)

	// Viewer forbidden.
	_, err := env.svc.SetPrimaryDir(ctx, memberPrincipal("carol"), "wd_a", env.allowedDir+"/proj2")
	require.ErrorIs(t, err, ErrTenantForbidden)
	// Non-member forbidden.
	_, err = env.svc.SetPrimaryDir(ctx, memberPrincipal("dave"), "wd_a", env.allowedDir+"/proj2")
	require.ErrorIs(t, err, ErrTenantForbidden)
	// Nonexistent dir rejected locally.
	_, err = env.svc.SetPrimaryDir(ctx, memberPrincipal("alice"), "wd_a", env.allowedDir+"/does-not-exist")
	require.ErrorIs(t, err, ErrDirNotFound)
	// Non-admin outside whitelist -> PathForbidden.
	_, err = env.svc.SetPrimaryDir(ctx, memberPrincipal("alice"), "wd_a", env.outsideDir)
	var pfe *tenancy.PathForbiddenError
	require.ErrorAs(t, err, &pfe)
	require.Equal(t, 42007, pfe.GatewayCode())
	require.Equal(t, 0, env.fake.primaryCalls)

	// Implicit workspace rejected upstream with 40941.
	_, err = env.svc.SetPrimaryDir(ctx, memberPrincipal("alice"), "wd_impl", env.allowedDir+"/proj2")
	var ue *UpstreamError
	require.ErrorAs(t, err, &ue)
	require.Equal(t, 40941, ue.Code)
	require.Equal(t, 409, ue.HTTPStatus)
}

func TestArchiveRestoreProjectFlow(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	env.fake.addWorkspace(fakeWorkspace{ID: "wd_a", Root: env.allowedDir + "/proj1", Name: "Alpha"})
	env.fake.addWorkspace(fakeWorkspace{ID: "wd_unclaimed", Root: env.allowedDir + "/proj2", Name: "TUI"})
	env.grant("wd_a", "alice", tenancy.RoleOwner)
	env.grant("wd_a", "bob", tenancy.RoleEditor)
	env.grant("wd_a", "carol", tenancy.RoleViewer)
	alice := memberPrincipal("alice")

	// Non-owner roles forbidden.
	for _, p := range []tenancy.Principal{memberPrincipal("bob"), memberPrincipal("carol"), memberPrincipal("dave")} {
		_, err := env.svc.ArchiveProject(ctx, p, "wd_a")
		require.ErrorIs(t, err, ErrTenantForbidden)
	}

	res, err := env.svc.ArchiveProject(ctx, alice, "wd_a")
	require.NoError(t, err)
	require.Equal(t, "wd_a", res.WorkspaceID)
	require.True(t, res.Archived)
	require.True(t, res.Changed)

	// Idempotent second archive -> changed=false.
	res, err = env.svc.ArchiveProject(ctx, alice, "wd_a")
	require.NoError(t, err)
	require.True(t, res.Archived)
	require.False(t, res.Changed)

	// Default list hides archived; include_archived returns archived=true.
	list, err := env.svc.ListProjects(ctx, alice, ListOptions{})
	require.NoError(t, err)
	require.Empty(t, list)
	list, err = env.svc.ListProjects(ctx, alice, ListOptions{IncludeArchived: true})
	require.NoError(t, err)
	require.Len(t, list, 1)
	require.True(t, list[0].Archived)

	// Writes rejected while archived.
	err = env.svc.EnsureProjectCanAcceptWrites(ctx, "wd_a")
	require.ErrorIs(t, err, ErrProjectArchived)

	// Restore flips back and is idempotent.
	res, err = env.svc.RestoreProject(ctx, alice, "wd_a")
	require.NoError(t, err)
	require.False(t, res.Archived)
	require.True(t, res.Changed)
	res, err = env.svc.RestoreProject(ctx, alice, "wd_a")
	require.NoError(t, err)
	require.False(t, res.Changed)
	require.NoError(t, env.svc.EnsureProjectCanAcceptWrites(ctx, "wd_a"))
	list, err = env.svc.ListProjects(ctx, alice, ListOptions{})
	require.NoError(t, err)
	require.Len(t, list, 1)

	// Admin can archive an unclaimed project; non-admin cannot.
	_, err = env.svc.ArchiveProject(ctx, memberPrincipal("dave"), "wd_unclaimed")
	require.ErrorIs(t, err, ErrTenantForbidden)
	res, err = env.svc.ArchiveProject(ctx, adminPrincipal("admin"), "wd_unclaimed")
	require.NoError(t, err)
	require.True(t, res.Archived)
	_, err = env.svc.RestoreProject(ctx, adminPrincipal("admin"), "wd_unclaimed")
	require.NoError(t, err)

	// Unknown workspace has no meta row -> writes accepted.
	require.NoError(t, env.svc.EnsureProjectCanAcceptWrites(ctx, "wd_unknown"))
	require.ErrorIs(t, env.svc.EnsureProjectCanAcceptWrites(ctx, "  "), ErrInvalidInput)
}

func TestSetPrimaryDirAdminOutsideWhitelist(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	root := env.allowedDir + "/proj1"
	newRoot := env.outsideDir + "/secret"
	env.fake.addWorkspace(fakeWorkspace{ID: "wd_a", Root: root, Name: "Alpha"})
	env.grant("wd_a", "admin", tenancy.RoleOwner)

	summary, err := env.svc.SetPrimaryDir(ctx, adminPrincipal("admin"), "wd_a", newRoot)
	require.NoError(t, err)
	require.Equal(t, newRoot, summary.Root)
	require.True(t, summary.ExistingSessionsCwdUnchanged)
}
