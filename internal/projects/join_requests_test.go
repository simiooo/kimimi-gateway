package projects

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

func TestCreateJoinRequestClaimedProjectAndDuplicatePending(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	ws := "wd_a"
	env.grant(ws, "alice", tenancy.RoleOwner)
	env.addUser("bob", "bobuser")
	bob := memberPrincipal("bob")

	jr, err := env.svc.CreateJoinRequest(ctx, bob, ws, "", "please let me in", "")
	require.NoError(t, err)
	require.NotEmpty(t, jr.ID)
	require.Equal(t, ws, jr.WorkspaceID)
	require.Equal(t, "bob", jr.RequesterUserID)
	require.Equal(t, "viewer", jr.RequestedRole)
	require.Equal(t, "pending", jr.Status)
	require.Equal(t, "please let me in", jr.Message)
	require.Equal(t, "bobuser", jr.Username)
	require.Greater(t, jr.CreatedAtMs, int64(0))

	// Duplicate request is idempotent: same pending row id returned.
	env.advance(100)
	again, err := env.svc.CreateJoinRequest(ctx, bob, ws, "viewer", "repeat", "")
	require.NoError(t, err)
	require.Equal(t, jr.ID, again.ID)
	var count int
	require.NoError(t, env.st.SQLDB().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM join_requests WHERE workspace_id = ? AND requester_user_id = ? AND status = 'pending'`,
		ws, "bob").Scan(&count))
	require.Equal(t, 1, count)
}

func TestCreateJoinRequestIdempotencyKey(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	ws := "wd_a"
	env.grant(ws, "alice", tenancy.RoleOwner)
	bob := memberPrincipal("bob")

	jr, err := env.svc.CreateJoinRequest(ctx, bob, ws, "editor", "hi", "join-key-1")
	require.NoError(t, err)
	again, err := env.svc.CreateJoinRequest(ctx, bob, ws, "editor", "hi", "join-key-1")
	require.NoError(t, err)
	require.Equal(t, jr.ID, again.ID)

	_, err = env.svc.CreateJoinRequest(ctx, bob, ws, "viewer", "different body", "join-key-1")
	require.ErrorIs(t, err, store.ErrIdempotencyKeyReused)
}

func TestCreateJoinRequestConcurrentTenProduceOnePending(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	ws := "wd_a"
	env.grant(ws, "alice", tenancy.RoleOwner)
	bob := memberPrincipal("bob")

	const workers = 10
	type result struct {
		jr  *JoinRequest
		err error
	}
	results := make(chan result, workers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			jr, err := env.svc.CreateJoinRequest(ctx, bob, ws, "viewer", "concurrent", "")
			results <- result{jr: jr, err: err}
		}()
	}
	close(start)
	wg.Wait()
	close(results)

	ids := map[string]bool{}
	for r := range results {
		require.NoError(t, r.err)
		require.NotNil(t, r.jr)
		ids[r.jr.ID] = true
	}
	require.Len(t, ids, 1)

	var count int
	require.NoError(t, env.st.SQLDB().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM join_requests WHERE workspace_id = ? AND requester_user_id = ?`,
		ws, "bob").Scan(&count))
	require.Equal(t, 1, count)

	var status string
	require.NoError(t, env.st.SQLDB().QueryRowContext(ctx,
		`SELECT status FROM join_requests WHERE workspace_id = ? AND requester_user_id = ?`,
		ws, "bob").Scan(&status))
	require.Equal(t, "pending", status)
}

func TestCreateJoinRequestUnclaimedProjectRejected(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	ws := "wd_unclaimed"
	bob := memberPrincipal("bob")

	_, err := env.svc.CreateJoinRequest(ctx, bob, ws, "viewer", "let me in", "")
	require.ErrorIs(t, err, ErrUnclaimedProject)

	// Admin is not blocked by the unclaimed default-admin-only policy.
	jr, err := env.svc.CreateJoinRequest(ctx, adminPrincipal("admin"), ws, "viewer", "admin", "")
	require.NoError(t, err)
	require.Equal(t, "pending", jr.Status)
}

func TestCreateJoinRequestRoleValidationAndAlreadyMember(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	ws := "wd_a"
	env.grant(ws, "alice", tenancy.RoleOwner)
	env.grant(ws, "bob", tenancy.RoleViewer)
	env.grant(ws, "carol", tenancy.RoleEditor)
	bob := memberPrincipal("bob")
	carol := memberPrincipal("carol")

	// Existing viewer already meets viewer requests.
	_, err := env.svc.CreateJoinRequest(ctx, bob, ws, "viewer", "", "")
	require.ErrorIs(t, err, ErrAlreadyMember)
	_, err = env.svc.CreateJoinRequest(ctx, bob, ws, "", "", "")
	require.ErrorIs(t, err, ErrAlreadyMember)
	// Existing editor meets viewer too.
	_, err = env.svc.CreateJoinRequest(ctx, carol, ws, "viewer", "", "")
	require.ErrorIs(t, err, ErrAlreadyMember)

	// Viewer requesting a higher role (editor) is allowed.
	jr, err := env.svc.CreateJoinRequest(ctx, bob, ws, "editor", "promote me", "")
	require.NoError(t, err)
	require.Equal(t, "editor", jr.RequestedRole)
	require.Equal(t, "pending", jr.Status)

	// Owner can never be requested.
	_, err = env.svc.CreateJoinRequest(ctx, memberPrincipal("dave"), ws, "owner", "", "")
	require.ErrorIs(t, err, ErrInvalidInput)
	_, err = env.svc.CreateJoinRequest(ctx, memberPrincipal("dave"), ws, "superuser", "", "")
	require.ErrorIs(t, err, ErrInvalidInput)
	_, err = env.svc.CreateJoinRequest(ctx, memberPrincipal("dave"), "  ", "viewer", "", "")
	require.ErrorIs(t, err, ErrInvalidInput)
}

func TestListJoinRequestsFilterAndMyRequests(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	ws := "wd_a"
	env.grant(ws, "alice", tenancy.RoleOwner)
	env.grant(ws, "eve", tenancy.RoleViewer)
	alice := memberPrincipal("alice")

	bobReq, err := env.svc.CreateJoinRequest(ctx, memberPrincipal("bob"), ws, "viewer", "bob msg", "")
	require.NoError(t, err)
	env.advance(10)
	carolReq, err := env.svc.CreateJoinRequest(ctx, memberPrincipal("carol"), ws, "editor", "carol msg", "")
	require.NoError(t, err)
	env.advance(10)
	_, err = env.svc.RejectJoinRequest(ctx, alice, carolReq.ID)
	require.NoError(t, err)

	all, err := env.svc.ListJoinRequests(ctx, alice, ws, "")
	require.NoError(t, err)
	require.Equal(t, ws, all.WorkspaceID)
	require.Len(t, all.Requests, 2)
	require.Equal(t, carolReq.ID, all.Requests[0].ID) // newest first

	pending, err := env.svc.ListJoinRequests(ctx, alice, ws, "pending")
	require.NoError(t, err)
	require.Len(t, pending.Requests, 1)
	require.Equal(t, bobReq.ID, pending.Requests[0].ID)

	rejected, err := env.svc.ListJoinRequests(ctx, alice, ws, "rejected")
	require.NoError(t, err)
	require.Len(t, rejected.Requests, 1)
	require.Equal(t, carolReq.ID, rejected.Requests[0].ID)

	_, err = env.svc.ListJoinRequests(ctx, alice, ws, "bogus")
	require.ErrorIs(t, err, ErrInvalidInput)

	// Non-owner member cannot list all requests.
	_, err = env.svc.ListJoinRequests(ctx, memberPrincipal("eve"), ws, "")
	require.ErrorIs(t, err, ErrTenantForbidden)
	_, err = env.svc.ListJoinRequests(ctx, memberPrincipal("dave"), ws, "")
	require.ErrorIs(t, err, ErrTenantForbidden)

	// Requesters see only their own requests.
	mine, err := env.svc.ListMyJoinRequests(ctx, memberPrincipal("bob"))
	require.NoError(t, err)
	require.Len(t, mine, 1)
	require.Equal(t, bobReq.ID, mine[0].ID)
	mineCarol, err := env.svc.ListMyJoinRequests(ctx, memberPrincipal("carol"))
	require.NoError(t, err)
	require.Len(t, mineCarol, 1)
	require.Equal(t, carolReq.ID, mineCarol[0].ID)
}

func TestApproveJoinRequestFlowAndIdempotent(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	ws := "wd_a"
	env.grant(ws, "alice", tenancy.RoleOwner)
	alice := memberPrincipal("alice")

	bobReq, err := env.svc.CreateJoinRequest(ctx, memberPrincipal("bob"), ws, "viewer", "pls", "")
	require.NoError(t, err)
	approved, err := env.svc.ApproveJoinRequest(ctx, alice, bobReq.ID)
	require.NoError(t, err)
	require.Equal(t, "approved", approved.Status)
	require.Equal(t, "alice", approved.DecidedBy)
	require.NotNil(t, approved.DecidedAtMs)
	require.Greater(t, *approved.DecidedAtMs, int64(0))
	require.Equal(t, "viewer", approved.RequestedRole)

	role, found, err := env.acl.ProjectMembership(ctx, ws, "bob")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, tenancy.RoleViewer, role)
	require.Contains(t, env.usedAdded(), "bob@"+ws+"=viewer")
	addedCount := len(env.usedAdded())

	// Repeating approve is idempotent and does not add duplicate members/callbacks.
	env.advance(100)
	again, err := env.svc.ApproveJoinRequest(ctx, alice, bobReq.ID)
	require.NoError(t, err)
	require.Equal(t, "approved", again.Status)
	require.Equal(t, len(env.usedAdded()), addedCount)
	var count int
	require.NoError(t, env.st.SQLDB().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM project_members WHERE workspace_id = ? AND user_id = ?`, ws, "bob").Scan(&count))
	require.Equal(t, 1, count)

	// Reject after approve conflicts.
	_, err = env.svc.RejectJoinRequest(ctx, alice, bobReq.ID)
	require.ErrorIs(t, err, ErrJoinRequestAlreadyDecided)

	// Editor request is granted editor role.
	carolReq, err := env.svc.CreateJoinRequest(ctx, memberPrincipal("carol"), ws, "editor", "", "")
	require.NoError(t, err)
	approvedCarol, err := env.svc.ApproveJoinRequest(ctx, alice, carolReq.ID)
	require.NoError(t, err)
	require.Equal(t, "approved", approvedCarol.Status)
	role, found, err = env.acl.ProjectMembership(ctx, ws, "carol")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, tenancy.RoleEditor, role)

	// Reject flow: repeated reject is idempotent, later approve conflicts.
	daveReq, err := env.svc.CreateJoinRequest(ctx, memberPrincipal("dave"), ws, "viewer", "", "")
	require.NoError(t, err)
	rejected, err := env.svc.RejectJoinRequest(ctx, alice, daveReq.ID)
	require.NoError(t, err)
	require.Equal(t, "rejected", rejected.Status)
	rejected2, err := env.svc.RejectJoinRequest(ctx, alice, daveReq.ID)
	require.NoError(t, err)
	require.Equal(t, "rejected", rejected2.Status)
	_, err = env.svc.ApproveJoinRequest(ctx, alice, daveReq.ID)
	require.ErrorIs(t, err, ErrJoinRequestAlreadyDecided)
	role, found, err = env.acl.ProjectMembership(ctx, ws, "dave")
	require.NoError(t, err)
	require.True(t, found) // project is claimed
	require.Equal(t, tenancy.RoleNone, role)
}

func TestApproveJoinRequestDoesNotDowngradeHigherRole(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	ws := "wd_a"
	env.grant(ws, "alice", tenancy.RoleOwner)
	alice := memberPrincipal("alice")

	bobReq, err := env.svc.CreateJoinRequest(ctx, memberPrincipal("bob"), ws, "viewer", "", "")
	require.NoError(t, err)
	// Owner promotes bob to editor before the viewer request is approved.
	_, err = env.svc.PutMember(ctx, alice, ws, "bob", tenancy.RoleEditor)
	require.NoError(t, err)
	addedBefore := len(env.usedAdded())

	approved, err := env.svc.ApproveJoinRequest(ctx, alice, bobReq.ID)
	require.NoError(t, err)
	require.Equal(t, "approved", approved.Status)
	role, found, err := env.acl.ProjectMembership(ctx, ws, "bob")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, tenancy.RoleEditor, role)
	require.Equal(t, addedBefore, len(env.usedAdded()))
}

func TestApproveRejectPermissionAndNotFound(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	ws := "wd_a"
	env.grant(ws, "alice", tenancy.RoleOwner)
	env.grant(ws, "bob", tenancy.RoleEditor)
	env.grant(ws, "carol", tenancy.RoleViewer)

	req, err := env.svc.CreateJoinRequest(ctx, memberPrincipal("dave"), ws, "viewer", "", "")
	require.NoError(t, err)
	for _, p := range []tenancy.Principal{memberPrincipal("bob"), memberPrincipal("carol"), memberPrincipal("eve")} {
		_, err := env.svc.ApproveJoinRequest(ctx, p, req.ID)
		require.ErrorIs(t, err, ErrTenantForbidden)
		_, err = env.svc.RejectJoinRequest(ctx, p, req.ID)
		require.ErrorIs(t, err, ErrTenantForbidden)
	}
	// Admin can decide.
	decided, err := env.svc.ApproveJoinRequest(ctx, adminPrincipal("admin"), req.ID)
	require.NoError(t, err)
	require.Equal(t, "approved", decided.Status)

	_, err = env.svc.ApproveJoinRequest(ctx, adminPrincipal("admin"), "req-missing")
	require.ErrorIs(t, err, ErrJoinRequestNotFound)
	_, err = env.svc.RejectJoinRequest(ctx, adminPrincipal("admin"), "req-missing")
	require.ErrorIs(t, err, ErrJoinRequestNotFound)
	_, err = env.svc.ApproveJoinRequest(ctx, adminPrincipal("admin"), " ")
	require.ErrorIs(t, err, ErrInvalidInput)
}

func TestClaimWorkspaceFlow(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	ws := "wd_unclaimed"
	admin := adminPrincipal("admin")

	// Non-admin cannot claim.
	err := env.svc.ClaimWorkspace(ctx, memberPrincipal("alice"), ws, "bob", nil)
	require.ErrorIs(t, err, ErrTenantForbidden)

	// Invalid inputs.
	err = env.svc.ClaimWorkspace(ctx, admin, " ", "bob", nil)
	require.ErrorIs(t, err, ErrInvalidInput)
	err = env.svc.ClaimWorkspace(ctx, admin, ws, "bob", map[string]tenancy.Role{"carol": tenancy.Role("nope")})
	require.ErrorIs(t, err, tenancy.ErrInvalidRole)

	// Claim with explicit owner and initial members.
	err = env.svc.ClaimWorkspace(ctx, admin, ws, "bob", map[string]tenancy.Role{
		"carol": tenancy.RoleViewer,
		"bob":   tenancy.RoleViewer, // ownerUserID always becomes owner
	})
	require.NoError(t, err)
	roles, err := env.svc.loadProjectRoles(ctx, ws)
	require.NoError(t, err)
	require.Equal(t, tenancy.RoleOwner, roles["bob"])
	require.Equal(t, tenancy.RoleViewer, roles["carol"])

	// Claimed workspace is visible to owner/member in ListProjects.
	env.fake.addWorkspace(fakeWorkspace{ID: ws, Root: env.allowedDir + "/proj1", Name: "Claimed"})
	bobList, err := env.svc.ListProjects(ctx, memberPrincipal("bob"), ListOptions{})
	require.NoError(t, err)
	require.Len(t, bobList, 1)
	require.Equal(t, "owner", bobList[0].MyRole)
	require.True(t, bobList[0].Claimed)
	carolList, err := env.svc.ListProjects(ctx, memberPrincipal("carol"), ListOptions{})
	require.NoError(t, err)
	require.Len(t, carolList, 1)
	require.Equal(t, "viewer", carolList[0].MyRole)

	// Second claim fails with ErrAlreadyClaimed even with different owner.
	err = env.svc.ClaimWorkspace(ctx, admin, ws, "dave", nil)
	require.ErrorIs(t, err, ErrAlreadyClaimed)

	// Empty ownerUserID defaults to the calling admin.
	err = env.svc.ClaimWorkspace(ctx, admin, "wd_unclaimed2", "", nil)
	require.NoError(t, err)
	roles2, err := env.svc.loadProjectRoles(ctx, "wd_unclaimed2")
	require.NoError(t, err)
	require.Equal(t, tenancy.RoleOwner, roles2["admin"])
}

func TestClaimWorkspaceConcurrent20ExactlyOneSuccess(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	ws := "wd_unclaimed_concurrent"
	const workers = 20
	type result struct {
		err error
	}
	results := make(chan result, workers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			err := env.svc.ClaimWorkspace(ctx, adminPrincipal("admin"), ws, fmt.Sprintf("owner-%d", i), nil)
			results <- result{err: err}
		}(i)
	}
	close(start)
	wg.Wait()
	close(results)

	success := 0
	claimed := 0
	for r := range results {
		switch {
		case r.err == nil:
			success++
		case r.err == ErrAlreadyClaimed:
			claimed++
		default:
			t.Fatalf("unexpected claim error: %v", r.err)
		}
	}
	require.Equal(t, 1, success)
	require.Equal(t, workers-1, claimed)

	var memberCount int
	require.NoError(t, env.st.SQLDB().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM project_members WHERE workspace_id = ?`, ws).Scan(&memberCount))
	require.Equal(t, 1, memberCount)
	var ownerCount int
	require.NoError(t, env.st.SQLDB().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM project_members WHERE workspace_id = ? AND role = 'owner'`, ws).Scan(&ownerCount))
	require.Equal(t, 1, ownerCount)
}
