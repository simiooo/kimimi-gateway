package auth

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

type repoFactory func(t *testing.T) Repository

func memRepoFactory(t *testing.T) Repository {
	return NewMemRepository()
}

// runRepoContract runs the identical behavior contract against both the
// in-memory and SQL repositories to guarantee they agree on semantics.
func runRepoContract(t *testing.T, newRepo repoFactory) {
	ctx := context.Background()

	t.Run("Users", func(t *testing.T) {
		repo := newRepo(t)
		n, err := repo.CountUsers(ctx)
		require.NoError(t, err)
		require.Equal(t, 0, n)

		got, err := repo.GetUserByUsername(ctx, "alice")
		require.NoError(t, err)
		require.Nil(t, got)
		got, err = repo.GetUserByID(ctx, "u-alice")
		require.NoError(t, err)
		require.Nil(t, got)

		u := &User{
			UserID: "u-alice", Username: "alice", PasswordHash: "hash-a",
			SystemRole: tenancy.SystemRoleMember, Disabled: false,
			CreatedAtMs: 1000, UpdatedAtMs: 1000,
		}
		require.NoError(t, repo.CreateUser(ctx, u))

		n, err = repo.CountUsers(ctx)
		require.NoError(t, err)
		require.Equal(t, 1, n)

		byName, err := repo.GetUserByUsername(ctx, "alice")
		require.NoError(t, err)
		require.Equal(t, u, byName)

		byID, err := repo.GetUserByID(ctx, "u-alice")
		require.NoError(t, err)
		require.Equal(t, u, byID)

		dup := &User{UserID: "u-alice-2", Username: "alice", PasswordHash: "h",
			SystemRole: tenancy.SystemRoleMember, CreatedAtMs: 1100, UpdatedAtMs: 1100}
		require.ErrorIs(t, repo.CreateUser(ctx, dup), ErrUsernameTaken)
		n, err = repo.CountUsers(ctx)
		require.NoError(t, err)
		require.Equal(t, 1, n)

		disabled := &User{UserID: "u-bob", Username: "bob", PasswordHash: "h2",
			SystemRole: tenancy.SystemRoleAdmin, Disabled: true, CreatedAtMs: 1200, UpdatedAtMs: 1200}
		require.NoError(t, repo.CreateUser(ctx, disabled))
		byID, err = repo.GetUserByID(ctx, "u-bob")
		require.NoError(t, err)
		require.True(t, byID.Disabled)
		require.Equal(t, tenancy.SystemRoleAdmin, byID.SystemRole)

		require.NoError(t, repo.UpdateUserPassword(ctx, "u-alice", "hash-new", 5000))
		byID, err = repo.GetUserByID(ctx, "u-alice")
		require.NoError(t, err)
		require.Equal(t, "hash-new", byID.PasswordHash)
		require.Equal(t, int64(5000), byID.UpdatedAtMs)
		require.Equal(t, int64(1000), byID.CreatedAtMs)
	})

	t.Run("BootstrapCreateAdmin", func(t *testing.T) {
		repo := newRepo(t)
		admin := &User{UserID: "u-admin", Username: "admin", PasswordHash: "h",
			SystemRole: tenancy.SystemRoleAdmin, CreatedAtMs: 1000, UpdatedAtMs: 1000}
		require.NoError(t, repo.BootstrapCreateAdmin(ctx, admin))

		second := &User{UserID: "u-admin-2", Username: "admin2", PasswordHash: "h",
			SystemRole: tenancy.SystemRoleAdmin, CreatedAtMs: 1100, UpdatedAtMs: 1100}
		require.ErrorIs(t, repo.BootstrapCreateAdmin(ctx, second), ErrBootstrapClosed)

		n, err := repo.CountUsers(ctx)
		require.NoError(t, err)
		require.Equal(t, 1, n)
		missing, err := repo.GetUserByID(ctx, "u-admin-2")
		require.NoError(t, err)
		require.Nil(t, missing)

		// Regular CreateUser still works after bootstrap.
		require.NoError(t, repo.CreateUser(ctx, second))
		n, err = repo.CountUsers(ctx)
		require.NoError(t, err)
		require.Equal(t, 2, n)
	})

	t.Run("RefreshTokens", func(t *testing.T) {
		repo := newRepo(t)
		require.NoError(t, repo.CreateRefreshToken(ctx, &RefreshTokenRecord{
			TokenHash: "h1", UserID: "u1", DeviceName: "phone", ExpiresAtMs: 10000, CreatedAtMs: 1000,
		}))
		rec, err := repo.GetRefreshTokenByHash(ctx, "h1")
		require.NoError(t, err)
		require.Equal(t, "h1", rec.TokenHash)
		require.Equal(t, "u1", rec.UserID)
		require.Equal(t, "phone", rec.DeviceName)
		require.Nil(t, rec.RevokedAtMs)
		require.Equal(t, "", rec.ReplacedByHash)

		missing, err := repo.GetRefreshTokenByHash(ctx, "nope")
		require.NoError(t, err)
		require.Nil(t, missing)

		outcome, oldRec, err := repo.RotateRefreshToken(ctx, "nope", &RefreshTokenRecord{
			TokenHash: "new0", UserID: "u1", ExpiresAtMs: 20000, CreatedAtMs: 1500,
		}, 1500)
		require.NoError(t, err)
		require.Equal(t, RotateNotFound, outcome)
		require.Nil(t, oldRec)

		outcome, oldRec, err = repo.RotateRefreshToken(ctx, "h1", &RefreshTokenRecord{
			TokenHash: "h2", UserID: "u1", DeviceName: "phone", ExpiresAtMs: 20000, CreatedAtMs: 1500,
		}, 1500)
		require.NoError(t, err)
		require.Equal(t, RotateOK, outcome)
		require.NotNil(t, oldRec)
		require.Nil(t, oldRec.RevokedAtMs)

		old, err := repo.GetRefreshTokenByHash(ctx, "h1")
		require.NoError(t, err)
		require.NotNil(t, old.RevokedAtMs)
		require.Equal(t, int64(1500), *old.RevokedAtMs)
		require.Equal(t, "h2", old.ReplacedByHash)

		newer, err := repo.GetRefreshTokenByHash(ctx, "h2")
		require.NoError(t, err)
		require.NotNil(t, newer)
		require.Nil(t, newer.RevokedAtMs)
		require.Equal(t, int64(20000), newer.ExpiresAtMs)

		// Replaying the already-rotated old token must be flagged as reuse.
		outcome, oldRec, err = repo.RotateRefreshToken(ctx, "h1", &RefreshTokenRecord{
			TokenHash: "h3", UserID: "u1", ExpiresAtMs: 30000, CreatedAtMs: 1600,
		}, 1600)
		require.NoError(t, err)
		require.Equal(t, RotateReuseDetected, outcome)
		require.NotNil(t, oldRec)
		h3, err := repo.GetRefreshTokenByHash(ctx, "h3")
		require.NoError(t, err)
		require.Nil(t, h3, "reused old token must not mint a new record")

		// Expired token cannot be rotated and stays unrevoked.
		require.NoError(t, repo.CreateRefreshToken(ctx, &RefreshTokenRecord{
			TokenHash: "exp", UserID: "u1", ExpiresAtMs: 3000, CreatedAtMs: 1000,
		}))
		outcome, oldRec, err = repo.RotateRefreshToken(ctx, "exp", &RefreshTokenRecord{
			TokenHash: "exp-new", UserID: "u1", ExpiresAtMs: 40000, CreatedAtMs: 4000,
		}, 4000)
		require.NoError(t, err)
		require.Equal(t, RotateExpired, outcome)
		require.NotNil(t, oldRec)
		expRow, err := repo.GetRefreshTokenByHash(ctx, "exp")
		require.NoError(t, err)
		require.Nil(t, expRow.RevokedAtMs)
		expNew, err := repo.GetRefreshTokenByHash(ctx, "exp-new")
		require.NoError(t, err)
		require.Nil(t, expNew)

		// Logout revokes without replacement; rotating it reports RotateRevoked.
		require.NoError(t, repo.RevokeRefreshToken(ctx, "h2", 5000))
		h2, err := repo.GetRefreshTokenByHash(ctx, "h2")
		require.NoError(t, err)
		require.Equal(t, int64(5000), *h2.RevokedAtMs)
		require.Equal(t, "", h2.ReplacedByHash)
		outcome, _, err = repo.RotateRefreshToken(ctx, "h2", &RefreshTokenRecord{
			TokenHash: "h4", UserID: "u1", ExpiresAtMs: 50000, CreatedAtMs: 5100,
		}, 5100)
		require.NoError(t, err)
		require.Equal(t, RotateRevoked, outcome)

		// Revocation is idempotent (timestamp not overwritten) and tolerant of unknown hashes.
		require.NoError(t, repo.RevokeRefreshToken(ctx, "h2", 9000))
		h2, err = repo.GetRefreshTokenByHash(ctx, "h2")
		require.NoError(t, err)
		require.Equal(t, int64(5000), *h2.RevokedAtMs)
		require.NoError(t, repo.RevokeRefreshToken(ctx, "unknown", 9000))

		// RevokeAllUserRefreshTokens affects only the target user's active tokens.
		require.NoError(t, repo.CreateRefreshToken(ctx, &RefreshTokenRecord{
			TokenHash: "u1-a", UserID: "u1", ExpiresAtMs: 90000, CreatedAtMs: 6000,
		}))
		require.NoError(t, repo.CreateRefreshToken(ctx, &RefreshTokenRecord{
			TokenHash: "u1-b", UserID: "u1", ExpiresAtMs: 90000, CreatedAtMs: 6000,
		}))
		require.NoError(t, repo.CreateRefreshToken(ctx, &RefreshTokenRecord{
			TokenHash: "u2-a", UserID: "u2", ExpiresAtMs: 90000, CreatedAtMs: 6000,
		}))
		require.NoError(t, repo.RevokeAllUserRefreshTokens(ctx, "u1", 7000))
		for _, h := range []string{"u1-a", "u1-b"} {
			r, err := repo.GetRefreshTokenByHash(ctx, h)
			require.NoError(t, err)
			require.NotNil(t, r.RevokedAtMs)
			require.Equal(t, int64(7000), *r.RevokedAtMs)
		}
		u2, err := repo.GetRefreshTokenByHash(ctx, "u2-a")
		require.NoError(t, err)
		require.Nil(t, u2.RevokedAtMs)
		h2, err = repo.GetRefreshTokenByHash(ctx, "h2")
		require.NoError(t, err)
		require.Equal(t, int64(5000), *h2.RevokedAtMs)
	})

	t.Run("Invites", func(t *testing.T) {
		repo := newRepo(t)
		inv := &InviteRecord{
			ID: "inv-1", CodeHash: "ch-1", SystemRole: "member",
			ProjectGrantsJSON: `[{"workspace_id":"w1","role":"editor"}]`,
			MaxUses:           2, UsedCount: 0, ExpiresAtMs: 99999,
			CreatedBy: "admin-1", CreatedAtMs: 1000,
		}
		require.NoError(t, repo.CreateInvite(ctx, inv))

		inv2 := &InviteRecord{
			ID: "inv-2", CodeHash: "ch-2", SystemRole: "admin",
			ProjectGrantsJSON: `[]`, MaxUses: 1, UsedCount: 0,
			ExpiresAtMs: 88888, CreatedBy: "admin-1", CreatedAtMs: 2000,
		}
		require.NoError(t, repo.CreateInvite(ctx, inv2))

		list, err := repo.ListInvites(ctx, 10, 0)
		require.NoError(t, err)
		require.Len(t, list, 2)
		require.Equal(t, "inv-2", list[0].ID, "newest invite first")
		require.Equal(t, "inv-1", list[1].ID)
		require.Len(t, list, 2)

		page, err := repo.ListInvites(ctx, 1, 1)
		require.NoError(t, err)
		require.Len(t, page, 1)
		require.Equal(t, "inv-1", page[0].ID)

		empty, err := repo.ListInvites(ctx, 10, 5)
		require.NoError(t, err)
		require.Empty(t, empty)

		// Consume once: user created, role from invite, grants applied.
		u1 := &User{UserID: "u-1", Username: "bob", PasswordHash: "h",
			SystemRole: tenancy.SystemRoleAdmin, CreatedAtMs: 3000, UpdatedAtMs: 3000}
		require.NoError(t, repo.ConsumeInviteAndCreateUser(ctx, "ch-1", u1, 3000))
		require.Equal(t, tenancy.SystemRoleMember, u1.SystemRole, "invite role overrides")
		stored, err := repo.GetUserByID(ctx, "u-1")
		require.NoError(t, err)
		require.NotNil(t, stored)
		require.Equal(t, tenancy.SystemRoleMember, stored.SystemRole)
		pm, err := repo.GetProjectMember(ctx, "w1", "u-1")
		require.NoError(t, err)
		require.NotNil(t, pm)
		require.Equal(t, "editor", pm.Role)
		require.Equal(t, int64(3000), pm.CreatedAtMs)
		require.Equal(t, int64(3000), pm.UpdatedAtMs)
		require.NoError(t, repo.CreateUser(ctx, &User{UserID: "u-existing", Username: "existing",
			PasswordHash: "h", SystemRole: tenancy.SystemRoleMember, CreatedAtMs: 1, UpdatedAtMs: 1}))

		// Username conflict: fails without consuming a use.
		uDup := &User{UserID: "u-dup", Username: "existing", PasswordHash: "h", CreatedAtMs: 3500, UpdatedAtMs: 3500}
		require.ErrorIs(t, repo.ConsumeInviteAndCreateUser(ctx, "ch-1", uDup, 3500), ErrUsernameTaken)
		afterDup, err := repo.ListInvites(ctx, 10, 0)
		require.NoError(t, err)
		for _, it := range afterDup {
			if it.ID == "inv-1" {
				require.Equal(t, 1, it.UsedCount)
			}
		}

		// Second use succeeds, third is exhausted.
		u2 := &User{UserID: "u-2", Username: "carol", PasswordHash: "h", CreatedAtMs: 4000, UpdatedAtMs: 4000}
		require.NoError(t, repo.ConsumeInviteAndCreateUser(ctx, "ch-1", u2, 4000))
		u3 := &User{UserID: "u-3", Username: "dave", PasswordHash: "h", CreatedAtMs: 4100, UpdatedAtMs: 4100}
		require.ErrorIs(t, repo.ConsumeInviteAndCreateUser(ctx, "ch-1", u3, 4100), ErrInviteExhausted)
		notCreated, err := repo.GetUserByID(ctx, "u-3")
		require.NoError(t, err)
		require.Nil(t, notCreated)

		// Admin invite grants admin role and no project membership.
		u4 := &User{UserID: "u-4", Username: "erin", PasswordHash: "h",
			SystemRole: tenancy.SystemRoleMember, CreatedAtMs: 5000, UpdatedAtMs: 5000}
		require.NoError(t, repo.ConsumeInviteAndCreateUser(ctx, "ch-2", u4, 5000))
		require.Equal(t, tenancy.SystemRoleAdmin, u4.SystemRole)
		noPM, err := repo.GetProjectMember(ctx, "w1", "u-4")
		require.NoError(t, err)
		require.Nil(t, noPM)

		// Unknown, expired and revoked invites.
		require.ErrorIs(t, repo.ConsumeInviteAndCreateUser(ctx, "missing-hash", &User{
			UserID: "u-x", Username: "x", PasswordHash: "h", CreatedAtMs: 1, UpdatedAtMs: 1,
		}, 6000), ErrInviteInvalid)

		expired := &InviteRecord{ID: "inv-exp", CodeHash: "ch-exp", SystemRole: "member",
			ProjectGrantsJSON: "[]", MaxUses: 1, ExpiresAtMs: 7000, CreatedBy: "a", CreatedAtMs: 100}
		require.NoError(t, repo.CreateInvite(ctx, expired))
		require.ErrorIs(t, repo.ConsumeInviteAndCreateUser(ctx, "ch-exp", &User{
			UserID: "u-exp", Username: "expired-user", PasswordHash: "h", CreatedAtMs: 1, UpdatedAtMs: 1,
		}, 7000), ErrInviteExpired)
		require.ErrorIs(t, repo.ConsumeInviteAndCreateUser(ctx, "ch-exp", &User{
			UserID: "u-exp", Username: "expired-user", PasswordHash: "h", CreatedAtMs: 1, UpdatedAtMs: 1,
		}, 7001), ErrInviteExpired)

		revoked := &InviteRecord{ID: "inv-rev", CodeHash: "ch-rev", SystemRole: "member",
			ProjectGrantsJSON: "[]", MaxUses: 1, ExpiresAtMs: 999999, CreatedBy: "a", CreatedAtMs: 100}
		require.NoError(t, repo.CreateInvite(ctx, revoked))
		require.NoError(t, repo.RevokeInvite(ctx, "inv-rev", 8000))
		require.NoError(t, repo.RevokeInvite(ctx, "inv-rev", 9000))     // idempotent
		require.NoError(t, repo.RevokeInvite(ctx, "inv-missing", 9000)) // unknown tolerated
		require.ErrorIs(t, repo.ConsumeInviteAndCreateUser(ctx, "ch-rev", &User{
			UserID: "u-rev", Username: "revoked-user", PasswordHash: "h", CreatedAtMs: 1, UpdatedAtMs: 1,
		}, 8001), ErrInviteInvalid)

		finalList, err := repo.ListInvites(ctx, 50, 0)
		require.NoError(t, err)
		var sawRevoked bool
		for _, it := range finalList {
			if it.ID == "inv-rev" {
				sawRevoked = true
				require.NotNil(t, it.RevokedAtMs)
				require.Equal(t, int64(8000), *it.RevokedAtMs)
			}
		}
		require.True(t, sawRevoked)
	})

	t.Run("AdminUsers", func(t *testing.T) {
		repo := newRepo(t)
		empty, err := repo.ListUsers(ctx, 10, 0)
		require.NoError(t, err)
		require.NotNil(t, empty)
		require.Empty(t, empty)
		n, err := repo.CountActiveAdmins(ctx)
		require.NoError(t, err)
		require.Equal(t, 0, n)

		for _, u := range []*User{
			{UserID: "u-b", Username: "b", PasswordHash: "h", SystemRole: tenancy.SystemRoleMember, CreatedAtMs: 1000, UpdatedAtMs: 1000},
			{UserID: "u-a", Username: "a", PasswordHash: "h", SystemRole: tenancy.SystemRoleAdmin, CreatedAtMs: 1000, UpdatedAtMs: 1000},
			{UserID: "u-c", Username: "c", PasswordHash: "h", SystemRole: tenancy.SystemRoleAdmin, Disabled: true, CreatedAtMs: 2000, UpdatedAtMs: 2000},
			{UserID: "u-d", Username: "d", PasswordHash: "h", SystemRole: tenancy.SystemRoleAdmin, CreatedAtMs: 3000, UpdatedAtMs: 3000},
		} {
			require.NoError(t, repo.CreateUser(ctx, u))
		}

		n, err = repo.CountActiveAdmins(ctx)
		require.NoError(t, err)
		require.Equal(t, 2, n, "disabled admin and member must not count as active admins")

		all, err := repo.ListUsers(ctx, 10, 0)
		require.NoError(t, err)
		require.Len(t, all, 4)
		require.Equal(t, []string{"u-a", "u-b", "u-c", "u-d"}, userIDs(all),
			"created_at_ms asc then user_id asc")

		page, err := repo.ListUsers(ctx, 2, 1)
		require.NoError(t, err)
		require.Equal(t, []string{"u-b", "u-c"}, userIDs(page))

		none, err := repo.ListUsers(ctx, 10, 99)
		require.NoError(t, err)
		require.NotNil(t, none)
		require.Empty(t, none)

		role := tenancy.SystemRoleAdmin
		updated, err := repo.UpdateUserAccount(ctx, "u-b", &role, nil, 4000)
		require.NoError(t, err)
		require.NotNil(t, updated)
		require.Equal(t, tenancy.SystemRoleAdmin, updated.SystemRole)
		require.False(t, updated.Disabled)
		require.Equal(t, int64(4000), updated.UpdatedAtMs)
		require.Equal(t, int64(1000), updated.CreatedAtMs)
		stored, err := repo.GetUserByID(ctx, "u-b")
		require.NoError(t, err)
		require.Equal(t, updated, stored)

		disabled := true
		updated, err = repo.UpdateUserAccount(ctx, "u-b", nil, &disabled, 5000)
		require.NoError(t, err)
		require.Equal(t, tenancy.SystemRoleAdmin, updated.SystemRole)
		require.True(t, updated.Disabled)
		require.Equal(t, int64(5000), updated.UpdatedAtMs)
		stored, err = repo.GetUserByID(ctx, "u-b")
		require.NoError(t, err)
		require.Equal(t, updated, stored)

		missing, err := repo.UpdateUserAccount(ctx, "u-missing", &role, nil, 6000)
		require.ErrorIs(t, err, ErrUserNotFound)
		require.Nil(t, missing)
	})

	t.Run("BootstrapConcurrency", func(t *testing.T) {
		repo := newRepo(t)
		const workers = 20
		start := make(chan struct{})
		var successes atomic.Int32
		var wg sync.WaitGroup
		wg.Add(workers)
		for i := 0; i < workers; i++ {
			i := i
			go func() {
				defer wg.Done()
				<-start
				u := &User{
					UserID:       "admin-" + string(rune('a'+i)),
					Username:     "admin-" + string(rune('a'+i)),
					PasswordHash: "h", SystemRole: tenancy.SystemRoleAdmin,
					CreatedAtMs: 1000, UpdatedAtMs: 1000,
				}
				err := repo.BootstrapCreateAdmin(ctx, u)
				if err == nil {
					successes.Add(1)
				} else {
					require.ErrorIs(t, err, ErrBootstrapClosed)
				}
			}()
		}
		close(start)
		wg.Wait()
		require.Equal(t, int32(1), successes.Load())
		n, err := repo.CountUsers(ctx)
		require.NoError(t, err)
		require.Equal(t, 1, n)
	})

	t.Run("InviteConsumeConcurrency", func(t *testing.T) {
		repo := newRepo(t)
		inv := &InviteRecord{
			ID: "inv-race", CodeHash: "ch-race", SystemRole: "member",
			ProjectGrantsJSON: `[{"workspace_id":"w-race","role":"viewer"}]`,
			MaxUses:           3, UsedCount: 0, ExpiresAtMs: 999999,
			CreatedBy: "admin", CreatedAtMs: 1000,
		}
		require.NoError(t, repo.CreateInvite(ctx, inv))

		const workers = 10
		start := make(chan struct{})
		var successes atomic.Int32
		var exhausted atomic.Int32
		var wg sync.WaitGroup
		wg.Add(workers)
		for i := 0; i < workers; i++ {
			i := i
			go func() {
				defer wg.Done()
				<-start
				name := "race-user-" + string(rune('a'+i))
				u := &User{UserID: "id-" + name, Username: name, PasswordHash: "h",
					CreatedAtMs: 2000, UpdatedAtMs: 2000}
				err := repo.ConsumeInviteAndCreateUser(ctx, "ch-race", u, 2000)
				switch {
				case err == nil:
					successes.Add(1)
				case err == ErrInviteExhausted:
					exhausted.Add(1)
				default:
					t.Errorf("unexpected error: %v", err)
				}
			}()
		}
		close(start)
		wg.Wait()
		require.Equal(t, int32(3), successes.Load())
		require.Equal(t, int32(workers-3), exhausted.Load())
		n, err := repo.CountUsers(ctx)
		require.NoError(t, err)
		require.Equal(t, 3, n)
		list, err := repo.ListInvites(ctx, 5, 0)
		require.NoError(t, err)
		require.Len(t, list, 1)
		require.Equal(t, 3, list[0].UsedCount)
	})
}

func TestMemRepositoryContract(t *testing.T) {
	runRepoContract(t, memRepoFactory)
}

// TestMemProjectGrantRoleUpgrade verifies the grant rule on an existing row:
// a higher granted role upgrades the membership; a lower role never downgrades.
func TestMemProjectGrantRoleUpgrade(t *testing.T) {
	repo := NewMemRepository()
	ctx := context.Background()
	invHigh := &InviteRecord{ID: "i-high", CodeHash: "h-high", SystemRole: "member",
		ProjectGrantsJSON: `[{"workspace_id":"w1","role":"owner"}]`, MaxUses: 1, ExpiresAtMs: 999999, CreatedBy: "a", CreatedAtMs: 1}
	require.NoError(t, repo.CreateInvite(ctx, invHigh))
	u := &User{UserID: "u1", Username: "alice", PasswordHash: "h", CreatedAtMs: 1, UpdatedAtMs: 1}
	require.NoError(t, repo.ConsumeInviteAndCreateUser(ctx, "h-high", u, 1000))

	// Simulate a pre-existing lower role being upgraded.
	repo.mu.Lock()
	repo.projectMembers["w1"]["u1"] = &ProjectMember{WorkspaceID: "w1", UserID: "u1", Role: "viewer", CreatedAtMs: 500, UpdatedAtMs: 500}
	repo.mu.Unlock()
	repo.upsertProjectMemberLocked("w1", "u1", "editor", 2000)
	pm, _ := repo.GetProjectMember(ctx, "w1", "u1")
	require.Equal(t, "editor", pm.Role)
	require.Equal(t, int64(2000), pm.UpdatedAtMs)

	// Lower role must not downgrade.
	repo.upsertProjectMemberLocked("w1", "u1", "viewer", 3000)
	pm, _ = repo.GetProjectMember(ctx, "w1", "u1")
	require.Equal(t, "editor", pm.Role)
	require.Equal(t, int64(2000), pm.UpdatedAtMs)
}

func userIDs(users []*User) []string {
	out := make([]string, 0, len(users))
	for _, u := range users {
		out = append(out, u.UserID)
	}
	return out
}
