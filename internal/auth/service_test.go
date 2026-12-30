package auth

import (
	"context"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

func newTestService(t *testing.T, opts ...ServiceOption) (*Service, *fakeClock, *MemRepository) {
	t.Helper()
	clock := newFakeClock(time.UnixMilli(1_700_000_000_000))
	tokens, err := NewTokenService(testSecret)
	require.NoError(t, err)
	repo := NewMemRepository()
	allOpts := []ServiceOption{WithClock(clock.Now), WithPasswordParams(TestParams)}
	allOpts = append(allOpts, opts...)
	return NewService(repo, tokens, allOpts...), clock, repo
}

func bootstrapTestAdmin(t *testing.T, svc *Service, dataDir string) AuthSession {
	t.Helper()
	ctx := context.Background()
	created, err := svc.EnsureBootstrap(ctx, dataDir)
	require.NoError(t, err)
	require.True(t, created)
	raw, err := os.ReadFile(filepath.Join(dataDir, BootstrapTokenFilename))
	require.NoError(t, err)
	sess, err := svc.Bootstrap(ctx, strings.TrimSpace(string(raw)), "admin", "admin-password", "test-device")
	require.NoError(t, err)
	return sess
}

func TestEnsureBootstrapTokenFile(t *testing.T) {
	ctx := context.Background()
	svc, _, repo := newTestService(t)
	dir := t.TempDir()

	created, err := svc.EnsureBootstrap(ctx, dir)
	require.NoError(t, err)
	require.True(t, created)

	path := filepath.Join(dir, BootstrapTokenFilename)
	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())

	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	first := strings.TrimSpace(string(raw))
	require.Len(t, first, 9) // XXXX-XXXX short code
	require.Equal(t, byte('-'), first[4])
	for i, r := range first {
		if i == 4 {
			continue
		}
		require.True(t, strings.ContainsRune(bootstrapAlphabet, r), "unexpected bootstrap code char %q", r)
	}

	// Second call must not overwrite the existing token.
	created, err = svc.EnsureBootstrap(ctx, dir)
	require.NoError(t, err)
	require.False(t, created)
	raw2, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, first, strings.TrimSpace(string(raw2)))

	// With any user present no token file is generated.
	dir2 := t.TempDir()
	require.NoError(t, repo.CreateUser(ctx, &User{
		UserID: "u1", Username: "existing", PasswordHash: "h",
		SystemRole: tenancy.SystemRoleAdmin, CreatedAtMs: 1, UpdatedAtMs: 1,
	}))
	created, err = svc.EnsureBootstrap(ctx, dir2)
	require.NoError(t, err)
	require.False(t, created)
	_, err = os.Stat(filepath.Join(dir2, BootstrapTokenFilename))
	require.True(t, os.IsNotExist(err))

	// Existing file is preserved even when users table is empty.
	dir3 := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir3, BootstrapTokenFilename), []byte("preset-token"), 0o600))
	svc2, _, _ := newTestService(t)
	created, err = svc2.EnsureBootstrap(ctx, dir3)
	require.NoError(t, err)
	require.False(t, created)
	raw3, err := os.ReadFile(filepath.Join(dir3, BootstrapTokenFilename))
	require.NoError(t, err)
	require.Equal(t, "preset-token", string(raw3))

	_, err = svc.EnsureBootstrap(ctx, "")
	require.ErrorIs(t, err, ErrInvalidInput)
}

func TestBootstrapFlow(t *testing.T) {
	ctx := context.Background()
	svc, _, repo := newTestService(t)
	dir := t.TempDir()
	created, err := svc.EnsureBootstrap(ctx, dir)
	require.NoError(t, err)
	require.True(t, created)
	tokenPath := filepath.Join(dir, BootstrapTokenFilename)
	raw, err := os.ReadFile(tokenPath)
	require.NoError(t, err)
	token := strings.TrimSpace(string(raw))

	// Wrong token rejected, token file kept.
	_, err = svc.Bootstrap(ctx, "wrong-token", "admin", "admin-password", "dev")
	require.ErrorIs(t, err, ErrBootstrapTokenInvalid)
	_, statErr := os.Stat(tokenPath)
	require.NoError(t, statErr)
	n, err := repo.CountUsers(ctx)
	require.NoError(t, err)
	require.Equal(t, 0, n)

	// Weak password / invalid username rejected before consuming token.
	_, err = svc.Bootstrap(ctx, token, "admin", "short", "dev")
	require.ErrorIs(t, err, ErrWeakPassword)
	_, err = svc.Bootstrap(ctx, token, "bad name", "admin-password", "dev")
	require.ErrorIs(t, err, ErrInvalidInput)
	_, err = svc.Bootstrap(ctx, token, "", "admin-password", "dev")
	require.ErrorIs(t, err, ErrInvalidInput)
	_, statErr = os.Stat(tokenPath)
	require.NoError(t, statErr)

	// Correct token creates admin, returns session, deletes token file.
	sess, err := svc.Bootstrap(ctx, token, "admin", "admin-password", "dev")
	require.NoError(t, err)
	require.Equal(t, "Bearer", sess.TokenType)
	require.NotEmpty(t, sess.AccessToken)
	require.NotEmpty(t, sess.RefreshToken)
	require.Equal(t, "admin", sess.User.Username)
	require.Equal(t, "admin", sess.User.SystemRole)
	require.Equal(t, int64(15*60), sess.ExpiresIn)
	_, statErr = os.Stat(tokenPath)
	require.True(t, os.IsNotExist(statErr), "bootstrap token must be removed after success")

	claims, err := svc.TokenService().ParseAccessToken(sess.AccessToken)
	require.NoError(t, err)
	require.Equal(t, sess.User.UserID, claims.UserID)
	require.Equal(t, tenancy.SystemRoleAdmin, claims.SystemRole)

	// Subsequent bootstrap is permanently closed.
	_, err = svc.Bootstrap(ctx, token, "admin2", "admin-password", "dev")
	require.ErrorIs(t, err, ErrBootstrapClosed)

	// The created admin can log in.
	loginSess, err := svc.Login(ctx, "admin", "admin-password", "dev", "127.0.0.1")
	require.NoError(t, err)
	require.Equal(t, sess.User.UserID, loginSess.User.UserID)
}

func TestBootstrapClosedWhenUserExists(t *testing.T) {
	ctx := context.Background()
	svc, _, repo := newTestService(t)
	require.NoError(t, repo.CreateUser(ctx, &User{
		UserID: "u1", Username: "cliadmin", PasswordHash: "h",
		SystemRole: tenancy.SystemRoleAdmin, CreatedAtMs: 1, UpdatedAtMs: 1,
	}))
	_, err := svc.Bootstrap(ctx, "anything", "admin", "admin-password", "dev")
	require.ErrorIs(t, err, ErrBootstrapClosed)
	// Even a malformed payload gets 404 once users exist.
	_, err = svc.Bootstrap(ctx, "", "", "x", "dev")
	require.ErrorIs(t, err, ErrBootstrapClosed)
}

func TestBootstrapConcurrentExactlyOne(t *testing.T) {
	ctx := context.Background()
	svc, _, repo := newTestService(t)
	dir := t.TempDir()
	_, err := svc.EnsureBootstrap(ctx, dir)
	require.NoError(t, err)
	raw, err := os.ReadFile(filepath.Join(dir, BootstrapTokenFilename))
	require.NoError(t, err)
	token := strings.TrimSpace(string(raw))

	const workers = 20
	start := make(chan struct{})
	var successes atomic.Int32
	var closed atomic.Int32
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		i := i
		go func() {
			defer wg.Done()
			<-start
			username := "admin-" + string(rune('a'+i))
			_, err := svc.Bootstrap(ctx, token, username, "admin-password", "dev")
			switch {
			case err == nil:
				successes.Add(1)
			case errors.Is(err, ErrBootstrapClosed):
				closed.Add(1)
			default:
				t.Errorf("unexpected error: %v", err)
			}
		}()
	}
	close(start)
	wg.Wait()
	require.Equal(t, int32(1), successes.Load())
	require.Equal(t, int32(workers-1), closed.Load())
	n, err := repo.CountUsers(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	_, statErr := os.Stat(filepath.Join(dir, BootstrapTokenFilename))
	require.True(t, os.IsNotExist(statErr))
}

func TestLoginSuccessAndFailureParity(t *testing.T) {
	ctx := context.Background()
	svc, _, repo := newTestService(t)
	dir := t.TempDir()
	admin := bootstrapTestAdmin(t, svc, dir)

	sess, err := svc.Login(ctx, "admin", "admin-password", "laptop", "10.0.0.1")
	require.NoError(t, err)
	require.Equal(t, admin.User.UserID, sess.User.UserID)
	require.Equal(t, "admin", sess.User.SystemRole)
	require.Equal(t, "Bearer", sess.TokenType)
	require.Equal(t, int64(15*60), sess.ExpiresIn)

	// Wrong password and unknown user produce the same error.
	_, errWrong := svc.Login(ctx, "admin", "not-the-password", "laptop", "10.0.0.1")
	require.ErrorIs(t, errWrong, ErrInvalidCredentials)
	_, errMissing := svc.Login(ctx, "nobody", "not-the-password", "laptop", "10.0.0.1")
	require.ErrorIs(t, errMissing, ErrInvalidCredentials)
	require.Equal(t, errWrong.Error(), errMissing.Error())

	// Disabled accounts cannot log in even with the right password.
	hash, err := HashPassword("disabled-password", TestParams)
	require.NoError(t, err)
	require.NoError(t, repo.CreateUser(ctx, &User{
		UserID: "u-disabled", Username: "disabled", PasswordHash: hash,
		SystemRole: tenancy.SystemRoleMember, Disabled: true, CreatedAtMs: 1, UpdatedAtMs: 1,
	}))
	_, err = svc.Login(ctx, "disabled", "disabled-password", "laptop", "10.0.0.1")
	require.ErrorIs(t, err, ErrInvalidCredentials)

	// Username is trimmed.
	_, err = svc.Login(ctx, "  admin  ", "admin-password", "laptop", "10.0.0.1")
	require.NoError(t, err)
}

func TestLoginTimingParityForUnknownUser(t *testing.T) {
	ctx := context.Background()
	svc, _, _ := newTestService(t)
	_ = bootstrapTestAdmin(t, svc, t.TempDir())

	measure := func(username string) time.Duration {
		start := time.Now()
		_, err := svc.Login(ctx, username, "definitely-wrong-password", "dev", "127.0.0.1")
		require.ErrorIs(t, err, ErrInvalidCredentials)
		return time.Since(start)
	}
	// Warm up both paths (also resets rate limiter per distinct username).
	_ = measure("warmup-existing") // unknown
	_ = measure("admin")           // existing, wrong password
	svc.limiter.reset(limiterKey("admin"))
	svc.limiter.reset(limiterKey("warmup-existing"))

	existing := make([]time.Duration, 3)
	unknown := make([]time.Duration, 3)
	for i := range 3 {
		existing[i] = measure("admin")
		svc.limiter.reset(limiterKey("admin"))
		unknown[i] = measure("unknown-user-" + string(rune('a'+i)))
	}
	median := func(ds []time.Duration) time.Duration {
		cp := append([]time.Duration(nil), ds...)
		for i := 1; i < len(cp); i++ {
			for j := i; j > 0 && cp[j] < cp[j-1]; j-- {
				cp[j], cp[j-1] = cp[j-1], cp[j]
			}
		}
		return cp[len(cp)/2]
	}
	medExisting := median(existing)
	medUnknown := median(unknown)
	require.Greater(t, medUnknown, time.Duration(0))
	// Both paths perform one Argon2id derivation, so their times are within the
	// same order of magnitude (generous 4x threshold for noisy CI machines).
	require.Less(t, float64(medUnknown), float64(medExisting)*4.0,
		"unknown-user login must not be dramatically faster (existing=%v unknown=%v)", medExisting, medUnknown)
	require.Greater(t, float64(medUnknown), float64(medExisting)*0.25,
		"unknown-user login must not be dramatically slower (existing=%v unknown=%v)", medExisting, medUnknown)
}

func TestLoginRateLimitPerUsernameNotIP(t *testing.T) {
	ctx := context.Background()
	svc, clock, _ := newTestService(t)
	_ = bootstrapTestAdmin(t, svc, t.TempDir())

	for i := 0; i < 5; i++ {
		_, err := svc.Login(ctx, "admin", "wrong-password", "dev", "10.0.0.1")
		require.ErrorIs(t, err, ErrInvalidCredentials)
	}
	// 6th attempt is blocked even with the correct password.
	_, err := svc.Login(ctx, "admin", "admin-password", "dev", "10.0.0.1")
	var tae *TooManyAttemptsError
	require.True(t, errors.As(err, &tae), "expected TooManyAttemptsError, got %v", err)
	require.ErrorIs(t, err, ErrTooManyAttempts)
	require.Greater(t, tae.RetryAfter, time.Duration(0))
	require.LessOrEqual(t, tae.RetryAfter, 6*time.Second)

	// Different username from the same IP is NOT blocked.
	_, err = svc.Login(ctx, "someone-else", "whatever-password", "dev", "10.0.0.1")
	require.ErrorIs(t, err, ErrInvalidCredentials)
	require.False(t, errors.As(err, &tae))

	// Same username from a different IP is still blocked (keyed by username).
	_, err = svc.Login(ctx, "admin", "admin-password", "dev", "203.0.113.9")
	require.True(t, errors.As(err, &tae))

	// After the cooldown elapses the account can log in again and resets.
	clock.Advance(7 * time.Second)
	sess, err := svc.Login(ctx, "admin", "admin-password", "dev", "10.0.0.1")
	require.NoError(t, err)
	require.NotEmpty(t, sess.AccessToken)

	// Reset cleared failures: 4 mistakes do not block the 5th attempt.
	for i := 0; i < 4; i++ {
		_, err := svc.Login(ctx, "admin", "wrong-password", "dev", "10.0.0.1")
		require.ErrorIs(t, err, ErrInvalidCredentials)
	}
	_, err = svc.Login(ctx, "admin", "admin-password", "dev", "10.0.0.1")
	require.NoError(t, err)
}

func TestLoginProgressiveCooldowns(t *testing.T) {
	ctx := context.Background()
	svc, clock, _ := newTestService(t, WithLoginCooldowns([]time.Duration{
		time.Second, 5 * time.Second, 10 * time.Second,
	}))
	_ = bootstrapTestAdmin(t, svc, t.TempDir())

	fail := func() {
		_, err := svc.Login(ctx, "admin", "wrong-password", "dev", "1.1.1.1")
		require.ErrorIs(t, err, ErrInvalidCredentials)
	}
	blockedRetryAfter := func() time.Duration {
		_, err := svc.Login(ctx, "admin", "admin-password", "dev", "1.1.1.1")
		var tae *TooManyAttemptsError
		require.True(t, errors.As(err, &tae), "expected rate limit, got %v", err)
		return tae.RetryAfter
	}

	for i := 0; i < 5; i++ {
		fail()
	}
	// First cooldown ~1s (+ up to 20% jitter).
	require.LessOrEqual(t, blockedRetryAfter(), 1200*time.Millisecond)
	clock.Advance(2 * time.Second)

	// 6th failure escalates to ~5s.
	fail()
	require.Greater(t, blockedRetryAfter(), 3*time.Second)
	clock.Advance(7 * time.Second)

	// 7th failure escalates to ~10s (capped schedule entry).
	fail()
	require.Greater(t, blockedRetryAfter(), 8*time.Second)
	clock.Advance(13 * time.Second)

	// 8th failure stays capped at 10s.
	fail()
	retry := blockedRetryAfter()
	require.Greater(t, retry, 8*time.Second)
	require.LessOrEqual(t, retry, 12*time.Second)
}

func TestLimiterLazySweepBoundsMap(t *testing.T) {
	clock := newFakeClock(time.UnixMilli(1_700_000_000_000))
	l := newLoginLimiter(clock.Now, 5, defaultLoginCooldowns)
	for i := 0; i < limiterMaxEntries+500; i++ {
		l.recordFailure("user-" + string(rune('a'+i%26)) + string(rune('a'+(i/26)%26)) + string(rune('a'+(i/676)%26)) + string(rune('a'+(i/17576)%26)))
	}
	clock.Advance(limiterIdleTTL + time.Hour)
	l.recordFailure("fresh")
	l.mu.Lock()
	count := len(l.entries)
	l.mu.Unlock()
	require.Less(t, count, 10)
}

func TestRefreshRotationAndReuseDetection(t *testing.T) {
	ctx := context.Background()
	svc, clock, _ := newTestService(t)
	admin := bootstrapTestAdmin(t, svc, t.TempDir())

	sess1, err := svc.Login(ctx, "admin", "admin-password", "dev", "1.2.3.4")
	require.NoError(t, err)

	sess2, err := svc.Refresh(ctx, sess1.RefreshToken)
	require.NoError(t, err)
	require.NotEqual(t, sess1.RefreshToken, sess2.RefreshToken)
	require.NotEqual(t, sess1.AccessToken, sess2.AccessToken)
	require.Equal(t, admin.User.UserID, sess2.User.UserID)
	require.Equal(t, admin.User.UserID, sess2.User.UserID)
	require.Equal(t, sess1.RefreshTokenExpiresAtMs, sess2.RefreshTokenExpiresAtMs)

	claims, err := svc.TokenService().ParseAccessToken(sess2.AccessToken)
	require.NoError(t, err)
	require.Equal(t, admin.User.UserID, claims.UserID)

	// Rotating again with the new token works.
	sess3, err := svc.Refresh(ctx, sess2.RefreshToken)
	require.NoError(t, err)

	// Past the refresh grace window, replaying the superseded sess1 token
	// triggers reuse detection and revokes every token of the user, including
	// the fresh sess3 token.
	clock.Advance(DefaultRefreshGraceWindow + time.Second)
	_, err = svc.Refresh(ctx, sess1.RefreshToken)
	require.ErrorIs(t, err, ErrRefreshReuse)

	_, err = svc.Refresh(ctx, sess3.RefreshToken)
	require.ErrorIs(t, err, ErrRefreshRevoked)

	// Unknown / empty refresh tokens are invalid.
	_, err = svc.Refresh(ctx, "")
	require.ErrorIs(t, err, ErrRefreshInvalid)
	_, err = svc.Refresh(ctx, "not-a-token")
	require.ErrorIs(t, err, ErrRefreshInvalid)

	// A fresh login creates a working refresh token again.
	sess4, err := svc.Login(ctx, "admin", "admin-password", "dev", "1.2.3.4")
	require.NoError(t, err)
	_, err = svc.Refresh(ctx, sess4.RefreshToken)
	require.NoError(t, err)
}

func TestRefreshExpiredAndDisabledUser(t *testing.T) {
	ctx := context.Background()
	svc, clock, repo := newTestService(t)
	_ = bootstrapTestAdmin(t, svc, t.TempDir())
	sess, err := svc.Login(ctx, "admin", "admin-password", "dev", "1.2.3.4")
	require.NoError(t, err)

	clock.Advance(DefaultRefreshTTL + time.Minute)
	_, err = svc.Refresh(ctx, sess.RefreshToken)
	require.ErrorIs(t, err, ErrRefreshExpired)

	// Disabled user cannot refresh.
	svc2, _, repo2 := newTestService(t)
	_ = bootstrapTestAdmin(t, svc2, t.TempDir())
	sess2, err := svc2.Login(ctx, "admin", "admin-password", "dev", "1.2.3.4")
	require.NoError(t, err)
	repo2.mu.Lock()
	repo2.usersByID[sess2.User.UserID].Disabled = true
	repo2.mu.Unlock()
	_, err = svc2.Refresh(ctx, sess2.RefreshToken)
	require.ErrorIs(t, err, ErrRefreshInvalid)
	_ = repo
}

func TestLogoutIdempotent(t *testing.T) {
	ctx := context.Background()
	svc, _, _ := newTestService(t)
	_ = bootstrapTestAdmin(t, svc, t.TempDir())
	sess, err := svc.Login(ctx, "admin", "admin-password", "dev", "1.2.3.4")
	require.NoError(t, err)

	require.NoError(t, svc.Logout(ctx, sess.RefreshToken))
	_, err = svc.Refresh(ctx, sess.RefreshToken)
	require.ErrorIs(t, err, ErrRefreshRevoked)

	// Idempotent: repeating logout, unknown token and empty token all succeed.
	require.NoError(t, svc.Logout(ctx, sess.RefreshToken))
	require.NoError(t, svc.Logout(ctx, "unknown-token"))
	require.NoError(t, svc.Logout(ctx, ""))
}

func TestChangePassword(t *testing.T) {
	ctx := context.Background()
	svc, _, _ := newTestService(t)
	admin := bootstrapTestAdmin(t, svc, t.TempDir())
	sess, err := svc.Login(ctx, "admin", "admin-password", "dev", "1.2.3.4")
	require.NoError(t, err)

	// Wrong old password / weak new password.
	err = svc.ChangePassword(ctx, admin.User.UserID, "wrong-old", "new-password-1")
	require.ErrorIs(t, err, ErrOldPasswordMismatch)
	err = svc.ChangePassword(ctx, admin.User.UserID, "admin-password", "short")
	require.ErrorIs(t, err, ErrWeakPassword)
	err = svc.ChangePassword(ctx, admin.User.UserID, "", "new-password-1")
	require.ErrorIs(t, err, ErrOldPasswordMismatch)
	err = svc.ChangePassword(ctx, "missing-user", "admin-password", "new-password-1")
	require.ErrorIs(t, err, ErrUnauthorized)
	err = svc.ChangePassword(ctx, "", "admin-password", "new-password-1")
	require.ErrorIs(t, err, ErrUnauthorized)

	// Failed attempts leave the old password and refresh token intact.
	_, err = svc.Refresh(ctx, sess.RefreshToken)
	require.NoError(t, err)

	// Successful change revokes all refresh tokens.
	sess2, err := svc.Login(ctx, "admin", "admin-password", "dev", "1.2.3.4")
	require.NoError(t, err)
	require.NoError(t, svc.ChangePassword(ctx, admin.User.UserID, "admin-password", "new-password-1"))
	_, err = svc.Refresh(ctx, sess2.RefreshToken)
	require.ErrorIs(t, err, ErrRefreshRevoked)

	// Old password fails, new password succeeds.
	_, err = svc.Login(ctx, "admin", "admin-password", "dev", "1.2.3.4")
	require.ErrorIs(t, err, ErrInvalidCredentials)
	_, err = svc.Login(ctx, "admin", "new-password-1", "dev", "1.2.3.4")
	require.NoError(t, err)
}

func TestCreateInvite(t *testing.T) {
	ctx := context.Background()
	svc, clock, repo := newTestService(t)
	admin := bootstrapTestAdmin(t, svc, t.TempDir())
	adminPrincipal := tenancy.Principal{UserID: admin.User.UserID, SystemRole: tenancy.SystemRoleAdmin}
	memberPrincipal := tenancy.Principal{UserID: "member-1", SystemRole: tenancy.SystemRoleMember}

	_, _, _, err := svc.CreateInvite(ctx, memberPrincipal, "member", "", 1, time.Hour)
	require.ErrorIs(t, err, ErrForbidden)

	inv, plain, link, err := svc.CreateInvite(ctx, adminPrincipal, "", `[{"workspace_id":"w1","role":"editor"}]`, 0, 0)
	require.NoError(t, err)
	require.Len(t, plain, 22) // 128-bit base64url
	require.Equal(t, HashToken(plain), inv.CodeHash)
	require.NotContains(t, inv.CodeHash, plain)
	require.Equal(t, "member", inv.SystemRole)
	require.Equal(t, 1, inv.MaxUses)
	require.Equal(t, 0, inv.UsedCount)
	require.Equal(t, clock.Now().Add(72*time.Hour).UnixMilli(), inv.ExpiresAtMs)
	require.Equal(t, admin.User.UserID, inv.CreatedBy)
	require.Equal(t, `[{"workspace_id":"w1","role":"editor"}]`, inv.ProjectGrantsJSON)
	require.Equal(t, "kimiapp://invite?code="+plain, link)

	// Plaintext code is never stored.
	list, err := svc.ListInvites(ctx, 10, 0)
	require.NoError(t, err)
	require.Len(t, list, 1)
	require.Equal(t, inv.CodeHash, list[0].CodeHash)
	require.NotEqual(t, plain, list[0].CodeHash)

	// Admin invite with explicit ttl/max uses.
	invAdmin, _, _, err := svc.CreateInvite(ctx, adminPrincipal, "admin", "", 3, 2*time.Hour)
	require.NoError(t, err)
	require.Equal(t, "admin", invAdmin.SystemRole)
	require.Equal(t, 3, invAdmin.MaxUses)
	require.Equal(t, "[]", invAdmin.ProjectGrantsJSON)
	require.Equal(t, clock.Now().Add(2*time.Hour).UnixMilli(), invAdmin.ExpiresAtMs)

	// Invalid inputs.
	for name, call := range map[string]func() error{
		"bad-role": func() error { _, _, _, e := svc.CreateInvite(ctx, adminPrincipal, "superuser", "", 1, 0); return e },
		"bad-json": func() error {
			_, _, _, e := svc.CreateInvite(ctx, adminPrincipal, "member", `{not json`, 1, 0)
			return e
		},
		"bad-grant-role": func() error {
			_, _, _, e := svc.CreateInvite(ctx, adminPrincipal, "member", `[{"workspace_id":"w1","role":"root"}]`, 1, 0)
			return e
		},
		"missing-ws": func() error {
			_, _, _, e := svc.CreateInvite(ctx, adminPrincipal, "member", `[{"workspace_id":"","role":"viewer"}]`, 1, 0)
			return e
		},
	} {
		t.Run(name, func(t *testing.T) {
			require.ErrorIs(t, call(), ErrInvalidInput)
		})
	}

	// Invite URL includes the encoded gateway base URL when configured.
	svcURL, _, _ := newTestService(t, WithInviteBaseURL("http://192.168.31.47:18900"))
	adminURL := bootstrapTestAdmin(t, svcURL, t.TempDir())
	_, plainURL, linkURL, err := svcURL.CreateInvite(ctx,
		tenancy.Principal{UserID: adminURL.User.UserID, SystemRole: tenancy.SystemRoleAdmin},
		"member", "", 1, time.Hour)
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(linkURL, "kimiapp://invite?"))
	u, err := url.Parse(linkURL)
	require.NoError(t, err)
	require.Equal(t, "kimiapp", u.Scheme)
	require.Equal(t, "invite", u.Host)
	require.Equal(t, "http://192.168.31.47:18900", u.Query().Get("url"))
	require.Equal(t, plainURL, u.Query().Get("code"))

	_ = repo
}

func TestRegisterWithInvite(t *testing.T) {
	ctx := context.Background()
	svc, clock, repo := newTestService(t)
	admin := bootstrapTestAdmin(t, svc, t.TempDir())
	adminPrincipal := tenancy.Principal{UserID: admin.User.UserID, SystemRole: tenancy.SystemRoleAdmin}

	_, plain, _, err := svc.CreateInvite(ctx, adminPrincipal, "member", `[{"workspace_id":"w1","role":"editor"}]`, 1, time.Hour)
	require.NoError(t, err)

	// Validation failures do not consume the invite.
	_, err = svc.RegisterWithInvite(ctx, plain, "bob", "short", "dev")
	require.ErrorIs(t, err, ErrWeakPassword)
	_, err = svc.RegisterWithInvite(ctx, plain, "bad user", "bob-password", "dev")
	require.ErrorIs(t, err, ErrInvalidInput)
	_, err = svc.RegisterWithInvite(ctx, "", "bob", "bob-password", "dev")
	require.ErrorIs(t, err, ErrInvalidInput)

	sess, err := svc.RegisterWithInvite(ctx, plain, "bob", "bob-password", "dev")
	require.NoError(t, err)
	require.Equal(t, "bob", sess.User.Username)
	require.Equal(t, "member", sess.User.SystemRole)
	require.Equal(t, "Bearer", sess.TokenType)
	require.NotEmpty(t, sess.AccessToken)
	require.NotEmpty(t, sess.RefreshToken)

	claims, err := svc.TokenService().ParseAccessToken(sess.AccessToken)
	require.NoError(t, err)
	require.Equal(t, sess.User.UserID, claims.UserID)
	require.Equal(t, tenancy.SystemRoleMember, claims.SystemRole)

	stored, err := repo.GetUserByID(ctx, sess.User.UserID)
	require.NoError(t, err)
	require.NotNil(t, stored)
	require.Equal(t, tenancy.SystemRoleMember, stored.SystemRole)
	pm, err := repo.GetProjectMember(ctx, "w1", sess.User.UserID)
	require.NoError(t, err)
	require.NotNil(t, pm)
	require.Equal(t, "editor", pm.Role)

	// Invite exhausted after max_uses=1.
	_, err = svc.RegisterWithInvite(ctx, plain, "carol", "carol-password", "dev")
	require.ErrorIs(t, err, ErrInviteExhausted)

	// Unknown invite.
	_, err = svc.RegisterWithInvite(ctx, "bogus-invite-code", "carol", "carol-password", "dev")
	require.ErrorIs(t, err, ErrInviteInvalid)

	// Username conflict does not consume the invite.
	_, plain2, _, err := svc.CreateInvite(ctx, adminPrincipal, "member", "", 1, time.Hour)
	require.NoError(t, err)
	_, err = svc.RegisterWithInvite(ctx, plain2, "bob", "another-password", "dev")
	require.ErrorIs(t, err, ErrUsernameTaken)
	_, err = svc.RegisterWithInvite(ctx, plain2, "carol", "carol-password", "dev")
	require.NoError(t, err)

	// Expired invite.
	_, plainExp, _, err := svc.CreateInvite(ctx, adminPrincipal, "member", "", 1, time.Minute)
	require.NoError(t, err)
	clock.Advance(2 * time.Minute)
	_, err = svc.RegisterWithInvite(ctx, plainExp, "dave", "dave-password", "dev")
	require.ErrorIs(t, err, ErrInviteExpired)

	// Revoked invite.
	invRev, plainRev, _, err := svc.CreateInvite(ctx, adminPrincipal, "member", "", 1, time.Hour)
	require.NoError(t, err)
	require.NoError(t, svc.RevokeInvite(ctx, invRev.ID))
	_, err = svc.RegisterWithInvite(ctx, plainRev, "erin", "erin-password", "dev")
	require.ErrorIs(t, err, ErrInviteInvalid)

	// Admin invite grants the admin system role.
	_, plainAdmin, _, err := svc.CreateInvite(ctx, adminPrincipal, "admin", "", 1, time.Hour)
	require.NoError(t, err)
	admin2, err := svc.RegisterWithInvite(ctx, plainAdmin, "frank", "frank-password", "dev")
	require.NoError(t, err)
	require.Equal(t, "admin", admin2.User.SystemRole)
}
