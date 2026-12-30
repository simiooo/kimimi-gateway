package auth

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// assertSameSession compares two sessions without echoing token values in
// failure messages.
func assertSameSession(t *testing.T, want, got AuthSession) {
	t.Helper()
	require.Equal(t, want.User, got.User)
	require.Equal(t, want.TokenType, got.TokenType)
	require.Equal(t, want.ExpiresIn, got.ExpiresIn)
	require.Equal(t, want.AccessTokenExpiresAtMs, got.AccessTokenExpiresAtMs)
	require.Equal(t, want.RefreshTokenExpiresAtMs, got.RefreshTokenExpiresAtMs)
	require.True(t, want.AccessToken != "" && want.AccessToken == got.AccessToken, "access token differs")
	require.True(t, want.RefreshToken != "" && want.RefreshToken == got.RefreshToken, "refresh token differs")
}

func TestRefreshGraceIdempotentReplay(t *testing.T) {
	ctx := context.Background()
	svc, clock, _ := newTestService(t)
	_ = bootstrapTestAdmin(t, svc, t.TempDir())
	sess1, err := svc.Login(ctx, "admin", "admin-password", "dev", "1.2.3.4")
	require.NoError(t, err)

	sessA, err := svc.Refresh(ctx, sess1.RefreshToken)
	require.NoError(t, err)

	// Within the grace window the replay returns the identical session.
	clock.Advance(10 * time.Second)
	sessB, err := svc.Refresh(ctx, sess1.RefreshToken)
	require.NoError(t, err)
	assertSameSession(t, sessA, sessB)

	// The rotated token was not revoked and keeps rotating normally.
	sessC, err := svc.Refresh(ctx, sessB.RefreshToken)
	require.NoError(t, err)
	require.True(t, sessC.RefreshToken != "" && sessC.RefreshToken != sessA.RefreshToken,
		"refresh token did not rotate")
	require.False(t, sessC.AccessToken == sessA.AccessToken, "access token did not rotate")
}

func TestRefreshGraceConcurrentReplay(t *testing.T) {
	ctx := context.Background()
	svc, _, _ := newTestService(t)
	_ = bootstrapTestAdmin(t, svc, t.TempDir())
	sess, err := svc.Login(ctx, "admin", "admin-password", "dev", "1.2.3.4")
	require.NoError(t, err)

	const workers = 10
	start := make(chan struct{})
	results := make([]AuthSession, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func(idx int) {
			defer wg.Done()
			<-start
			results[idx], errs[idx] = svc.Refresh(ctx, sess.RefreshToken)
		}(i)
	}
	close(start)
	wg.Wait()

	for i := 0; i < workers; i++ {
		require.NoError(t, errs[i])
		assertSameSession(t, results[0], results[i])
	}

	// The shared rotated token still works, proving nothing was revoked.
	next, err := svc.Refresh(ctx, results[0].RefreshToken)
	require.NoError(t, err)
	require.True(t, next.RefreshToken != "" && next.RefreshToken != results[0].RefreshToken,
		"refresh token did not rotate")
}

func TestRefreshGraceExpiredReplayTriggersReuseRevocation(t *testing.T) {
	ctx := context.Background()
	svc, clock, _ := newTestService(t)
	_ = bootstrapTestAdmin(t, svc, t.TempDir())
	sess1, err := svc.Login(ctx, "admin", "admin-password", "dev", "1.2.3.4")
	require.NoError(t, err)

	sessA, err := svc.Refresh(ctx, sess1.RefreshToken)
	require.NoError(t, err)

	clock.Advance(DefaultRefreshGraceWindow + time.Second)
	_, err = svc.Refresh(ctx, sess1.RefreshToken)
	require.ErrorIs(t, err, ErrRefreshReuse)

	// Reuse detection revoked every refresh token of the user, including sessA.
	_, err = svc.Refresh(ctx, sessA.RefreshToken)
	require.ErrorIs(t, err, ErrRefreshRevoked)
}

func TestRefreshGraceLogoutWithNewTokenBlocksOldReplay(t *testing.T) {
	ctx := context.Background()
	svc, clock, _ := newTestService(t)
	_ = bootstrapTestAdmin(t, svc, t.TempDir())
	sess1, err := svc.Login(ctx, "admin", "admin-password", "dev", "1.2.3.4")
	require.NoError(t, err)

	sessA, err := svc.Refresh(ctx, sess1.RefreshToken)
	require.NoError(t, err)

	require.NoError(t, svc.Logout(ctx, sessA.RefreshToken))
	_, err = svc.Refresh(ctx, sessA.RefreshToken)
	require.ErrorIs(t, err, ErrRefreshRevoked)

	// Replaying the old token inside the window must not resurrect the
	// logged-out session; the cached entry was purged on logout.
	clock.Advance(5 * time.Second)
	_, err = svc.Refresh(ctx, sess1.RefreshToken)
	require.ErrorIs(t, err, ErrRefreshReuse)
	_, err = svc.Refresh(ctx, sessA.RefreshToken)
	require.ErrorIs(t, err, ErrRefreshRevoked)
}

func TestRefreshGraceLogoutWithOldTokenPurgesEntry(t *testing.T) {
	ctx := context.Background()
	svc, _, _ := newTestService(t)
	_ = bootstrapTestAdmin(t, svc, t.TempDir())
	sess1, err := svc.Login(ctx, "admin", "admin-password", "dev", "1.2.3.4")
	require.NoError(t, err)

	sessA, err := svc.Refresh(ctx, sess1.RefreshToken)
	require.NoError(t, err)

	require.NoError(t, svc.Logout(ctx, sess1.RefreshToken))
	_, err = svc.Refresh(ctx, sess1.RefreshToken)
	require.ErrorIs(t, err, ErrRefreshReuse)
	_, err = svc.Refresh(ctx, sessA.RefreshToken)
	require.ErrorIs(t, err, ErrRefreshRevoked)
}

func TestRefreshGraceDisabledRestoresStrictReuse(t *testing.T) {
	for _, tc := range []struct {
		name   string
		window time.Duration
	}{
		{name: "negative", window: -time.Second},
		{name: "zero", window: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			svc, _, _ := newTestService(t, WithRefreshGraceWindow(tc.window))
			_ = bootstrapTestAdmin(t, svc, t.TempDir())
			sess1, err := svc.Login(ctx, "admin", "admin-password", "dev", "1.2.3.4")
			require.NoError(t, err)

			sessA, err := svc.Refresh(ctx, sess1.RefreshToken)
			require.NoError(t, err)

			_, err = svc.Refresh(ctx, sess1.RefreshToken)
			require.ErrorIs(t, err, ErrRefreshReuse)
			_, err = svc.Refresh(ctx, sessA.RefreshToken)
			require.ErrorIs(t, err, ErrRefreshRevoked)
		})
	}
}

func TestRefreshGracePurgedOnRevokeAllSessions(t *testing.T) {
	ctx := context.Background()
	svc, _, _ := newTestService(t)
	_ = bootstrapTestAdmin(t, svc, t.TempDir())
	sess1, err := svc.Login(ctx, "admin", "admin-password", "dev", "1.2.3.4")
	require.NoError(t, err)

	sessA, err := svc.Refresh(ctx, sess1.RefreshToken)
	require.NoError(t, err)
	require.NoError(t, svc.RevokeAllSessions(ctx, sessA.User.UserID))

	_, err = svc.Refresh(ctx, sess1.RefreshToken)
	require.ErrorIs(t, err, ErrRefreshReuse)
	_, err = svc.Refresh(ctx, sessA.RefreshToken)
	require.ErrorIs(t, err, ErrRefreshRevoked)
}

func TestRefreshGracePurgedOnChangePassword(t *testing.T) {
	ctx := context.Background()
	svc, _, _ := newTestService(t)
	admin := bootstrapTestAdmin(t, svc, t.TempDir())
	sess1, err := svc.Login(ctx, "admin", "admin-password", "dev", "1.2.3.4")
	require.NoError(t, err)

	sessA, err := svc.Refresh(ctx, sess1.RefreshToken)
	require.NoError(t, err)
	require.NoError(t, svc.ChangePassword(ctx, admin.User.UserID, "admin-password", "new-password-1"))

	_, err = svc.Refresh(ctx, sess1.RefreshToken)
	require.ErrorIs(t, err, ErrRefreshReuse)
	_, err = svc.Refresh(ctx, sessA.RefreshToken)
	require.ErrorIs(t, err, ErrRefreshRevoked)
}

func TestRefreshGraceCacheBoundedAndPruned(t *testing.T) {
	svc, clock, _ := newTestService(t)
	now := clock.Now()
	for i := 0; i < maxRefreshGraceEntries+50; i++ {
		svc.publishRefreshGrace(
			fmt.Sprintf("old-%d", i),
			"u1",
			fmt.Sprintf("new-%d", i),
			AuthSession{RefreshToken: "dummy"},
			now,
			nil,
		)
	}
	svc.refreshGraceMu.Lock()
	size := len(svc.refreshGrace)
	svc.refreshGraceMu.Unlock()
	require.Equal(t, maxRefreshGraceEntries, size)

	// Publishing after the window prunes every expired entry.
	svc.publishRefreshGrace("fresh", "u2", "new-fresh", AuthSession{RefreshToken: "dummy"}, now.Add(DefaultRefreshGraceWindow+time.Second), nil)
	svc.refreshGraceMu.Lock()
	_, stale := svc.refreshGrace["old-0"]
	_, fresh := svc.refreshGrace["fresh"]
	sizeAfter := len(svc.refreshGrace)
	svc.refreshGraceMu.Unlock()
	require.False(t, stale)
	require.True(t, fresh)
	require.Equal(t, 1, sizeAfter)
}

func TestTokenTTLIgnoresNonPositiveOverrides(t *testing.T) {
	tokens, err := NewTokenService(testSecret, WithAccessTTL(0), WithRefreshTTL(0))
	require.NoError(t, err)
	require.Equal(t, DefaultAccessTTL, tokens.AccessTTL)
	require.Equal(t, DefaultRefreshTTL, tokens.RefreshTTL)

	tokens, err = NewTokenService(testSecret, WithAccessTTL(-time.Minute), WithRefreshTTL(-time.Hour))
	require.NoError(t, err)
	require.Equal(t, DefaultAccessTTL, tokens.AccessTTL)
	require.Equal(t, DefaultRefreshTTL, tokens.RefreshTTL)
}
