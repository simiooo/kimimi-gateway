package upstream

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestFileTokenSource_ReadTrimAndErrors(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "server.token")

	src := NewFileTokenSource(path)
	_, err := src.Token()
	require.Error(t, err)

	require.NoError(t, os.WriteFile(path, []byte("  secret-token\n"), 0o600))
	tok, err := src.Token()
	require.NoError(t, err)
	require.Equal(t, "secret-token", tok)

	// Empty/whitespace token is rejected.
	require.NoError(t, os.WriteFile(path, []byte("  \n\t "), 0o600))
	_, err = src.Reload()
	require.Error(t, err)
}

func TestFileTokenSource_PermissionWarningOnceWithoutTokenLeak(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "server.token")
	require.NoError(t, os.WriteFile(path, []byte("tok-123"), 0o644))

	var warnings atomic.Int32
	var lastMsg atomic.Value
	src := NewFileTokenSource(path, WithTokenPermWarn(func(msg string) {
		warnings.Add(1)
		lastMsg.Store(msg)
	}))

	tok, err := src.Token()
	require.NoError(t, err)
	require.Equal(t, "tok-123", tok)
	require.Equal(t, int32(1), warnings.Load())
	require.Contains(t, lastMsg.Load().(string), "0644")
	require.False(t, strings.Contains(lastMsg.Load().(string), "tok-123"), "warning must not leak token")

	// Reload does not warn a second time.
	_, err = src.Reload()
	require.NoError(t, err)
	require.Equal(t, int32(1), warnings.Load())

	// 0600 produces no warning.
	path2 := filepath.Join(dir, "server2.token")
	require.NoError(t, os.WriteFile(path2, []byte("tok-600"), 0o600))
	var warnings2 atomic.Int32
	src2 := NewFileTokenSource(path2, WithTokenPermWarn(func(string) { warnings2.Add(1) }))
	tok, err = src2.Token()
	require.NoError(t, err)
	require.Equal(t, "tok-600", tok)
	require.Equal(t, int32(0), warnings2.Load())
}

func TestFileTokenSource_CacheRefreshReload(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "server.token")
	require.NoError(t, os.WriteFile(path, []byte("old-token"), 0o600))

	src := NewFileTokenSource(path, WithTokenCacheTTL(time.Minute))
	tok, err := src.Token()
	require.NoError(t, err)
	require.Equal(t, "old-token", tok)

	require.NoError(t, os.WriteFile(path, []byte("new-token"), 0o600))
	// Cached value is returned until Reload/Refresh.
	tok, err = src.Token()
	require.NoError(t, err)
	require.Equal(t, "old-token", tok)

	tok, err = src.Reload()
	require.NoError(t, err)
	require.Equal(t, "new-token", tok)

	require.NoError(t, os.WriteFile(path, []byte("newer-token"), 0o600))
	tok, err = src.RefreshToken()
	require.NoError(t, err)
	require.Equal(t, "newer-token", tok)
}

func TestFileTokenSource_ImplementsReloadable(t *testing.T) {
	var _ ReloadableTokenProvider = NewFileTokenSource("x")
	var _ TokenProvider = NewFileTokenSource("x")
}

func TestBanGuard_CooldownAndExpiry(t *testing.T) {
	now := time.Unix(1000, 0)
	guard := NewBanGuardWithClock(200*time.Millisecond, func() time.Time { return now })
	require.NoError(t, guard.Check())

	guard.RecordBan()
	err := guard.Check()
	require.ErrorIs(t, err, ErrUpstreamBanned)
	var banned *BannedError
	require.True(t, errors.As(err, &banned))
	require.Greater(t, banned.RetryAfterMs, int64(0))
	require.LessOrEqual(t, banned.RetryAfterMs, int64(200))
	require.True(t, guard.BannedUntil().Equal(now.Add(200*time.Millisecond)))

	now = now.Add(199 * time.Millisecond)
	require.ErrorIs(t, guard.Check(), ErrUpstreamBanned)
	now = now.Add(2 * time.Millisecond)
	require.NoError(t, guard.Check())
}
