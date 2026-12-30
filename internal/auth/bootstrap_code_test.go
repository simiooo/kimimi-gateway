package auth

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestGenerateBootstrapCodeFormatAndAlphabet(t *testing.T) {
	seen := make(map[string]struct{})
	for i := 0; i < 200; i++ {
		code, err := GenerateBootstrapCode()
		require.NoError(t, err)
		require.Len(t, code, 9)
		require.Equal(t, byte('-'), code[4])
		for j, r := range code {
			if j == 4 {
				continue
			}
			require.True(t, strings.ContainsRune(bootstrapAlphabet, r), "unexpected char %q in %q", r, code)
		}
		seen[code] = struct{}{}
	}
	require.Greater(t, len(seen), 190, "bootstrap codes must be random")
}

func TestBootstrapTokenMatchesNormalizationAndLegacy(t *testing.T) {
	stored := "K7M9-2Q4X"
	for _, provided := range []string{
		"K7M9-2Q4X",
		"k7m9-2q4x",
		"k7m92q4x",
		" K7M9 2Q4X ",
		"k7m9 2q4x",
	} {
		require.True(t, bootstrapTokenMatches(stored, provided), "expected match for %q", provided)
	}
	require.False(t, bootstrapTokenMatches(stored, "K7M9-2Q4Y"))
	require.False(t, bootstrapTokenMatches(stored, "K7M9-2Q4X0"))
	require.False(t, bootstrapTokenMatches(stored, ""))
	require.False(t, bootstrapTokenMatches("", stored))

	legacy := strings.Repeat("AbCd", 16) // 64-char legacy token
	require.True(t, bootstrapTokenMatches(legacy, legacy))
	require.False(t, bootstrapTokenMatches(legacy, legacy+"x"))
}

func TestBootstrapAcceptsNormalizedAndLegacyTokens(t *testing.T) {
	ctx := context.Background()
	for _, variant := range []string{"lower-nodash", "spaces", "legacy"} {
		t.Run(variant, func(t *testing.T) {
			svc, _, _ := newTestService(t)
			dir := t.TempDir()
			if variant == "legacy" {
				legacy := strings.Repeat("x9Q", 21) + "z" // 64-char legacy token
				require.NoError(t, os.WriteFile(filepath.Join(dir, BootstrapTokenFilename), []byte(legacy), 0o600))
				_, err := svc.EnsureBootstrap(ctx, dir)
				require.NoError(t, err)
				sess, err := svc.Bootstrap(ctx, legacy, "admin", "admin-password", "dev")
				require.NoError(t, err)
				require.Equal(t, "admin", sess.User.Username)
				return
			}
			created, err := svc.EnsureBootstrap(ctx, dir)
			require.NoError(t, err)
			require.True(t, created)
			raw, err := os.ReadFile(filepath.Join(dir, BootstrapTokenFilename))
			require.NoError(t, err)
			stored := strings.TrimSpace(string(raw))
			provided := strings.ReplaceAll(strings.ToLower(stored), "-", "")
			if variant == "spaces" {
				provided = strings.ToLower(stored[:4]) + " " + strings.ToLower(stored[5:])
			}
			sess, err := svc.Bootstrap(ctx, provided, "admin", "admin-password", "dev")
			require.NoError(t, err)
			require.Equal(t, "admin", sess.User.Username)
		})
	}
}

func TestBootstrapFailureCooldown(t *testing.T) {
	ctx := context.Background()
	svc, clock, _ := newTestService(t)
	dir := t.TempDir()
	created, err := svc.EnsureBootstrap(ctx, dir)
	require.NoError(t, err)
	require.True(t, created)
	raw, err := os.ReadFile(filepath.Join(dir, BootstrapTokenFilename))
	require.NoError(t, err)
	token := strings.TrimSpace(string(raw))

	for i := 0; i < 5; i++ {
		_, err := svc.Bootstrap(ctx, "WRNG-CODE", "admin", "admin-password", "dev")
		require.ErrorIs(t, err, ErrBootstrapTokenInvalid)
	}
	_, err = svc.Bootstrap(ctx, token, "admin", "admin-password", "dev")
	var brl *BootstrapRateLimitedError
	require.True(t, errors.As(err, &brl), "expected BootstrapRateLimitedError, got %v", err)
	require.Greater(t, brl.RetryAfter, time.Duration(0))
	require.LessOrEqual(t, brl.RetryAfter, 6*time.Second)

	clock.Advance(7 * time.Second)
	sess, err := svc.Bootstrap(ctx, token, "admin", "admin-password", "dev")
	require.NoError(t, err)
	require.Equal(t, "admin", sess.User.Username)
}

func TestBuildBootstrapURL(t *testing.T) {
	link := BuildBootstrapURL("http://192.168.31.47:18800", "K7M9-2Q4X")
	require.Equal(t, "kimiapp://bootstrap?url=http%3A%2F%2F192.168.31.47%3A18800&token=K7M9-2Q4X", link)
	require.True(t, strings.HasPrefix(link, "kimiapp://bootstrap?url="))
}
