package auth

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

var testSecret = []byte("0123456789abcdef0123456789abcdef")

func newTestTokenService(t *testing.T, opts ...TokenOption) *TokenService {
	t.Helper()
	ts, err := NewTokenService(testSecret, opts...)
	require.NoError(t, err)
	return ts
}

func TestNewTokenServiceRejectsShortSecret(t *testing.T) {
	for _, n := range []int{0, 1, 16, 31} {
		_, err := NewTokenService(make([]byte, n))
		require.ErrorIs(t, err, ErrSigningSecretTooShort)
	}
	ts, err := NewTokenService(make([]byte, 32))
	require.NoError(t, err)
	require.Equal(t, DefaultAccessTTL, ts.AccessTTL)
	require.Equal(t, DefaultRefreshTTL, ts.RefreshTTL)
}

func TestIssueAndParseAccessToken(t *testing.T) {
	now := time.UnixMilli(1_700_000_000_000)
	ts := newTestTokenService(t, WithAccessTTL(15*time.Minute), WithTokenClock(func() time.Time { return now }))
	token, exp, err := ts.IssueAccessToken("user-123", tenancy.SystemRoleAdmin)
	require.NoError(t, err)
	require.Equal(t, now.Add(15*time.Minute).UnixMilli(), exp.UnixMilli())
	require.Equal(t, 3, len(strings.Split(token, ".")))

	claims, err := ts.ParseAccessToken(token)
	require.NoError(t, err)
	require.Equal(t, "user-123", claims.UserID)
	require.Equal(t, tenancy.SystemRoleAdmin, claims.SystemRole)
	require.NotEmpty(t, claims.JTI)
	require.Equal(t, exp.Unix(), claims.ExpiresAt.Unix())
	require.Equal(t, now.Unix(), claims.IssuedAt.Unix())
}

func TestParseAccessTokenRejectsTamperedSignature(t *testing.T) {
	ts := newTestTokenService(t)
	token, _, err := ts.IssueAccessToken("user-1", tenancy.SystemRoleMember)
	require.NoError(t, err)
	parts := strings.Split(token, ".")
	require.Len(t, parts, 3)
	sig := []byte(parts[2])
	if sig[0] == 'A' {
		sig[0] = 'B'
	} else {
		sig[0] = 'A'
	}
	tampered := parts[0] + "." + parts[1] + "." + string(sig)
	_, err = ts.ParseAccessToken(tampered)
	require.ErrorIs(t, err, ErrTokenInvalid)

	// Tamper with payload too.
	payload := []byte(parts[1])
	if payload[0] == 'e' {
		payload[0] = 'f'
	} else {
		payload[0] = 'e'
	}
	_, err = ts.ParseAccessToken(parts[0] + "." + string(payload) + "." + parts[2])
	require.ErrorIs(t, err, ErrTokenInvalid)
}

func TestParseAccessTokenRejectsAlgNone(t *testing.T) {
	ts := newTestTokenService(t)
	claims := jwt.MapClaims{
		"sub":  "attacker",
		"role": "admin",
		"jti":  "x",
		"iat":  time.Now().Unix(),
		"exp":  time.Now().Add(time.Hour).Unix(),
	}
	unsigned, err := jwt.NewWithClaims(jwt.SigningMethodNone, claims).SignedString(jwt.UnsafeAllowNoneSignatureType)
	require.NoError(t, err)
	_, err = ts.ParseAccessToken(unsigned)
	require.ErrorIs(t, err, ErrTokenInvalid)
}

func TestParseAccessTokenRejectsHS384(t *testing.T) {
	ts := newTestTokenService(t)
	claims := jwt.MapClaims{
		"sub":  "attacker",
		"role": "admin",
		"jti":  "x",
		"iat":  time.Now().Unix(),
		"exp":  time.Now().Add(time.Hour).Unix(),
	}
	hs384, err := jwt.NewWithClaims(jwt.SigningMethodHS384, claims).SignedString(testSecret)
	require.NoError(t, err)
	_, err = ts.ParseAccessToken(hs384)
	require.ErrorIs(t, err, ErrTokenInvalid)
}

func TestParseAccessTokenExpired(t *testing.T) {
	now := time.UnixMilli(1_700_000_000_000)
	clock := now
	ts := newTestTokenService(t, WithAccessTTL(time.Minute), WithTokenClock(func() time.Time { return clock }))
	token, _, err := ts.IssueAccessToken("u1", tenancy.SystemRoleMember)
	require.NoError(t, err)
	_, err = ts.ParseAccessToken(token)
	require.NoError(t, err)

	clock = now.Add(2 * time.Minute)
	_, err = ts.ParseAccessToken(token)
	require.ErrorIs(t, err, ErrTokenExpired)
}

func TestParseAccessTokenRejectsWrongSecret(t *testing.T) {
	ts := newTestTokenService(t)
	token, _, err := ts.IssueAccessToken("u1", tenancy.SystemRoleMember)
	require.NoError(t, err)

	other, err := NewTokenService([]byte("ffffffffffffffffffffffffffffffff"))
	require.NoError(t, err)
	_, err = other.ParseAccessToken(token)
	require.ErrorIs(t, err, ErrTokenInvalid)
}

func TestParseAccessTokenRejectsMalformedAndMissingClaims(t *testing.T) {
	noExp, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"sub": "u1", "role": "member",
	}).SignedString(testSecret)
	require.NoError(t, err)
	noSub, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"role": "member", "exp": time.Now().Add(time.Hour).Unix(),
	}).SignedString(testSecret)
	require.NoError(t, err)
	noRole, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"sub": "u1", "exp": time.Now().Add(time.Hour).Unix(),
	}).SignedString(testSecret)
	require.NoError(t, err)

	ts := newTestTokenService(t)
	for name, tok := range map[string]string{
		"empty":   "",
		"garbage": "not.a.jwt",
		"no-exp":  noExp,
		"no-sub":  noSub,
		"no-role": noRole,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := ts.ParseAccessToken(tok)
			require.True(t, errors.Is(err, ErrTokenInvalid), "got %v", err)
		})
	}
}

func TestIssueAccessTokenRequiresUserID(t *testing.T) {
	ts := newTestTokenService(t)
	_, _, err := ts.IssueAccessToken("", tenancy.SystemRoleMember)
	require.ErrorIs(t, err, ErrInvalidInput)
}

func TestOpaqueTokenAndHash(t *testing.T) {
	tok1, err := GenerateOpaqueToken(32)
	require.NoError(t, err)
	tok2, err := GenerateOpaqueToken(32)
	require.NoError(t, err)
	require.NotEqual(t, tok1, tok2)
	require.Len(t, tok1, 43) // ceil(32*4/3) unpadded base64url
	require.NotContains(t, tok1, "=")
	require.NotContains(t, tok1, "/")
	require.NotContains(t, tok1, "+")

	require.Len(t, HashToken(tok1), 64)
	require.Equal(t, HashToken(tok1), HashToken(tok1))
	require.NotEqual(t, HashToken(tok1), HashToken(tok2))

	_, err = GenerateOpaqueToken(0)
	require.ErrorIs(t, err, ErrInvalidInput)
}
