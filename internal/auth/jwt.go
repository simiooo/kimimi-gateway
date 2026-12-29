package auth

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/oklog/ulid/v2"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

const (
	// DefaultAccessTTL is the default JWT access token lifetime.
	DefaultAccessTTL = 15 * time.Minute
	// DefaultRefreshTTL is the default opaque refresh token lifetime.
	DefaultRefreshTTL = 30 * 24 * time.Hour
	// MinSigningSecretLen is the minimum HMAC signing secret length.
	MinSigningSecretLen = 32
	// tokenIssuer is set on every issued access token.
	tokenIssuer = "kimi-gateway"
)

// Claims are the validated claims extracted from an access token.
type Claims struct {
	UserID     string
	SystemRole tenancy.SystemRole
	JTI        string
	IssuedAt   time.Time
	ExpiresAt  time.Time
}

type accessClaims struct {
	Role string `json:"role"`
	jwt.RegisteredClaims
}

// TokenService issues and validates access tokens (HS256 JWT) and generates
// opaque refresh tokens. Refresh tokens are never JWTs: they are 32-byte
// random strings whose SHA-256 hex hash is stored in the database.
type TokenService struct {
	secret     []byte
	AccessTTL  time.Duration
	RefreshTTL time.Duration
	nowFunc    func() time.Time
}

// TokenOption configures a TokenService.
type TokenOption func(*TokenService)

// WithAccessTTL overrides the access token TTL.
func WithAccessTTL(d time.Duration) TokenOption {
	return func(s *TokenService) {
		if d > 0 {
			s.AccessTTL = d
		}
	}
}

// WithRefreshTTL overrides the refresh token TTL.
func WithRefreshTTL(d time.Duration) TokenOption {
	return func(s *TokenService) {
		if d > 0 {
			s.RefreshTTL = d
		}
	}
}

// WithTokenClock injects a clock for token issuance/validation (tests).
func WithTokenClock(fn func() time.Time) TokenOption {
	return func(s *TokenService) {
		if fn != nil {
			s.nowFunc = fn
		}
	}
}

// NewTokenService creates a TokenService. secret must be at least 32 bytes.
func NewTokenService(secret []byte, opts ...TokenOption) (*TokenService, error) {
	if len(secret) < MinSigningSecretLen {
		return nil, ErrSigningSecretTooShort
	}
	s := &TokenService{
		secret:     append([]byte(nil), secret...),
		AccessTTL:  DefaultAccessTTL,
		RefreshTTL: DefaultRefreshTTL,
		nowFunc:    time.Now,
	}
	for _, opt := range opts {
		opt(s)
	}
	return s, nil
}

// IssueAccessToken signs an HS256 JWT with claims sub, role, jti, iat, exp.
func (s *TokenService) IssueAccessToken(userID string, role tenancy.SystemRole) (string, time.Time, error) {
	if userID == "" {
		return "", time.Time{}, ErrInvalidInput
	}
	now := s.nowFunc()
	exp := now.Add(s.AccessTTL)
	claims := &accessClaims{
		Role: string(role),
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    tokenIssuer,
			Subject:   userID,
			ID:        ulid.Make().String(),
			IssuedAt:  jwt.NewNumericDate(now),
			NotBefore: jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(exp),
		},
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	signed, err := tok.SignedString(s.secret)
	if err != nil {
		return "", time.Time{}, fmt.Errorf("auth: sign access token: %w", err)
	}
	return signed, exp, nil
}

// ParseAccessToken validates an access token strictly as HS256 (rejecting
// alg=none/HS384/etc. algorithm-confusion attempts) and enforces exp.
// It distinguishes ErrTokenExpired from ErrTokenInvalid.
func (s *TokenService) ParseAccessToken(token string) (Claims, error) {
	if strings.TrimSpace(token) == "" {
		return Claims{}, ErrTokenInvalid
	}
	ac := &accessClaims{}
	parsed, err := jwt.ParseWithClaims(token, ac, func(t *jwt.Token) (any, error) {
		if t.Method != jwt.SigningMethodHS256 {
			return nil, ErrTokenInvalid
		}
		return s.secret, nil
	},
		jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}),
		jwt.WithExpirationRequired(),
		jwt.WithTimeFunc(s.nowFunc),
	)
	if err != nil {
		if errors.Is(err, jwt.ErrTokenExpired) {
			return Claims{}, ErrTokenExpired
		}
		return Claims{}, ErrTokenInvalid
	}
	if !parsed.Valid || ac.Subject == "" || ac.Role == "" {
		return Claims{}, ErrTokenInvalid
	}
	claims := Claims{
		UserID:     ac.Subject,
		SystemRole: tenancy.SystemRole(ac.Role),
		JTI:        ac.ID,
	}
	if ac.IssuedAt != nil {
		claims.IssuedAt = ac.IssuedAt.Time
	}
	if ac.ExpiresAt != nil {
		claims.ExpiresAt = ac.ExpiresAt.Time
	}
	return claims, nil
}

// GenerateOpaqueToken returns n random bytes encoded as unpadded base64url.
func GenerateOpaqueToken(n int) (string, error) {
	if n <= 0 {
		return "", ErrInvalidInput
	}
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("auth: random token: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(buf), nil
}

// HashToken returns the lowercase hex SHA-256 of a plaintext token. Used for
// refresh tokens and invite codes (the database stores only this hash).
func HashToken(plain string) string {
	sum := sha256.Sum256([]byte(plain))
	return hex.EncodeToString(sum[:])
}
