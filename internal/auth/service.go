package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/oklog/ulid/v2"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

const (
	// BootstrapTokenFilename is the bootstrap token file name under <data_dir>.
	// The file is created with mode 0600 and removed as soon as the first admin
	// is created.
	BootstrapTokenFilename = "bootstrap_token"
	// MinPasswordLen is the minimum accepted password length.
	MinPasswordLen = 8
	// MaxPasswordLen caps request password size to avoid hashing huge inputs.
	MaxPasswordLen = 1024
	// MaxUsernameLen caps username length.
	MaxUsernameLen = 64
	// DefaultInviteTTL is the default invite validity (72h, PLAN §22.6).
	DefaultInviteTTL = 72 * time.Hour
	// InviteLinkScheme is the invite deep-link prefix. PLAN §22.6 mentions
	// both kimi-gateway://invite and kimiapp://invite; this package standardizes
	// on kimiapp://invite.
	InviteLinkScheme = "kimiapp://invite"
)

// BuildInviteURL builds the one-time invite link returned by CreateInvite.
// When baseURL is non-empty it is URL-encoded into the `url` query parameter
// so the App can pre-fill the gateway address.
func BuildInviteURL(baseURL, plainCode string) string {
	if baseURL != "" {
		return InviteLinkScheme + "?url=" + url.QueryEscape(baseURL) + "&code=" + url.QueryEscape(plainCode)
	}
	return InviteLinkScheme + "?code=" + url.QueryEscape(plainCode)
}

// Service orchestrates auth business logic on top of a Repository and a
// TokenService. A clock can be injected for deterministic TTL/expiry tests.
type Service struct {
	repo             Repository
	tokens           *TokenService
	nowFunc          func() time.Time
	passwordParams   Params
	dummyHash        string
	limiter          *loginLimiter
	bootstrapLimiter *loginLimiter
	inviteBaseURL    string
	pairCodes        *PairCodeManager

	mu              sync.Mutex
	adminMu         sync.Mutex
	dataDir         string
	bootstrapClosed bool

	maxLoginFailures int
	loginCooldowns   []time.Duration

	refreshGraceMu       sync.Mutex
	refreshGrace         map[string]*refreshGraceEntry
	refreshGraceInFlight map[string]chan struct{}
	refreshGraceWindow   time.Duration
}

// ServiceOption configures a Service.
type ServiceOption func(*Service)

// WithClock injects a clock used for sessions, expiries, limiter and tokens.
func WithClock(fn func() time.Time) ServiceOption {
	return func(s *Service) {
		if fn != nil {
			s.nowFunc = fn
			if s.tokens != nil {
				s.tokens.nowFunc = fn
			}
		}
	}
}

// WithPasswordParams overrides Argon2id parameters (tests use TestParams).
func WithPasswordParams(p Params) ServiceOption {
	return func(s *Service) { s.passwordParams = p }
}

// WithInviteBaseURL sets the gateway base URL embedded in invite links.
func WithInviteBaseURL(u string) ServiceOption {
	return func(s *Service) { s.inviteBaseURL = strings.TrimSpace(u) }
}

// WithDataDir configures the directory holding bootstrap_token without
// requiring EnsureBootstrap to be called first.
func WithDataDir(dir string) ServiceOption {
	return func(s *Service) { s.dataDir = dir }
}

// WithPairCodes attaches a shared PairCodeManager.
func WithPairCodes(m *PairCodeManager) ServiceOption {
	return func(s *Service) {
		if m != nil {
			s.pairCodes = m
		}
	}
}

// WithMaxLoginFailures overrides the per-username failure threshold (default 5).
func WithMaxLoginFailures(n int) ServiceOption {
	return func(s *Service) {
		if n > 0 {
			s.maxLoginFailures = n
		}
	}
}

// WithLoginCooldowns overrides the progressive cooldown schedule.
func WithLoginCooldowns(cd []time.Duration) ServiceOption {
	return func(s *Service) {
		if len(cd) > 0 {
			s.loginCooldowns = append([]time.Duration(nil), cd...)
		}
	}
}

// NewService builds a Service. tokens must be non-nil.
func NewService(repo Repository, tokens *TokenService, opts ...ServiceOption) *Service {
	s := &Service{
		repo:               repo,
		tokens:             tokens,
		nowFunc:            time.Now,
		passwordParams:     DefaultParams,
		maxLoginFailures:   defaultMaxLoginFailures,
		loginCooldowns:     defaultLoginCooldowns,
		refreshGraceWindow: DefaultRefreshGraceWindow,
	}
	for _, opt := range opts {
		opt(s)
	}
	s.passwordParams = s.passwordParams.withDefaults()
	dummy, err := HashPassword("kimi-gateway-dummy-password", s.passwordParams)
	if err == nil {
		s.dummyHash = dummy
	}
	s.limiter = newLoginLimiter(s.nowFunc, s.maxLoginFailures, s.loginCooldowns)
	s.bootstrapLimiter = newLoginLimiter(s.nowFunc, s.maxLoginFailures, s.loginCooldowns)
	if s.pairCodes == nil {
		s.pairCodes = NewPairCodeManager(WithPairClock(s.nowFunc))
	}
	return s
}

// TokenService returns the underlying TokenService (for route mounting).
func (s *Service) TokenService() *TokenService { return s.tokens }

// PairCodes returns the pairing code manager.
func (s *Service) PairCodes() *PairCodeManager { return s.pairCodes }

// Repository returns the underlying repository.
func (s *Service) Repository() Repository { return s.repo }

func (s *Service) now() time.Time { return s.nowFunc() }

func (s *Service) nowMs() int64 { return s.nowFunc().UnixMilli() }

func (s *Service) markBootstrapClosed() {
	s.mu.Lock()
	s.bootstrapClosed = true
	s.mu.Unlock()
}

func (s *Service) isBootstrapClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.bootstrapClosed
}

func (s *Service) bootstrapDataDir() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dataDir
}

// EnsureBootstrap generates <dataDir>/bootstrap_token (an XXXX-XXXX short code,
// 40 bits of entropy, mode 0600) only when the users table is empty and the
// file does not already exist. It returns true when a new token file was
// created. The caller should print the code/path only to the local terminal
// startup card (never to logs).
func (s *Service) EnsureBootstrap(ctx context.Context, dataDir string) (bool, error) {
	dataDir = strings.TrimSpace(dataDir)
	if dataDir == "" {
		return false, invalidInput("DATA_DIR_REQUIRED", "data_dir is required")
	}
	s.mu.Lock()
	s.dataDir = dataDir
	s.mu.Unlock()

	count, err := s.repo.CountUsers(ctx)
	if err != nil {
		return false, err
	}
	if count > 0 {
		return false, nil
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return false, fmt.Errorf("auth: create data dir: %w", err)
	}
	tokenPath := filepath.Join(dataDir, BootstrapTokenFilename)
	if _, err := os.Stat(tokenPath); err == nil {
		return false, nil
	} else if !os.IsNotExist(err) {
		return false, err
	}
	token, err := GenerateBootstrapCode()
	if err != nil {
		return false, err
	}
	f, err := os.OpenFile(tokenPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		if os.IsExist(err) {
			return false, nil
		}
		return false, fmt.Errorf("auth: create bootstrap token: %w", err)
	}
	if _, err := f.WriteString(token); err != nil {
		_ = f.Close()
		_ = os.Remove(tokenPath)
		return false, fmt.Errorf("auth: write bootstrap token: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tokenPath)
		return false, fmt.Errorf("auth: close bootstrap token: %w", err)
	}
	if err := os.Chmod(tokenPath, 0o600); err != nil {
		return false, fmt.Errorf("auth: chmod bootstrap token: %w", err)
	}
	return true, nil
}

// BootstrapStatus reports whether the first-admin bootstrap is still needed
// (users table empty and bootstrap not yet closed).
func (s *Service) BootstrapStatus(ctx context.Context) (bool, error) {
	count, err := s.repo.CountUsers(ctx)
	if err != nil {
		return false, err
	}
	if count > 0 || s.isBootstrapClosed() {
		return false, nil
	}
	return true, nil
}

const bootstrapLimiterKey = "bootstrap"

// Bootstrap creates the first admin account using the one-time bootstrap
// token. On success the token file is removed immediately and the bootstrap
// route is permanently closed (subsequent calls return ErrBootstrapClosed).
// Invalid token attempts are throttled with a progressive cooldown.
func (s *Service) Bootstrap(ctx context.Context, token, username, password, deviceName string) (AuthSession, error) {
	if s.isBootstrapClosed() {
		return AuthSession{}, ErrBootstrapClosed
	}
	count, err := s.repo.CountUsers(ctx)
	if err != nil {
		return AuthSession{}, err
	}
	if count > 0 {
		s.markBootstrapClosed()
		return AuthSession{}, ErrBootstrapClosed
	}
	if wait, blocked := s.bootstrapLimiter.check(bootstrapLimiterKey); blocked {
		return AuthSession{}, &BootstrapRateLimitedError{RetryAfter: wait}
	}
	username, err = normalizeUsername(username)
	if err != nil {
		return AuthSession{}, err
	}
	if err := validatePassword(password); err != nil {
		return AuthSession{}, err
	}
	dataDir := s.bootstrapDataDir()
	if dataDir == "" {
		return AuthSession{}, ErrBootstrapClosed
	}
	tokenPath := filepath.Join(dataDir, BootstrapTokenFilename)
	raw, err := os.ReadFile(tokenPath)
	if err != nil {
		if os.IsNotExist(err) {
			return AuthSession{}, ErrBootstrapClosed
		}
		return AuthSession{}, fmt.Errorf("auth: read bootstrap token: %w", err)
	}
	if !bootstrapTokenMatches(string(raw), token) {
		s.bootstrapLimiter.recordFailure(bootstrapLimiterKey)
		return AuthSession{}, ErrBootstrapTokenInvalid
	}
	hash, err := HashPassword(password, s.passwordParams)
	if err != nil {
		return AuthSession{}, err
	}
	nowMs := s.nowMs()
	user := &User{
		UserID:       ulid.Make().String(),
		Username:     username,
		PasswordHash: hash,
		SystemRole:   tenancy.SystemRoleAdmin,
		Disabled:     false,
		CreatedAtMs:  nowMs,
		UpdatedAtMs:  nowMs,
	}
	if err := s.repo.BootstrapCreateAdmin(ctx, user); err != nil {
		if errors.Is(err, ErrBootstrapClosed) {
			s.markBootstrapClosed()
			return AuthSession{}, ErrBootstrapClosed
		}
		return AuthSession{}, err
	}
	s.markBootstrapClosed()
	s.bootstrapLimiter.reset(bootstrapLimiterKey)
	if err := os.Remove(tokenPath); err != nil && !os.IsNotExist(err) {
		return AuthSession{}, fmt.Errorf("auth: remove bootstrap token: %w", err)
	}
	return s.issueSession(ctx, user, deviceName)
}

// Login authenticates username/password with per-username progressive rate
// limiting. Unknown usernames run a dummy Argon2id verification so the
// response time does not reveal account existence, and return the same
// ErrInvalidCredentials as a wrong password.
func (s *Service) Login(ctx context.Context, username, password, deviceName, clientIP string) (AuthSession, error) {
	username = strings.TrimSpace(username)
	if username == "" || password == "" {
		return AuthSession{}, invalidInput("CREDENTIALS_REQUIRED", "username and password are required")
	}
	if len(password) > MaxPasswordLen {
		return AuthSession{}, invalidInput("PASSWORD_TOO_LONG", "password is too long")
	}
	// Rate limiting is scoped to the username only (never the client IP) so
	// shared-NAT users are not punished for someone else's failures.
	_ = clientIP
	key := limiterKey(username)
	if wait, blocked := s.limiter.check(key); blocked {
		return AuthSession{}, &TooManyAttemptsError{RetryAfter: wait}
	}
	user, err := s.repo.GetUserByUsername(ctx, username)
	if err != nil {
		return AuthSession{}, err
	}
	if user == nil {
		if s.dummyHash != "" {
			_, _ = VerifyPassword(password, s.dummyHash)
		}
		s.limiter.recordFailure(key)
		return AuthSession{}, ErrInvalidCredentials
	}
	ok, verifyErr := VerifyPassword(password, user.PasswordHash)
	if verifyErr != nil || !ok || user.Disabled {
		s.limiter.recordFailure(key)
		return AuthSession{}, ErrInvalidCredentials
	}
	s.limiter.reset(key)
	return s.issueSession(ctx, user, deviceName)
}

// Refresh rotates an opaque refresh token and returns a fresh session.
// Replaying a token that was rotated within the refresh grace window
// (DefaultRefreshGraceWindow) returns the identical session idempotently, so a
// lost refresh response on a flaky network does not log the user out of every
// device. Replaying an older rotated token (outside the window, or after
// logout / password change / disable / global revocation) triggers reuse
// detection: every refresh token of that user is revoked and ErrRefreshReuse
// is returned.
func (s *Service) Refresh(ctx context.Context, refreshTokenPlain string) (AuthSession, error) {
	refreshTokenPlain = strings.TrimSpace(refreshTokenPlain)
	if refreshTokenPlain == "" {
		return AuthSession{}, ErrRefreshInvalid
	}
	oldHash := HashToken(refreshTokenPlain)
	oldRec, err := s.repo.GetRefreshTokenByHash(ctx, oldHash)
	if err != nil {
		return AuthSession{}, err
	}
	if oldRec == nil {
		return AuthSession{}, ErrRefreshInvalid
	}
	user, err := s.repo.GetUserByID(ctx, oldRec.UserID)
	if err != nil {
		return AuthSession{}, err
	}
	if user == nil || user.Disabled {
		return AuthSession{}, ErrRefreshInvalid
	}
	var ownerCh chan struct{}
	if sess, hit, oCh, waitCh := s.beginRefreshGrace(oldHash, user.UserID, s.now()); hit {
		return sess, nil
	} else if waitCh != nil {
		s.waitRefreshGrace(ctx, waitCh)
		if sess, ok := s.lookupRefreshGrace(oldHash, user.UserID, s.now()); ok {
			return sess, nil
		}
	} else if oCh != nil {
		ownerCh = oCh
		defer s.endRefreshGrace(oldHash, ownerCh)
	}
	now := s.now()
	nowMs := now.UnixMilli()
	newPlain, err := GenerateOpaqueToken(32)
	if err != nil {
		return AuthSession{}, err
	}
	newRec := &RefreshTokenRecord{
		TokenHash:   HashToken(newPlain),
		UserID:      user.UserID,
		DeviceName:  oldRec.DeviceName,
		ExpiresAtMs: now.Add(s.tokens.RefreshTTL).UnixMilli(),
		CreatedAtMs: nowMs,
	}
	outcome, _, err := s.repo.RotateRefreshToken(ctx, oldHash, newRec, nowMs)
	if err != nil {
		return AuthSession{}, err
	}
	switch outcome {
	case RotateOK:
		sess, buildErr := s.buildSession(user, newPlain, newRec)
		if buildErr != nil {
			return AuthSession{}, buildErr
		}
		s.publishRefreshGrace(oldHash, user.UserID, newRec.TokenHash, sess, now, ownerCh)
		return sess, nil
	case RotateReuseDetected:
		if sess, ok := s.lookupRefreshGrace(oldHash, user.UserID, s.now()); ok {
			return sess, nil
		}
		if revokeErr := s.repo.RevokeAllUserRefreshTokens(ctx, oldRec.UserID, nowMs); revokeErr != nil {
			return AuthSession{}, revokeErr
		}
		s.purgeRefreshGraceForUser(oldRec.UserID)
		return AuthSession{}, ErrRefreshReuse
	case RotateExpired:
		return AuthSession{}, ErrRefreshExpired
	case RotateRevoked:
		return AuthSession{}, ErrRefreshRevoked
	default:
		return AuthSession{}, ErrRefreshInvalid
	}
}

// Logout revokes the given refresh token. It is idempotent: unknown or empty
// tokens succeed. It only touches server-side refresh state; clients must
// keep local drafts intact on logout/refresh failure.
func (s *Service) Logout(ctx context.Context, refreshTokenPlain string) error {
	refreshTokenPlain = strings.TrimSpace(refreshTokenPlain)
	if refreshTokenPlain == "" {
		return nil
	}
	tokenHash := HashToken(refreshTokenPlain)
	err := s.repo.RevokeRefreshToken(ctx, tokenHash, s.nowMs())
	s.purgeRefreshGraceForToken(tokenHash)
	return err
}

// RevokeAllSessions revokes every refresh token of a user.
func (s *Service) RevokeAllSessions(ctx context.Context, userID string) error {
	if userID == "" {
		return nil
	}
	err := s.repo.RevokeAllUserRefreshTokens(ctx, userID, s.nowMs())
	s.purgeRefreshGraceForUser(userID)
	return err
}

// ChangePassword verifies the old password, stores the new Argon2id hash and
// revokes every existing refresh token of the user (forcing other devices to
// log in again).
func (s *Service) ChangePassword(ctx context.Context, userID, oldPassword, newPassword string) error {
	if userID == "" {
		return ErrUnauthorized
	}
	if err := validatePassword(newPassword); err != nil {
		return err
	}
	if oldPassword == "" || len(oldPassword) > MaxPasswordLen {
		return ErrOldPasswordMismatch
	}
	user, err := s.repo.GetUserByID(ctx, userID)
	if err != nil {
		return err
	}
	if user == nil {
		return ErrUnauthorized
	}
	ok, verifyErr := VerifyPassword(oldPassword, user.PasswordHash)
	if verifyErr != nil || !ok {
		return ErrOldPasswordMismatch
	}
	hash, err := HashPassword(newPassword, s.passwordParams)
	if err != nil {
		return err
	}
	nowMs := s.nowMs()
	if err := s.repo.UpdateUserPassword(ctx, userID, hash, nowMs); err != nil {
		return err
	}
	err = s.repo.RevokeAllUserRefreshTokens(ctx, userID, nowMs)
	s.purgeRefreshGraceForUser(userID)
	return err
}

// CreateInvite creates an invite code for actor (must be system admin).
// plainCode is 128-bit random base64url; only its SHA-256 is stored. The
// returned inviteURL is the one-time deep link (kimiapp://invite?...).
func (s *Service) CreateInvite(ctx context.Context, actor tenancy.Principal, systemRole, projectGrantsJSON string, maxUses int, ttl time.Duration) (*InviteRecord, string, string, error) {
	if !actor.IsAdmin() {
		return nil, "", "", ErrForbidden
	}
	role := strings.TrimSpace(systemRole)
	if role == "" {
		role = string(tenancy.SystemRoleMember)
	}
	if role != string(tenancy.SystemRoleAdmin) && role != string(tenancy.SystemRoleMember) {
		return nil, "", "", invalidInput("INVALID_SYSTEM_ROLE", "system_role must be admin or member")
	}
	grantsRaw := strings.TrimSpace(projectGrantsJSON)
	if grantsRaw == "" {
		grantsRaw = "[]"
	}
	grants, err := ParseProjectGrants(grantsRaw)
	if err != nil {
		return nil, "", "", invalidInput("INVALID_PROJECT_GRANTS", "project_grants is invalid")
	}
	canonicalGrants, err := json.Marshal(grants)
	if err != nil {
		return nil, "", "", invalidInput("INVALID_PROJECT_GRANTS", "project_grants is invalid")
	}
	if maxUses <= 0 {
		maxUses = 1
	}
	if ttl <= 0 {
		ttl = DefaultInviteTTL
	}
	plainCode, err := GenerateOpaqueToken(16)
	if err != nil {
		return nil, "", "", err
	}
	now := s.now()
	nowMs := now.UnixMilli()
	inv := &InviteRecord{
		ID:                ulid.Make().String(),
		CodeHash:          HashToken(plainCode),
		SystemRole:        role,
		ProjectGrantsJSON: string(canonicalGrants),
		MaxUses:           maxUses,
		UsedCount:         0,
		ExpiresAtMs:       now.Add(ttl).UnixMilli(),
		CreatedBy:         actor.UserID,
		CreatedAtMs:       nowMs,
	}
	if err := s.repo.CreateInvite(ctx, inv); err != nil {
		return nil, "", "", err
	}
	return inv, plainCode, BuildInviteURL(s.inviteBaseURL, plainCode), nil
}

// ListInvites lists invites newest first.
func (s *Service) ListInvites(ctx context.Context, limit, offset int) ([]*InviteRecord, error) {
	return s.repo.ListInvites(ctx, limit, offset)
}

// RevokeInvite revokes an invite by id (idempotent).
func (s *Service) RevokeInvite(ctx context.Context, id string) error {
	if strings.TrimSpace(id) == "" {
		return invalidInput("INVITE_ID_REQUIRED", "invite_id is required")
	}
	return s.repo.RevokeInvite(ctx, id, s.nowMs())
}

// RegisterWithInvite consumes an invite atomically, creates the user with
// the invite's system role and project grants, and returns a login session.
func (s *Service) RegisterWithInvite(ctx context.Context, inviteCode, username, password, deviceName string) (AuthSession, error) {
	inviteCode = strings.TrimSpace(inviteCode)
	if inviteCode == "" {
		return AuthSession{}, invalidInput("INVITE_CODE_REQUIRED", "invite_code is required")
	}
	username, err := normalizeUsername(username)
	if err != nil {
		return AuthSession{}, err
	}
	if err := validatePassword(password); err != nil {
		return AuthSession{}, err
	}
	hash, err := HashPassword(password, s.passwordParams)
	if err != nil {
		return AuthSession{}, err
	}
	nowMs := s.nowMs()
	user := &User{
		UserID:       ulid.Make().String(),
		Username:     username,
		PasswordHash: hash,
		SystemRole:   tenancy.SystemRoleMember,
		Disabled:     false,
		CreatedAtMs:  nowMs,
		UpdatedAtMs:  nowMs,
	}
	if err := s.repo.ConsumeInviteAndCreateUser(ctx, HashToken(inviteCode), user, nowMs); err != nil {
		return AuthSession{}, err
	}
	return s.issueSession(ctx, user, deviceName)
}

// GetUser fetches a user by id (nil, nil when absent).
func (s *Service) GetUser(ctx context.Context, userID string) (*User, error) {
	return s.repo.GetUserByID(ctx, userID)
}

func (s *Service) issueSession(ctx context.Context, user *User, deviceName string) (AuthSession, error) {
	now := s.now()
	nowMs := now.UnixMilli()
	plain, err := GenerateOpaqueToken(32)
	if err != nil {
		return AuthSession{}, err
	}
	rec := &RefreshTokenRecord{
		TokenHash:   HashToken(plain),
		UserID:      user.UserID,
		DeviceName:  deviceName,
		ExpiresAtMs: now.Add(s.tokens.RefreshTTL).UnixMilli(),
		CreatedAtMs: nowMs,
	}
	if err := s.repo.CreateRefreshToken(ctx, rec); err != nil {
		return AuthSession{}, err
	}
	return s.buildSession(user, plain, rec)
}

func (s *Service) buildSession(user *User, refreshPlain string, rec *RefreshTokenRecord) (AuthSession, error) {
	accessToken, accessExp, err := s.tokens.IssueAccessToken(user.UserID, user.SystemRole)
	if err != nil {
		return AuthSession{}, err
	}
	return AuthSession{
		AccessToken:             accessToken,
		AccessTokenExpiresAtMs:  accessExp.UnixMilli(),
		ExpiresIn:               int64(s.tokens.AccessTTL / time.Second),
		RefreshToken:            refreshPlain,
		RefreshTokenExpiresAtMs: rec.ExpiresAtMs,
		TokenType:               "Bearer",
		User:                    summarizeUser(user),
	}, nil
}

func normalizeUsername(raw string) (string, error) {
	u := strings.TrimSpace(raw)
	if u == "" {
		return "", invalidInput("USERNAME_REQUIRED", "username is required")
	}
	if len(u) > MaxUsernameLen {
		return "", invalidInput("USERNAME_TOO_LONG", "username is too long")
	}
	for _, r := range u {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return "", invalidInput("USERNAME_INVALID", "username contains invalid characters")
		}
	}
	return u, nil
}

func validatePassword(pw string) error {
	if len(pw) < MinPasswordLen {
		return ErrWeakPassword
	}
	if len(pw) > MaxPasswordLen {
		return invalidInput("PASSWORD_TOO_LONG", "password is too long")
	}
	return nil
}
