package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

type apiResp struct {
	Status    int
	Header    http.Header
	Raw       []byte
	Code      int    `json:"code"`
	Msg       string `json:"msg"`
	RequestID string `json:"request_id"`
	Data      json.RawMessage
	Details   map[string]any
}

type handlerEnv struct {
	t       *testing.T
	svc     *Service
	clock   *fakeClock
	repo    *MemRepository
	handler http.Handler
	server  *httptest.Server
	dataDir string
}

func newHandlerEnv(t *testing.T, opts ...ServiceOption) *handlerEnv {
	t.Helper()
	svc, clock, repo := newTestService(t, opts...)
	h := NewHandler(svc)
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return &handlerEnv{t: t, svc: svc, clock: clock, repo: repo, handler: h, server: srv, dataDir: t.TempDir()}
}

func parseAPIResp(t *testing.T, status int, header http.Header, raw []byte) apiResp {
	t.Helper()
	var env struct {
		Code      int             `json:"code"`
		Msg       string          `json:"msg"`
		RequestID string          `json:"request_id"`
		Data      json.RawMessage `json:"data"`
		Details   map[string]any  `json:"details"`
	}
	require.NoError(t, json.Unmarshal(raw, &env), "response not JSON: %s", string(raw))
	return apiResp{
		Status: status, Header: header, Raw: raw,
		Code: env.Code, Msg: env.Msg, RequestID: env.RequestID,
		Data: env.Data, Details: env.Details,
	}
}

func (e *handlerEnv) do(method, path string, body any, headers map[string]string) apiResp {
	e.t.Helper()
	var bodyBytes []byte
	switch b := body.(type) {
	case nil:
	case []byte:
		bodyBytes = b
	case string:
		bodyBytes = []byte(b)
	default:
		var err error
		bodyBytes, err = json.Marshal(b)
		require.NoError(e.t, err)
	}
	req, err := http.NewRequest(method, e.server.URL+path, bytes.NewReader(bodyBytes))
	require.NoError(e.t, err)
	if bodyBytes != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := e.server.Client().Do(req)
	require.NoError(e.t, err)
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	require.NoError(e.t, err)
	return parseAPIResp(e.t, resp.StatusCode, resp.Header, raw)
}

func (e *handlerEnv) doDirect(method, path, remoteAddr string, body any) apiResp {
	e.t.Helper()
	var bodyBytes []byte
	switch b := body.(type) {
	case nil:
	case string:
		bodyBytes = []byte(b)
	default:
		var err error
		bodyBytes, err = json.Marshal(b)
		require.NoError(e.t, err)
	}
	req := httptest.NewRequest(method, path, bytes.NewReader(bodyBytes))
	req.RemoteAddr = remoteAddr
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	e.handler.ServeHTTP(rec, req)
	return parseAPIResp(e.t, rec.Code, rec.Header(), rec.Body.Bytes())
}

func (e *handlerEnv) bootstrapAdminHTTP(username, password string) AuthSession {
	e.t.Helper()
	created, err := e.svc.EnsureBootstrap(context.Background(), e.dataDir)
	require.NoError(e.t, err)
	require.True(e.t, created)
	raw, err := os.ReadFile(filepath.Join(e.dataDir, BootstrapTokenFilename))
	require.NoError(e.t, err)
	token := strings.TrimSpace(string(raw))
	resp := e.do("POST", "/api/v1/auth/bootstrap", map[string]any{
		"token": token, "username": username, "password": password, "device_name": "bootstrap-device",
	}, nil)
	require.Equal(e.t, http.StatusOK, resp.Status, string(resp.Raw))
	require.Equal(e.t, 0, resp.Code)
	var sess AuthSession
	require.NoError(e.t, json.Unmarshal(resp.Data, &sess))
	return sess
}

func (e *handlerEnv) loginHTTP(username, password string) apiResp {
	e.t.Helper()
	return e.do("POST", "/api/v1/auth/login", map[string]any{
		"username": username, "password": password, "device_name": "test-device",
	}, nil)
}

func decodeSession(t *testing.T, resp apiResp) AuthSession {
	t.Helper()
	var sess AuthSession
	require.NoError(t, json.Unmarshal(resp.Data, &sess))
	return sess
}

func authHeader(token string) map[string]string {
	return map[string]string{"Authorization": "Bearer " + token}
}

func TestHTTPBootstrapLifecycleAndSecurity(t *testing.T) {
	env := newHandlerEnv(t)
	ctx := context.Background()
	created, err := env.svc.EnsureBootstrap(ctx, env.dataDir)
	require.NoError(t, err)
	require.True(t, created)
	tokenPath := filepath.Join(env.dataDir, BootstrapTokenFilename)
	raw, err := os.ReadFile(tokenPath)
	require.NoError(t, err)
	token := strings.TrimSpace(string(raw))

	// Wrong token -> 401 code 40101, no secret leaked in response.
	bad := env.do("POST", "/api/v1/auth/bootstrap", map[string]any{
		"token": "wrong-token", "username": "admin", "password": "admin-password",
	}, map[string]string{"X-Request-ID": "bootstrap-req-1"})
	require.Equal(t, http.StatusUnauthorized, bad.Status)
	require.Equal(t, CodeInvalidCredentials, bad.Code)
	require.Equal(t, "bootstrap-req-1", bad.RequestID)
	require.Equal(t, "bootstrap-req-1", bad.Header.Get("X-Request-ID"))
	require.NotContains(t, string(bad.Raw), "admin-password")
	require.NotContains(t, string(bad.Raw), "wrong-token")

	// Correct token -> 200 envelope with session fields.
	resp := env.do("POST", "/api/v1/auth/bootstrap", map[string]any{
		"token": token, "username": "admin", "password": "admin-password", "device_name": "device-1",
	}, nil)
	require.Equal(t, http.StatusOK, resp.Status, string(resp.Raw))
	require.Equal(t, 0, resp.Code)
	require.Equal(t, "ok", resp.Msg)
	require.NotEmpty(t, resp.RequestID)
	require.Equal(t, "application/json; charset=utf-8", resp.Header.Get("Content-Type"))
	var dataMap map[string]any
	require.NoError(t, json.Unmarshal(resp.Data, &dataMap))
	for _, key := range []string{"access_token", "refresh_token", "expires_in", "token_type", "user"} {
		require.Contains(t, dataMap, key)
	}
	sess := decodeSession(t, resp)
	require.Equal(t, "Bearer", sess.TokenType)
	require.Equal(t, int64(15*60), sess.ExpiresIn)
	require.Equal(t, "admin", sess.User.SystemRole)
	require.Equal(t, "admin", sess.User.Username)
	require.Greater(t, sess.AccessTokenExpiresAtMs, int64(0))
	require.Greater(t, sess.RefreshTokenExpiresAtMs, sess.AccessTokenExpiresAtMs)

	// Token file removed; second bootstrap is 404 (closed forever).
	_, statErr := os.Stat(tokenPath)
	require.True(t, os.IsNotExist(statErr))
	again := env.do("POST", "/api/v1/auth/bootstrap", map[string]any{
		"token": token, "username": "admin2", "password": "admin-password",
	}, nil)
	require.Equal(t, http.StatusNotFound, again.Status)
	require.Equal(t, CodeBootstrapClosed, again.Code)

	// Admin can log in over HTTP.
	login := env.loginHTTP("admin", "admin-password")
	require.Equal(t, http.StatusOK, login.Status)
	require.Equal(t, 0, login.Code)
	require.Equal(t, sess.User.UserID, decodeSession(t, login).User.UserID)
}

func TestHTTPBootstrapStatusPublic(t *testing.T) {
	env := newHandlerEnv(t)

	before := env.do("GET", "/api/v1/auth/bootstrap-status", nil, nil)
	require.Equal(t, http.StatusOK, before.Status, string(before.Raw))
	require.Equal(t, 0, before.Code)
	require.Equal(t, "ok", before.Msg)
	var status struct {
		NeedsBootstrap bool `json:"needs_bootstrap"`
	}
	require.NoError(t, json.Unmarshal(before.Data, &status))
	require.True(t, status.NeedsBootstrap)

	_ = env.bootstrapAdminHTTP("admin", "admin-password")

	after := env.do("GET", "/api/v1/auth/bootstrap-status", nil, nil)
	require.Equal(t, http.StatusOK, after.Status)
	require.NoError(t, json.Unmarshal(after.Data, &status))
	require.False(t, status.NeedsBootstrap)
}

func TestHTTPBootstrapAcceptsNormalizedCode(t *testing.T) {
	env := newHandlerEnv(t)
	ctx := context.Background()
	created, err := env.svc.EnsureBootstrap(ctx, env.dataDir)
	require.NoError(t, err)
	require.True(t, created)
	raw, err := os.ReadFile(filepath.Join(env.dataDir, BootstrapTokenFilename))
	require.NoError(t, err)
	normalized := strings.ReplaceAll(strings.ToLower(strings.TrimSpace(string(raw))), "-", "")

	resp := env.do("POST", "/api/v1/auth/bootstrap", map[string]any{
		"token": normalized, "username": "admin", "password": "admin-password",
	}, nil)
	require.Equal(t, http.StatusOK, resp.Status, string(resp.Raw))
	require.Equal(t, 0, resp.Code)
}

func TestHTTPBootstrapFailureRateLimited(t *testing.T) {
	env := newHandlerEnv(t)
	ctx := context.Background()
	_, err := env.svc.EnsureBootstrap(ctx, env.dataDir)
	require.NoError(t, err)
	raw, err := os.ReadFile(filepath.Join(env.dataDir, BootstrapTokenFilename))
	require.NoError(t, err)
	token := strings.TrimSpace(string(raw))

	for i := 0; i < 5; i++ {
		bad := env.do("POST", "/api/v1/auth/bootstrap", map[string]any{
			"token": "WRNG-CODE", "username": "admin", "password": "admin-password",
		}, nil)
		require.Equal(t, http.StatusUnauthorized, bad.Status)
		require.Equal(t, CodeInvalidCredentials, bad.Code)
	}
	limited := env.do("POST", "/api/v1/auth/bootstrap", map[string]any{
		"token": token, "username": "admin", "password": "admin-password",
	}, nil)
	require.Equal(t, http.StatusTooManyRequests, limited.Status)
	require.Equal(t, CodeRateLimited, limited.Code)
	require.Equal(t, "BOOTSTRAP_RATE_LIMITED", limited.Details["reason"])
	require.NotEmpty(t, limited.Header.Get("Retry-After"))
	require.NotContains(t, string(limited.Raw), token)

	env.clock.Advance(7 * time.Second)
	ok := env.do("POST", "/api/v1/auth/bootstrap", map[string]any{
		"token": token, "username": "admin", "password": "admin-password",
	}, nil)
	require.Equal(t, http.StatusOK, ok.Status, string(ok.Raw))
}

func TestHTTPBootstrapBadPasswordDoesNotLeak(t *testing.T) {
	env := newHandlerEnv(t)
	ctx := context.Background()
	_, err := env.svc.EnsureBootstrap(ctx, env.dataDir)
	require.NoError(t, err)
	raw, err := os.ReadFile(filepath.Join(env.dataDir, BootstrapTokenFilename))
	require.NoError(t, err)
	token := strings.TrimSpace(string(raw))

	// Weak password rejected with 400; token file remains usable.
	resp := env.do("POST", "/api/v1/auth/bootstrap", map[string]any{
		"token": token, "username": "admin", "password": "short",
	}, nil)
	require.Equal(t, http.StatusBadRequest, resp.Status)
	require.Equal(t, CodeValidationFailed, resp.Code)
	require.NotContains(t, string(resp.Raw), "short\"")
	_, statErr := os.Stat(filepath.Join(env.dataDir, BootstrapTokenFilename))
	require.NoError(t, statErr)
}

func TestHTTPMeAndMiddleware(t *testing.T) {
	env := newHandlerEnv(t)
	sess := env.bootstrapAdminHTTP("admin", "admin-password")

	// No Authorization header.
	noAuth := env.do("GET", "/api/v1/auth/me", nil, nil)
	require.Equal(t, http.StatusUnauthorized, noAuth.Status)
	require.Equal(t, CodeInvalidCredentials, noAuth.Code)
	require.Equal(t, "unauthorized", noAuth.Msg)
	require.NotEmpty(t, noAuth.RequestID)

	// Wrong scheme and garbage tokens.
	for name, hdr := range map[string]map[string]string{
		"wrong-scheme": {"Authorization": "Token " + sess.AccessToken},
		"garbage":      {"Authorization": "Bearer not-a-jwt"},
		"empty-bearer": {"Authorization": "Bearer "},
	} {
		t.Run(name, func(t *testing.T) {
			resp := env.do("GET", "/api/v1/auth/me", nil, hdr)
			require.Equal(t, http.StatusUnauthorized, resp.Status)
			require.Equal(t, CodeInvalidCredentials, resp.Code)
		})
	}

	// Tampered signature rejected.
	parts := strings.Split(sess.AccessToken, ".")
	sig := []byte(parts[2])
	if sig[0] == 'A' {
		sig[0] = 'B'
	} else {
		sig[0] = 'A'
	}
	tampered := env.do("GET", "/api/v1/auth/me", nil, authHeader(parts[0]+"."+parts[1]+"."+string(sig)))
	require.Equal(t, http.StatusUnauthorized, tampered.Status)
	require.Equal(t, CodeInvalidCredentials, tampered.Code)

	// Valid token -> user profile.
	me := env.do("GET", "/api/v1/auth/me", nil, authHeader(sess.AccessToken))
	require.Equal(t, http.StatusOK, me.Status, string(me.Raw))
	require.Equal(t, 0, me.Code)
	var profile map[string]any
	require.NoError(t, json.Unmarshal(me.Data, &profile))
	require.Equal(t, sess.User.UserID, profile["user_id"])
	require.Equal(t, "admin", profile["username"])
	require.Equal(t, "admin", profile["system_role"])

	// Expired access token -> 401.
	env.clock.Advance(16 * time.Minute)
	expired := env.do("GET", "/api/v1/auth/me", nil, authHeader(sess.AccessToken))
	require.Equal(t, http.StatusUnauthorized, expired.Status)
	require.Equal(t, CodeInvalidCredentials, expired.Code)

	// Disabled user with a still-valid token -> 401.
	env2 := newHandlerEnv(t)
	sess2 := env2.bootstrapAdminHTTP("admin", "admin-password")
	env2.repo.mu.Lock()
	env2.repo.usersByID[sess2.User.UserID].Disabled = true
	env2.repo.mu.Unlock()
	disabled := env2.do("GET", "/api/v1/auth/me", nil, authHeader(sess2.AccessToken))
	require.Equal(t, http.StatusUnauthorized, disabled.Status)
	require.Equal(t, CodeInvalidCredentials, disabled.Code)
}

func TestMiddlewareInjectsPrincipal(t *testing.T) {
	clock := newFakeClock(time.UnixMilli(1_700_000_000_000))
	tokens, err := NewTokenService(testSecret, WithTokenClock(clock.Now))
	require.NoError(t, err)
	token, _, err := tokens.IssueAccessToken("user-77", tenancy.SystemRoleAdmin)
	require.NoError(t, err)

	var gotPrincipal tenancy.Principal
	var gotOK bool
	probe := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPrincipal, gotOK = UserFromContext(r.Context())
		w.WriteHeader(http.StatusOK)
	})
	mw := RequireAuth(tokens)(probe)

	req := httptest.NewRequest(http.MethodGet, "/protected", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	mw.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code)
	require.True(t, gotOK)
	require.Equal(t, "user-77", gotPrincipal.UserID)
	require.Equal(t, tenancy.SystemRoleAdmin, gotPrincipal.SystemRole)
	require.True(t, gotPrincipal.IsAdmin())

	// Missing token -> 401 envelope.
	rec2 := httptest.NewRecorder()
	mw.ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, "/protected", nil))
	require.Equal(t, http.StatusUnauthorized, rec2.Code)
	var env struct {
		Code      int    `json:"code"`
		Msg       string `json:"msg"`
		RequestID string `json:"request_id"`
	}
	require.NoError(t, json.Unmarshal(rec2.Body.Bytes(), &env))
	require.Equal(t, CodeInvalidCredentials, env.Code)
	require.Equal(t, "unauthorized", env.Msg)
	require.NotEmpty(t, env.RequestID)

	// Direct context helpers.
	p, ok := UserFromContext(context.Background())
	require.False(t, ok)
	require.Equal(t, tenancy.Principal{}, p)
	ctx := WithPrincipal(context.Background(), tenancy.Principal{UserID: "u", SystemRole: tenancy.SystemRoleMember})
	p, ok = UserFromContext(ctx)
	require.True(t, ok)
	require.Equal(t, "u", p.UserID)
}

func TestHTTPLoginFailuresAndRateLimit(t *testing.T) {
	env := newHandlerEnv(t)
	_ = env.bootstrapAdminHTTP("admin", "admin-password")

	// Wrong password and unknown user return identical code/msg.
	wrong := env.loginHTTP("admin", "wrong-password")
	unknown := env.loginHTTP("ghost", "wrong-password")
	require.Equal(t, http.StatusUnauthorized, wrong.Status)
	require.Equal(t, CodeInvalidCredentials, wrong.Code)
	require.Equal(t, wrong.Status, unknown.Status)
	require.Equal(t, wrong.Code, unknown.Code)
	require.Equal(t, wrong.Msg, unknown.Msg)
	require.NotContains(t, string(wrong.Raw), "wrong-password")

	// Four more failures (total 5) trigger cooldown.
	for i := 0; i < 4; i++ {
		r := env.loginHTTP("admin", "wrong-password")
		require.Equal(t, http.StatusUnauthorized, r.Status)
		require.Equal(t, CodeInvalidCredentials, r.Code)
	}
	limited := env.loginHTTP("admin", "admin-password")
	require.Equal(t, http.StatusTooManyRequests, limited.Status)
	require.Equal(t, CodeRateLimited, limited.Code)
	require.NotEqual(t, 42901, limited.Code, "must not reuse upstream 42901 ban code")
	require.Equal(t, "LOGIN_RATE_LIMITED", limited.Details["reason"])
	retryHeader := limited.Header.Get("Retry-After")
	require.NotEmpty(t, retryHeader)
	retrySec, err := strconv.Atoi(retryHeader)
	require.NoError(t, err)
	require.GreaterOrEqual(t, retrySec, 1)
	require.LessOrEqual(t, retrySec, 6)

	// Different username from the same IP is not blocked (no shared-IP ban).
	other := env.loginHTTP("someone-else", "whatever-password")
	require.Equal(t, http.StatusUnauthorized, other.Status)
	require.Equal(t, CodeInvalidCredentials, other.Code)
	require.NotEqual(t, CodeRateLimited, other.Code)

	// Same username from a different IP is still blocked (username-scoped).
	diffIP := env.doDirect("POST", "/api/v1/auth/login", "203.0.113.9:44444", map[string]any{
		"username": "admin", "password": "admin-password",
	})
	require.Equal(t, http.StatusTooManyRequests, diffIP.Status)
	require.Equal(t, CodeRateLimited, diffIP.Code)

	// After cooldown expires login succeeds.
	env.clock.Advance(7 * time.Second)
	ok := env.loginHTTP("admin", "admin-password")
	require.Equal(t, http.StatusOK, ok.Status, string(ok.Raw))
	require.Equal(t, 0, ok.Code)
}

func TestHTTPLoginValidation(t *testing.T) {
	env := newHandlerEnv(t)
	_ = env.bootstrapAdminHTTP("admin", "admin-password")

	missing := env.do("POST", "/api/v1/auth/login", map[string]any{"username": "admin"}, nil)
	require.Equal(t, http.StatusBadRequest, missing.Status)
	require.Equal(t, CodeValidationFailed, missing.Code)
	require.Equal(t, "CREDENTIALS_REQUIRED", missing.Details["reason"])

	empty := env.do("POST", "/api/v1/auth/login", map[string]any{"username": "", "password": ""}, nil)
	require.Equal(t, http.StatusBadRequest, empty.Status)
	require.Equal(t, CodeValidationFailed, empty.Code)
}

func TestHTTPRefreshRotationAndReuse(t *testing.T) {
	env := newHandlerEnv(t)
	sess := env.bootstrapAdminHTTP("admin", "admin-password")

	// Normal refresh returns new tokens.
	refreshed := env.do("POST", "/api/v1/auth/refresh", map[string]any{
		"refresh_token": sess.RefreshToken, "device_name": "dev",
	}, nil)
	require.Equal(t, http.StatusOK, refreshed.Status, string(refreshed.Raw))
	require.Equal(t, 0, refreshed.Code)
	sess2 := decodeSession(t, refreshed)
	require.NotEqual(t, sess.RefreshToken, sess2.RefreshToken)
	require.NotEqual(t, sess.AccessToken, sess2.AccessToken)
	require.Equal(t, sess.User.UserID, sess2.User.UserID)
	require.Equal(t, "Bearer", sess2.TokenType)

	// Replaying the old refresh token within the grace window is idempotent:
	// the same rotated session is returned and nothing is revoked.
	replay := env.do("POST", "/api/v1/auth/refresh", map[string]any{"refresh_token": sess.RefreshToken}, nil)
	require.Equal(t, http.StatusOK, replay.Status, string(replay.Raw))
	replaySess := decodeSession(t, replay)
	require.Equal(t, sess2.RefreshToken, replaySess.RefreshToken)
	require.Equal(t, sess2.AccessToken, replaySess.AccessToken)

	// Past the grace window, replaying the old refresh token triggers reuse
	// detection.
	env.clock.Advance(DefaultRefreshGraceWindow + time.Second)
	reuse := env.do("POST", "/api/v1/auth/refresh", map[string]any{"refresh_token": sess.RefreshToken}, nil)
	require.Equal(t, http.StatusUnauthorized, reuse.Status)
	require.Equal(t, CodeInvalidRefreshToken, reuse.Code)
	require.Equal(t, "REFRESH_REUSE_DETECTED", reuse.Details["reason"])
	require.NotContains(t, string(reuse.Raw), sess.RefreshToken)

	// All tokens of the user (including the freshly rotated one) are revoked.
	after := env.do("POST", "/api/v1/auth/refresh", map[string]any{"refresh_token": sess2.RefreshToken}, nil)
	require.Equal(t, http.StatusUnauthorized, after.Status)
	require.Equal(t, CodeInvalidRefreshToken, after.Code)
	require.Equal(t, "REFRESH_REVOKED", after.Details["reason"])

	// Invalid/unknown token.
	invalid := env.do("POST", "/api/v1/auth/refresh", map[string]any{"refresh_token": "nope"}, nil)
	require.Equal(t, http.StatusUnauthorized, invalid.Status)
	require.Equal(t, CodeInvalidRefreshToken, invalid.Code)

	// Expired refresh token.
	env.clock.Advance(DefaultRefreshTTL + time.Hour)
	login := env.loginHTTP("admin", "admin-password")
	require.Equal(t, http.StatusOK, login.Status)
	sess3 := decodeSession(t, login)
	env.clock.Advance(DefaultRefreshTTL + time.Minute)
	expired := env.do("POST", "/api/v1/auth/refresh", map[string]any{"refresh_token": sess3.RefreshToken}, nil)
	require.Equal(t, http.StatusUnauthorized, expired.Status)
	require.Equal(t, CodeInvalidRefreshToken, expired.Code)
}

func TestHTTPLogoutIdempotentAndAllDevices(t *testing.T) {
	env := newHandlerEnv(t)
	sess := env.bootstrapAdminHTTP("admin", "admin-password")

	logout1 := env.do("POST", "/api/v1/auth/logout", map[string]any{"refresh_token": sess.RefreshToken}, nil)
	require.Equal(t, http.StatusOK, logout1.Status)
	require.Equal(t, 0, logout1.Code)

	// Idempotent repeat, empty body and unknown token all succeed.
	require.Equal(t, http.StatusOK, env.do("POST", "/api/v1/auth/logout", map[string]any{"refresh_token": sess.RefreshToken}, nil).Status)
	require.Equal(t, http.StatusOK, env.do("POST", "/api/v1/auth/logout", nil, nil).Status)
	require.Equal(t, http.StatusOK, env.do("POST", "/api/v1/auth/logout", map[string]any{"refresh_token": "unknown"}, nil).Status)

	afterLogout := env.do("POST", "/api/v1/auth/refresh", map[string]any{"refresh_token": sess.RefreshToken}, nil)
	require.Equal(t, http.StatusUnauthorized, afterLogout.Status)
	require.Equal(t, CodeInvalidRefreshToken, afterLogout.Code)
	require.Equal(t, "REFRESH_REVOKED", afterLogout.Details["reason"])

	// all_devices revokes every active session of the bearer user.
	s1 := decodeSession(t, env.loginHTTP("admin", "admin-password"))
	s2 := decodeSession(t, env.loginHTTP("admin", "admin-password"))
	all := env.do("POST", "/api/v1/auth/logout", map[string]any{"all_devices": true}, authHeader(s1.AccessToken))
	require.Equal(t, http.StatusOK, all.Status)
	for _, rt := range []string{s1.RefreshToken, s2.RefreshToken} {
		r := env.do("POST", "/api/v1/auth/refresh", map[string]any{"refresh_token": rt}, nil)
		require.Equal(t, http.StatusUnauthorized, r.Status)
		require.Equal(t, CodeInvalidRefreshToken, r.Code)
	}
}

func TestHTTPInviteAdminFlow(t *testing.T) {
	env := newHandlerEnv(t)
	admin := env.bootstrapAdminHTTP("admin", "admin-password")

	// Create invite with project grants.
	created := env.do("POST", "/api/v1/admin/invites", map[string]any{
		"system_role":    "member",
		"project_grants": []map[string]any{{"workspace_id": "w1", "role": "editor"}},
		"max_uses":       2,
		"expires_in_sec": 3600,
	}, authHeader(admin.AccessToken))
	require.Equal(t, http.StatusOK, created.Status, string(created.Raw))
	require.Equal(t, 0, created.Code)
	var inv struct {
		InviteID      string         `json:"invite_id"`
		Code          string         `json:"code"`
		InviteLink    string         `json:"invite_link"`
		SystemRole    string         `json:"system_role"`
		ProjectGrants []ProjectGrant `json:"project_grants"`
		MaxUses       int            `json:"max_uses"`
		UsedCount     int            `json:"used_count"`
		ExpiresAtMs   int64          `json:"expires_at_ms"`
		CreatedBy     string         `json:"created_by"`
		Revoked       bool           `json:"revoked"`
	}
	require.NoError(t, json.Unmarshal(created.Data, &inv))
	require.NotEmpty(t, inv.InviteID)
	require.NotEmpty(t, inv.Code)
	require.Equal(t, "kimiapp://invite?code="+inv.Code, inv.InviteLink)
	require.Equal(t, "member", inv.SystemRole)
	require.Len(t, inv.ProjectGrants, 1)
	require.Equal(t, "w1", inv.ProjectGrants[0].WorkspaceID)
	require.Equal(t, "editor", inv.ProjectGrants[0].Role)
	require.Equal(t, 2, inv.MaxUses)
	require.Equal(t, 0, inv.UsedCount)
	require.Equal(t, admin.User.UserID, inv.CreatedBy)
	require.False(t, inv.Revoked)
	require.Equal(t, env.clock.Now().Add(time.Hour).UnixMilli(), inv.ExpiresAtMs)

	// Repository stores only the SHA-256 hash.
	storedInvites, err := env.repo.ListInvites(context.Background(), 10, 0)
	require.NoError(t, err)
	require.Len(t, storedInvites, 1)
	require.Equal(t, HashToken(inv.Code), storedInvites[0].CodeHash)

	// List response never exposes plaintext code/link.
	listed := env.do("GET", "/api/v1/admin/invites", nil, authHeader(admin.AccessToken))
	require.Equal(t, http.StatusOK, listed.Status)
	require.Equal(t, 0, listed.Code)
	require.NotContains(t, string(listed.Raw), inv.Code)
	require.NotContains(t, string(listed.Raw), "invite_link")
	var listData struct {
		Invites []map[string]any `json:"invites"`
	}
	require.NoError(t, json.Unmarshal(listed.Data, &listData))
	require.Len(t, listData.Invites, 1)
	_, hasCode := listData.Invites[0]["code"]
	require.False(t, hasCode)

	// Register two users with the same invite (max_uses=2).
	reg1 := env.do("POST", "/api/v1/auth/register", map[string]any{
		"invite_code": inv.Code, "username": "member1", "password": "member-pass1", "device_name": "phone",
	}, nil)
	require.Equal(t, http.StatusOK, reg1.Status, string(reg1.Raw))
	require.Equal(t, 0, reg1.Code)
	member1 := decodeSession(t, reg1)
	require.Equal(t, "member1", member1.User.Username)
	require.Equal(t, "member", member1.User.SystemRole)
	require.Equal(t, "Bearer", member1.TokenType)
	require.NotEmpty(t, member1.AccessToken)
	require.NotEmpty(t, member1.RefreshToken)

	pm, err := env.repo.GetProjectMember(context.Background(), "w1", member1.User.UserID)
	require.NoError(t, err)
	require.NotNil(t, pm)
	require.Equal(t, "editor", pm.Role)

	reg2 := env.do("POST", "/api/v1/auth/register", map[string]any{
		"invite_code": inv.Code, "username": "member2", "password": "member-pass2",
	}, nil)
	require.Equal(t, http.StatusOK, reg2.Status)

	reg3 := env.do("POST", "/api/v1/auth/register", map[string]any{
		"invite_code": inv.Code, "username": "member3", "password": "member-pass3",
	}, nil)
	require.Equal(t, http.StatusForbidden, reg3.Status)
	require.Equal(t, CodeInviteInvalid, reg3.Code)
	require.Equal(t, "INVITE_EXHAUSTED", reg3.Details["reason"])

	// Member is forbidden from admin routes (403 code 42010).
	for name, call := range map[string]func() apiResp{
		"list": func() apiResp {
			return env.do("GET", "/api/v1/admin/invites", nil, authHeader(member1.AccessToken))
		},
		"create": func() apiResp {
			return env.do("POST", "/api/v1/admin/invites", map[string]any{"system_role": "member"}, authHeader(member1.AccessToken))
		},
		"delete": func() apiResp {
			return env.do("DELETE", "/api/v1/admin/invites/"+inv.InviteID, nil, authHeader(member1.AccessToken))
		},
	} {
		t.Run("forbidden-"+name, func(t *testing.T) {
			r := call()
			require.Equal(t, http.StatusForbidden, r.Status, string(r.Raw))
			require.Equal(t, CodeForbiddenAdmin, r.Code)
			require.Equal(t, 42010, r.Code)
			require.Equal(t, "TENANT_FORBIDDEN", r.Details["reason"])
		})
	}

	// Admin deletes the invite; further registration fails as invalid.
	del := env.do("DELETE", "/api/v1/admin/invites/"+inv.InviteID, nil, authHeader(admin.AccessToken))
	require.Equal(t, http.StatusOK, del.Status)
	require.Equal(t, 0, del.Code)
	var delData map[string]any
	require.NoError(t, json.Unmarshal(del.Data, &delData))
	require.Equal(t, inv.InviteID, delData["invite_id"])
	require.Equal(t, true, delData["deleted"])

	regAfterDelete := env.do("POST", "/api/v1/auth/register", map[string]any{
		"invite_code": inv.Code, "username": "member4", "password": "member-pass4",
	}, nil)
	require.Equal(t, http.StatusForbidden, regAfterDelete.Status)
	require.Equal(t, CodeInviteInvalid, regAfterDelete.Code)
	require.Equal(t, "INVITE_INVALID", regAfterDelete.Details["reason"])

	listedAfter := env.do("GET", "/api/v1/admin/invites", nil, authHeader(admin.AccessToken))
	require.Equal(t, http.StatusOK, listedAfter.Status)
	require.NoError(t, json.Unmarshal(listedAfter.Data, &listData))
	require.Len(t, listData.Invites, 1)
	require.Equal(t, true, listData.Invites[0]["revoked"])
}

func TestHTTPRegisterErrorMapping(t *testing.T) {
	env := newHandlerEnv(t)
	admin := env.bootstrapAdminHTTP("admin", "admin-password")

	makeInvite := func(body map[string]any) (string, string) {
		r := env.do("POST", "/api/v1/admin/invites", body, authHeader(admin.AccessToken))
		require.Equal(t, http.StatusOK, r.Status, string(r.Raw))
		var inv struct {
			InviteID string `json:"invite_id"`
			Code     string `json:"code"`
		}
		require.NoError(t, json.Unmarshal(r.Data, &inv))
		return inv.InviteID, inv.Code
	}

	// Unknown invite -> 403 code 40103 with INVITE_INVALID.
	r := env.do("POST", "/api/v1/auth/register", map[string]any{
		"invite_code": "unknown-code", "username": "bob", "password": "bob-password",
	}, nil)
	require.Equal(t, http.StatusForbidden, r.Status)
	require.Equal(t, CodeInviteInvalid, r.Code)
	require.Equal(t, "INVITE_INVALID", r.Details["reason"])

	// Weak password -> 400 code 40001 WEAK_PASSWORD.
	_, code1 := makeInvite(map[string]any{"system_role": "member"})
	r = env.do("POST", "/api/v1/auth/register", map[string]any{
		"invite_code": code1, "username": "bob", "password": "short",
	}, nil)
	require.Equal(t, http.StatusBadRequest, r.Status)
	require.Equal(t, CodeValidationFailed, r.Code)
	require.Equal(t, "WEAK_PASSWORD", r.Details["reason"])
	require.NotContains(t, string(r.Raw), "short")

	// Expired invite -> 403 code 40103 INVITE_EXPIRED.
	_, codeExp := makeInvite(map[string]any{"system_role": "member", "expires_in_sec": 1})
	env.clock.Advance(2 * time.Second)
	r = env.do("POST", "/api/v1/auth/register", map[string]any{
		"invite_code": codeExp, "username": "bob", "password": "bob-password",
	}, nil)
	require.Equal(t, http.StatusForbidden, r.Status)
	require.Equal(t, CodeInviteInvalid, r.Code)
	require.Equal(t, "INVITE_EXPIRED", r.Details["reason"])

	// First registration succeeds, duplicate username -> 409 code 40002.
	r = env.do("POST", "/api/v1/auth/register", map[string]any{
		"invite_code": code1, "username": "bob", "password": "bob-password",
	}, nil)
	require.Equal(t, http.StatusOK, r.Status, string(r.Raw))
	_, code2 := makeInvite(map[string]any{"system_role": "member"})
	r = env.do("POST", "/api/v1/auth/register", map[string]any{
		"invite_code": code2, "username": "bob", "password": "bob-password-2",
	}, nil)
	require.Equal(t, http.StatusConflict, r.Status)
	require.Equal(t, CodeUsernameTaken, r.Code)
	require.Equal(t, "USERNAME_TAKEN", r.Details["reason"])

	// Missing invite_code -> 400 40001.
	r = env.do("POST", "/api/v1/auth/register", map[string]any{
		"username": "carol", "password": "carol-password",
	}, nil)
	require.Equal(t, http.StatusBadRequest, r.Status)
	require.Equal(t, CodeValidationFailed, r.Code)
	require.Equal(t, "INVITE_CODE_REQUIRED", r.Details["reason"])
}

func TestHTTPChangePasswordFlow(t *testing.T) {
	env := newHandlerEnv(t)
	admin := env.bootstrapAdminHTTP("admin", "admin-password")
	inv := env.do("POST", "/api/v1/admin/invites", map[string]any{"system_role": "member"}, authHeader(admin.AccessToken))
	require.Equal(t, http.StatusOK, inv.Status)
	var invData struct {
		Code string `json:"code"`
	}
	require.NoError(t, json.Unmarshal(inv.Data, &invData))

	reg := env.do("POST", "/api/v1/auth/register", map[string]any{
		"invite_code": invData.Code, "username": "member1", "password": "member-pass1",
	}, nil)
	require.Equal(t, http.StatusOK, reg.Status)
	member := decodeSession(t, reg)

	// Without auth -> 401.
	noAuth := env.do("POST", "/api/v1/auth/change-password", map[string]any{
		"old_password": "member-pass1", "new_password": "member-pass2",
	}, nil)
	require.Equal(t, http.StatusUnauthorized, noAuth.Status)
	require.Equal(t, CodeInvalidCredentials, noAuth.Code)

	// Wrong old password -> 400 40001 OLD_PASSWORD_MISMATCH.
	wrongOld := env.do("POST", "/api/v1/auth/change-password", map[string]any{
		"old_password": "not-the-old-password", "new_password": "member-pass2",
	}, authHeader(member.AccessToken))
	require.Equal(t, http.StatusBadRequest, wrongOld.Status)
	require.Equal(t, CodeValidationFailed, wrongOld.Code)
	require.Equal(t, "OLD_PASSWORD_MISMATCH", wrongOld.Details["reason"])

	// Weak new password -> 400 40001 WEAK_PASSWORD.
	weak := env.do("POST", "/api/v1/auth/change-password", map[string]any{
		"old_password": "member-pass1", "new_password": "tiny",
	}, authHeader(member.AccessToken))
	require.Equal(t, http.StatusBadRequest, weak.Status)
	require.Equal(t, CodeValidationFailed, weak.Code)
	require.Equal(t, "WEAK_PASSWORD", weak.Details["reason"])

	// Success -> 200 ok; all existing refresh tokens revoked.
	ok := env.do("POST", "/api/v1/auth/change-password", map[string]any{
		"old_password": "member-pass1", "new_password": "member-pass2",
	}, authHeader(member.AccessToken))
	require.Equal(t, http.StatusOK, ok.Status, string(ok.Raw))
	require.Equal(t, 0, ok.Code)
	var okData map[string]any
	require.NoError(t, json.Unmarshal(ok.Data, &okData))
	require.Equal(t, true, okData["ok"])

	oldRefresh := env.do("POST", "/api/v1/auth/refresh", map[string]any{"refresh_token": member.RefreshToken}, nil)
	require.Equal(t, http.StatusUnauthorized, oldRefresh.Status)
	require.Equal(t, CodeInvalidRefreshToken, oldRefresh.Code)
	require.Equal(t, "REFRESH_REVOKED", oldRefresh.Details["reason"])

	// Old password fails, new password succeeds.
	oldLogin := env.loginHTTP("member1", "member-pass1")
	require.Equal(t, http.StatusUnauthorized, oldLogin.Status)
	require.Equal(t, CodeInvalidCredentials, oldLogin.Code)
	newLogin := env.loginHTTP("member1", "member-pass2")
	require.Equal(t, http.StatusOK, newLogin.Status, string(newLogin.Raw))
}

func TestHTTPEnvelopeAndValidationErrors(t *testing.T) {
	env := newHandlerEnv(t)
	_ = env.bootstrapAdminHTTP("admin", "admin-password")

	// Malformed JSON.
	badJSON := env.do("POST", "/api/v1/auth/login", `{"username": "admin", `, nil)
	require.Equal(t, http.StatusBadRequest, badJSON.Status)
	require.Equal(t, CodeValidationFailed, badJSON.Code)
	require.Equal(t, "INVALID_JSON", badJSON.Details["reason"])
	require.NotEmpty(t, badJSON.RequestID)

	// Empty body.
	emptyBody := env.do("POST", "/api/v1/auth/login", nil, nil)
	require.Equal(t, http.StatusBadRequest, emptyBody.Status)
	require.Equal(t, CodeValidationFailed, emptyBody.Code)

	// Oversized body (> 64 KiB).
	big := `{"username":"admin","password":"` + strings.Repeat("x", 70*1024) + `"}`
	tooBig := env.do("POST", "/api/v1/auth/login", big, nil)
	require.Equal(t, http.StatusRequestEntityTooLarge, tooBig.Status)
	require.Equal(t, 41307, tooBig.Code)
	require.Equal(t, "REQUEST_TOO_LARGE", tooBig.Details["reason"])
	require.NotContains(t, string(tooBig.Raw), strings.Repeat("x", 100))

	// 405 with JSON envelope.
	method := env.do("GET", "/api/v1/auth/login", nil, nil)
	require.Equal(t, http.StatusMethodNotAllowed, method.Status)
	require.Equal(t, CodeMethodNotAllowed, method.Code)
	require.NotEmpty(t, method.RequestID)

	// Unknown route 404 with JSON envelope.
	notFound := env.do("GET", "/api/v1/auth/does-not-exist", nil, nil)
	require.Equal(t, http.StatusNotFound, notFound.Status)
	require.Equal(t, CodeRouteNotFound, notFound.Code)
	require.NotEmpty(t, notFound.RequestID)

	// X-Request-ID echoed when valid, replaced when invalid.
	echo := env.do("POST", "/api/v1/auth/login", map[string]any{"username": "admin", "password": "admin-password"},
		map[string]string{"X-Request-ID": "client-req-42"})
	require.Equal(t, http.StatusOK, echo.Status)
	require.Equal(t, "client-req-42", echo.RequestID)
	require.Equal(t, "client-req-42", echo.Header.Get("X-Request-ID"))

	badRID := env.do("POST", "/api/v1/auth/login", map[string]any{"username": "admin", "password": "admin-password"},
		map[string]string{"X-Request-ID": "bad request id with spaces"})
	require.Equal(t, http.StatusOK, badRID.Status)
	require.NotEqual(t, "bad request id with spaces", badRID.RequestID)
	require.Len(t, badRID.RequestID, 26) // generated ULID
}

func TestHTTPAdminInviteValidation(t *testing.T) {
	env := newHandlerEnv(t)
	admin := env.bootstrapAdminHTTP("admin", "admin-password")

	// Defaults: member, max_uses=1, 72h expiry.
	r := env.do("POST", "/api/v1/admin/invites", map[string]any{}, authHeader(admin.AccessToken))
	require.Equal(t, http.StatusOK, r.Status, string(r.Raw))
	var inv struct {
		SystemRole  string `json:"system_role"`
		MaxUses     int    `json:"max_uses"`
		ExpiresAtMs int64  `json:"expires_at_ms"`
	}
	require.NoError(t, json.Unmarshal(r.Data, &inv))
	require.Equal(t, "member", inv.SystemRole)
	require.Equal(t, 1, inv.MaxUses)
	require.Equal(t, env.clock.Now().Add(72*time.Hour).UnixMilli(), inv.ExpiresAtMs)

	// Invalid role -> 400 40001.
	badRole := env.do("POST", "/api/v1/admin/invites", map[string]any{"system_role": "owner"}, authHeader(admin.AccessToken))
	require.Equal(t, http.StatusBadRequest, badRole.Status)
	require.Equal(t, CodeValidationFailed, badRole.Code)

	// Invalid project grants -> 400 40001.
	badGrant := env.do("POST", "/api/v1/admin/invites", map[string]any{
		"project_grants": []map[string]any{{"workspace_id": "w1", "role": "superuser"}},
	}, authHeader(admin.AccessToken))
	require.Equal(t, http.StatusBadRequest, badGrant.Status)
	require.Equal(t, CodeValidationFailed, badGrant.Code)
	require.Equal(t, "INVALID_PROJECT_GRANTS", badGrant.Details["reason"])

	// Invalid list query params -> 400.
	badLimit := env.do("GET", "/api/v1/admin/invites?limit=abc", nil, authHeader(admin.AccessToken))
	require.Equal(t, http.StatusBadRequest, badLimit.Status)
	require.Equal(t, CodeValidationFailed, badLimit.Code)
	badOffset := env.do("GET", "/api/v1/admin/invites?offset=-1", nil, authHeader(admin.AccessToken))
	require.Equal(t, http.StatusBadRequest, badOffset.Status)
	require.Equal(t, CodeValidationFailed, badOffset.Code)

	// Limit is capped, list works.
	list := env.do("GET", "/api/v1/admin/invites?limit=999&offset=0", nil, authHeader(admin.AccessToken))
	require.Equal(t, http.StatusOK, list.Status)
	require.Equal(t, 0, list.Code)
}

func TestHTTPAdminRoutesRequireAuth(t *testing.T) {
	env := newHandlerEnv(t)
	_ = env.bootstrapAdminHTTP("admin", "admin-password")

	for name, call := range map[string]func() apiResp{
		"create": func() apiResp { return env.do("POST", "/api/v1/admin/invites", map[string]any{}, nil) },
		"list":   func() apiResp { return env.do("GET", "/api/v1/admin/invites", nil, nil) },
		"delete": func() apiResp { return env.do("DELETE", "/api/v1/admin/invites/some-id", nil, nil) },
	} {
		t.Run(name, func(t *testing.T) {
			r := call()
			require.Equal(t, http.StatusUnauthorized, r.Status)
			require.Equal(t, CodeInvalidCredentials, r.Code)
			require.Equal(t, "unauthorized", r.Msg)
		})
	}
}

func TestHTTPWithMaxBodyBytesOption(t *testing.T) {
	svc, _, _ := newTestService(t)
	h := NewHandler(svc, WithMaxBodyBytes(64))
	srv := httptest.NewServer(h)
	defer srv.Close()
	resp, err := srv.Client().Post(srv.URL+"/api/v1/auth/login", "application/json",
		strings.NewReader(`{"username":"`+strings.Repeat("a", 100)+`","password":"whatever"}`))
	require.NoError(t, err)
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusRequestEntityTooLarge, resp.StatusCode)
	require.Contains(t, string(raw), `"code":41307`)
}

func TestHTTPBootstrapConcurrentExactlyOne(t *testing.T) {
	env := newHandlerEnv(t)
	created, err := env.svc.EnsureBootstrap(context.Background(), env.dataDir)
	require.NoError(t, err)
	require.True(t, created)
	raw, err := os.ReadFile(filepath.Join(env.dataDir, BootstrapTokenFilename))
	require.NoError(t, err)
	token := strings.TrimSpace(string(raw))

	const workers = 20
	start := make(chan struct{})
	var okCount atomic.Int32
	var notFoundCount atomic.Int32
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		i := i
		go func() {
			defer wg.Done()
			<-start
			resp := env.do("POST", "/api/v1/auth/bootstrap", map[string]any{
				"token": token, "username": "admin-" + string(rune('a'+i)), "password": "admin-password",
			}, nil)
			switch resp.Status {
			case http.StatusOK:
				okCount.Add(1)
			case http.StatusNotFound:
				require.Equal(t, CodeBootstrapClosed, resp.Code)
				notFoundCount.Add(1)
			default:
				t.Errorf("unexpected status %d: %s", resp.Status, string(resp.Raw))
			}
		}()
	}
	close(start)
	wg.Wait()
	require.Equal(t, int32(1), okCount.Load())
	require.Equal(t, int32(workers-1), notFoundCount.Load())
	n, err := env.repo.CountUsers(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, n)
}

func TestAuthErrorLocalizesByAcceptLanguage(t *testing.T) {
	env := newHandlerEnv(t)
	for _, tc := range []struct {
		accept string
		want   string
	}{
		{"zh-CN,zh;q=0.9", "用户名或密码不正确"},
		{"zh", "用户名或密码不正确"},
		{"en-US,en;q=0.9", "invalid username or password"},
		{"", "invalid username or password"},
	} {
		headers := map[string]string{}
		if tc.accept != "" {
			headers["Accept-Language"] = tc.accept
		}
		resp := env.do("POST", "/api/v1/auth/login", map[string]any{
			"username": "nobody", "password": "wrong-password-1",
		}, headers)
		require.Equal(t, 401, resp.Status)
		require.Equal(t, tc.want, resp.Msg)
	}
}
