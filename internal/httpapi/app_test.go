package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/simiooo/kimimi-gateway/internal/auth"
	"github.com/simiooo/kimimi-gateway/internal/autorecover"
	"github.com/simiooo/kimimi-gateway/internal/config"
	"github.com/simiooo/kimimi-gateway/internal/store"
)

func fakeUpstreamServer(t *testing.T) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/meta", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"code":0,"msg":"ok","data":{"version":"fake-upstream"}}`))
	})
	mux.HandleFunc("/api/v1/sessions", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"code":0,"msg":"ok","data":{"items":[],"has_more":false}}`))
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"code":40400,"msg":"not found"}`))
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func newTestConfig(t *testing.T, upstreamURL string) config.Config {
	t.Helper()
	home := t.TempDir()
	if err := os.WriteFile(filepath.Join(home, "server.token"), []byte("test-upstream-token\n"), 0o600); err != nil {
		t.Fatalf("write server token: %v", err)
	}
	cfg := config.Default()
	cfg.Server.DataDir = t.TempDir()
	cfg.Server.ListenAddr = "127.0.0.1:0"
	cfg.Database.MaxOpenConns = 1
	cfg.Upstream.BaseURL = upstreamURL
	cfg.Upstream.HomeDir = home
	cfg.Upstream.WSShards = 1
	cfg.Supervisor.Mode = "external"
	cfg.Projects.AllowedParentRoots = []string{cfg.Server.DataDir}
	return cfg
}

type apiEnvelope struct {
	Code      int            `json:"code"`
	Msg       string         `json:"msg"`
	Data      map[string]any `json:"data"`
	RequestID string         `json:"request_id"`
	Details   map[string]any `json:"details"`
}

func doRequest(t *testing.T, method, url, token string, headers map[string]string, body any) (int, []byte, apiEnvelope) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		reader = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	client := &http.Client{Transport: &http.Transport{Proxy: nil}, Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	raw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	var env apiEnvelope
	_ = json.Unmarshal(raw, &env)
	return resp.StatusCode, raw, env
}

func bootstrapAdmin(t *testing.T, baseURL, dataDir string) string {
	t.Helper()
	rawToken, err := os.ReadFile(filepath.Join(dataDir, auth.BootstrapTokenFilename))
	if err != nil {
		t.Fatalf("read bootstrap token: %v", err)
	}
	st, body, env := doRequest(t, http.MethodPost, baseURL+"/api/v1/auth/bootstrap", "", nil, map[string]any{
		"token":       strings.TrimSpace(string(rawToken)),
		"username":    "admin",
		"password":    "strong-pass-123",
		"device_name": "test",
	})
	if st != http.StatusOK {
		t.Fatalf("bootstrap: status=%d body=%s", st, string(body))
	}
	tok, _ := env.Data["access_token"].(string)
	if tok == "" {
		t.Fatalf("bootstrap returned no access_token: %s", string(body))
	}
	return tok
}

func TestAppAssembledRoutesAuthWSAndShutdown(t *testing.T) {
	fake := fakeUpstreamServer(t)
	cfg := newTestConfig(t, fake.URL)
	ctx := context.Background()
	app, err := NewApp(ctx, cfg)
	if err != nil {
		t.Fatalf("NewApp: %v", err)
	}
	srv := httptest.NewServer(app.Handler())
	t.Cleanup(srv.Close)
	if err := app.Start(ctx); err != nil {
		t.Fatalf("App.Start: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for !app.Ready() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !app.Ready() {
		t.Fatal("app did not become ready")
	}

	st, body, _ := doRequest(t, http.MethodGet, srv.URL+"/healthz", "", nil, nil)
	if st != http.StatusOK || !strings.Contains(string(body), `"status":"ok"`) {
		t.Fatalf("healthz: %d %s", st, string(body))
	}
	st, body, _ = doRequest(t, http.MethodGet, srv.URL+"/readyz", "", nil, nil)
	if st != http.StatusOK || !strings.Contains(string(body), `"database":"ok"`) {
		t.Fatalf("readyz: %d %s", st, string(body))
	}
	st, body, _ = doRequest(t, http.MethodGet, srv.URL+"/api/v1/gateway/info", "", nil, nil)
	if st != http.StatusOK || !strings.Contains(string(body), "gateway_instance_id") {
		t.Fatalf("info: %d %s", st, string(body))
	}
	st, body, _ = doRequest(t, http.MethodGet, srv.URL+"/metrics", "", nil, nil)
	if st != http.StatusOK || !strings.Contains(string(body), "go_goroutines") {
		t.Fatalf("metrics: %d", st)
	}

	// Unauthenticated protected route -> 401 / 40101.
	st, body, env := doRequest(t, http.MethodGet, srv.URL+"/api/v1/sessions", "", nil, nil)
	if st != http.StatusUnauthorized || env.Code != auth.CodeInvalidCredentials {
		t.Fatalf("unauth sessions: status=%d code=%d body=%s", st, env.Code, string(body))
	}

	adminToken := bootstrapAdmin(t, srv.URL, cfg.Server.DataDir)

	st, body, _ = doRequest(t, http.MethodGet, srv.URL+"/api/v1/sessions", adminToken, nil, nil)
	if st == http.StatusUnauthorized {
		t.Fatalf("authenticated sessions unexpectedly 401: %s", string(body))
	}

	// Unregistered /api/v1 route -> 403 + 42012.
	st, body, env = doRequest(t, http.MethodGet, srv.URL+"/api/v1/random-unregistered", adminToken, nil, nil)
	if st != http.StatusForbidden || env.Code != 42012 {
		t.Fatalf("proxy forbidden: status=%d code=%d body=%s", st, env.Code, string(body))
	}
	if env.Details["reason"] != "PROXY_ROUTE_FORBIDDEN" {
		t.Fatalf("details.reason = %v", env.Details["reason"])
	}

	// Autorecover management route is mounted inside the JWT-protected group.
	st, body, env = doRequest(t, http.MethodGet, srv.URL+"/api/v1/sessions/s-recovery/recovery-state", adminToken, nil, nil)
	if st != http.StatusOK || env.Data["session_id"] != "s-recovery" {
		t.Fatalf("recovery-state: status=%d body=%s", st, string(body))
	}
	st, body, env = doRequest(t, http.MethodGet, srv.URL+"/api/v1/sessions/s-recovery/recovery-state", "", nil, nil)
	if st != http.StatusUnauthorized {
		t.Fatalf("recovery-state without token: status=%d body=%s", st, string(body))
	}

	// Method not allowed envelope.
	st, body, env = doRequest(t, http.MethodDelete, srv.URL+"/healthz", "", nil, nil)
	if st != http.StatusMethodNotAllowed || env.Code != 40500 {
		t.Fatalf("method not allowed: status=%d code=%d body=%s", st, env.Code, string(body))
	}

	// Authenticated whitelisted /api/v1/meta proxies upstream.
	st, body, env = doRequest(t, http.MethodGet, srv.URL+"/api/v1/meta", adminToken, nil, nil)
	if st != http.StatusOK || !strings.Contains(string(body), "fake-upstream") {
		t.Fatalf("meta proxy: status=%d body=%s", st, string(body))
	}

	// WebSocket upgrade + ping/pong.
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/api/v1/ws"
	wsCtx, wsCancel := context.WithTimeout(ctx, 5*time.Second)
	defer wsCancel()
	conn, _, err := websocket.Dial(wsCtx, wsURL, &websocket.DialOptions{
		HTTPHeader: http.Header{"Authorization": []string{"Bearer " + adminToken}},
	})
	if err != nil {
		t.Fatalf("ws dial: %v", err)
	}
	defer conn.Close(websocket.StatusNormalClosure, "")
	ping := map[string]any{"type": "ping", "channel": "system", "request_id": "p1", "payload": map[string]any{"ts_ms": 123}}
	pingRaw, _ := json.Marshal(ping)
	if err := conn.Write(wsCtx, websocket.MessageText, pingRaw); err != nil {
		t.Fatalf("ws write ping: %v", err)
	}
	sawPong := false
	for i := 0; i < 5; i++ {
		readCtx, readCancel := context.WithTimeout(ctx, 5*time.Second)
		_, data, rerr := conn.Read(readCtx)
		readCancel()
		if rerr != nil {
			t.Fatalf("ws read: %v", rerr)
		}
		var frame map[string]any
		if json.Unmarshal(data, &frame) != nil {
			t.Fatalf("invalid ws frame: %s", string(data))
		}
		if frame["type"] == "pong" {
			sawPong = true
			break
		}
	}
	if !sawPong {
		t.Fatal("did not receive pong")
	}
	_ = conn.Close(websocket.StatusNormalClosure, "")

	// Hook relay loopback end-to-end.
	var out bytes.Buffer
	var errBuf bytes.Buffer
	event := `{"hook_event_name":"UserPromptSubmit","session_id":"s-hook","agent_id":"main"}`
	code := autorecover.RunHookRelayCLI([]string{"--data-dir", cfg.Server.DataDir}, strings.NewReader(event), &out, &errBuf)
	if code != 0 {
		t.Fatalf("hook relay exit code = %d", code)
	}
	if strings.TrimSpace(out.String()) != "{}" {
		t.Fatalf("hook relay output = %q stderr=%q", out.String(), errBuf.String())
	}

	// Close must be idempotent and fast, then release the flock.
	startClose := time.Now()
	if err := app.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := app.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if elapsed := time.Since(startClose); elapsed > 15*time.Second {
		t.Fatalf("Close took too long: %v", elapsed)
	}
	fl, err := store.AcquireDataDirLock(cfg.Server.DataDir)
	if err != nil {
		t.Fatalf("flock not released after Close: %v", err)
	}
	if err := fl.Unlock(); err != nil {
		t.Fatalf("unlock reacquired flock: %v", err)
	}
}

func TestAppListenAndServeEndpointAndContextCancel(t *testing.T) {
	fake := fakeUpstreamServer(t)
	cfg := newTestConfig(t, fake.URL)
	cfg.Server.ListenAddr = "127.0.0.1:0"
	app, err := NewApp(context.Background(), cfg)
	if err != nil {
		t.Fatalf("NewApp: %v", err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- app.ListenAndServe(runCtx) }()

	deadline := time.Now().Add(10 * time.Second)
	var baseURL string
	for time.Now().Before(deadline) {
		if u := app.BaseURL(); u != "" {
			baseURL = u
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if baseURL == "" {
		cancel()
		t.Fatalf("app did not bind a listener; err=%v", <-done)
	}
	client := &http.Client{Transport: &http.Transport{Proxy: nil}, Timeout: 2 * time.Second}
	readyOK := false
	for time.Now().Before(deadline) {
		resp, rerr := client.Get(baseURL + "/readyz")
		if rerr == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				readyOK = true
				break
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !readyOK {
		cancel()
		t.Fatalf("readyz never returned 200 on %s", baseURL)
	}
	endpointRaw, err := os.ReadFile(filepath.Join(cfg.Server.DataDir, gatewayEndpointFilename))
	if err != nil || strings.TrimSpace(string(endpointRaw)) != baseURL {
		t.Fatalf("gateway_endpoint file mismatch: %q err=%v want %q", string(endpointRaw), err, baseURL)
	}
	fi, err := os.Stat(filepath.Join(cfg.Server.DataDir, gatewayEndpointFilename))
	if err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("gateway_endpoint perms: %v err=%v", fi, err)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ListenAndServe returned error: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("ListenAndServe did not stop within 15s")
	}
	// Flock must be released after context-triggered shutdown.
	fl, err := store.AcquireDataDirLock(cfg.Server.DataDir)
	if err != nil {
		t.Fatalf("flock not released after ListenAndServe shutdown: %v", err)
	}
	_ = fl.Unlock()
}

func TestAppRequiresDataDirAndSecondInstanceFailsFlock(t *testing.T) {
	if _, err := NewApp(context.Background(), config.Config{}); err == nil {
		t.Fatal("expected error for empty data dir")
	}
	fake := fakeUpstreamServer(t)
	cfg := newTestConfig(t, fake.URL)
	app, err := NewApp(context.Background(), cfg)
	if err != nil {
		t.Fatalf("NewApp: %v", err)
	}
	defer app.Close()
	cfg2 := cfg
	cfg2.Server.DataDir = cfg.Server.DataDir
	if _, err := NewApp(context.Background(), cfg2); err == nil || !strings.Contains(strings.ToLower(err.Error()), "lock") {
		t.Fatalf("expected flock error, got %v", err)
	}
}

func TestAppManagedHooksOnlyWhenEnabled(t *testing.T) {
	fake := fakeUpstreamServer(t)

	// Default: ManageHooks=false must leave upstream config.toml untouched and
	// auto recovery stays enabled by default.
	cfg := newTestConfig(t, fake.URL)
	configPath := filepath.Join(cfg.Upstream.HomeDir, "config.toml")
	original := []byte("default_model = \"faux/test-model\"\n")
	if err := os.WriteFile(configPath, original, 0o600); err != nil {
		t.Fatalf("write config.toml: %v", err)
	}
	app, err := NewApp(context.Background(), cfg)
	if err != nil {
		t.Fatalf("NewApp default: %v", err)
	}
	if !app.healer.IsEnabled("s-any") {
		t.Fatal("auto recovery must be enabled by default")
	}
	after, err := os.ReadFile(configPath)
	if err != nil {
		t.Fatalf("read config.toml: %v", err)
	}
	if string(after) != string(original) {
		t.Fatalf("ManageHooks=false modified config.toml: %q", string(after))
	}
	if err := app.Close(); err != nil {
		t.Fatalf("close default app: %v", err)
	}

	// Explicit opt-in: install managed hooks block and disable auto recovery.
	cfg2 := newTestConfig(t, fake.URL)
	cfg2.Projects.AllowedParentRoots = []string{cfg2.Server.DataDir}
	cfg2.AutoRecovery.ManageHooks = true
	disabled := false
	cfg2.AutoRecovery.Enabled = &disabled
	configPath2 := filepath.Join(cfg2.Upstream.HomeDir, "config.toml")
	if err := os.WriteFile(configPath2, original, 0o600); err != nil {
		t.Fatalf("write config2.toml: %v", err)
	}
	hookCmd := "/opt/kimimi-gateway hook-relay --data-dir /tmp/kimi-gw-data"
	app2, err := NewApp(context.Background(), cfg2, WithHookRelayCommand(hookCmd))
	if err != nil {
		t.Fatalf("NewApp managed hooks: %v", err)
	}
	if app2.healer.IsEnabled("s-any") {
		t.Fatal("auto recovery must be disabled when auto_recovery.enabled=false")
	}
	after2, err := os.ReadFile(configPath2)
	if err != nil {
		t.Fatalf("read config2.toml: %v", err)
	}
	text := string(after2)
	if !strings.Contains(text, autorecover.ManagedHooksBegin) || !strings.Contains(text, autorecover.ManagedHooksEnd) {
		t.Fatalf("managed hooks block missing: %s", text)
	}
	if !strings.Contains(text, hookCmd) {
		t.Fatalf("hook command missing: %s", text)
	}
	if !strings.Contains(text, "default_model = \"faux/test-model\"") {
		t.Fatalf("original config content lost: %s", text)
	}
	if err := app2.Close(); err != nil {
		t.Fatalf("close managed app: %v", err)
	}
}
