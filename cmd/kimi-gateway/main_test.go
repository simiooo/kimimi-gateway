package main

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/simiooo/kimimi-gateway/internal/config"
)

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func startTestServe(t *testing.T, cfg config.Config, stdout io.Writer) (string, context.CancelFunc, <-chan error) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("pick free port: %v", err)
	}
	cfg.Server.ListenAddr = ln.Addr().String()
	_ = ln.Close()

	ctx, cancelFn := context.WithCancel(context.Background())
	ch := make(chan error, 1)
	go func() { ch <- runServe(ctx, cfg, "", stdout) }()

	client := &http.Client{Transport: &http.Transport{Proxy: nil}, Timeout: 2 * time.Second}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := client.Get("http://" + cfg.Server.ListenAddr + "/readyz")
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return "http://" + cfg.Server.ListenAddr, cancelFn, ch
			}
		}
		time.Sleep(30 * time.Millisecond)
	}
	cancelFn()
	t.Fatalf("server did not become ready on %s", cfg.Server.ListenAddr)
	return "", nil, nil
}

func TestServeProbesMetricsAuthAndLock(t *testing.T) {
	cfg := config.Default()
	cfg.Server.DataDir = t.TempDir()
	cfg.Database.MaxOpenConns = 1
	// Isolate upstream token lookup to a temp home so the test never reads the
	// real ~/.kimi-code directory.
	cfg.Upstream.HomeDir = t.TempDir()
	if err := os.WriteFile(filepath.Join(cfg.Upstream.HomeDir, "server.token"), []byte("test-upstream-token\n"), 0o600); err != nil {
		t.Fatalf("write temp server token: %v", err)
	}

	var card lockedBuffer
	baseURL, cancel, done := startTestServe(t, cfg, &card)
	client := &http.Client{Transport: &http.Transport{Proxy: nil}, Timeout: 3 * time.Second}

	getBody := func(path string) (int, string) {
		resp, err := client.Get(baseURL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode, string(raw)
	}

	st, body := getBody("/healthz")
	if st != http.StatusOK || !strings.Contains(body, `"status":"ok"`) {
		t.Fatalf("healthz: %d %s", st, body)
	}
	st, body = getBody("/readyz")
	if st != http.StatusOK || !strings.Contains(body, `"database":"ok"`) {
		t.Fatalf("readyz: %d %s", st, body)
	}
	st, body = getBody("/metrics")
	if st != http.StatusOK || !strings.Contains(body, "go_goroutines") || !strings.Contains(body, "kimimi_gateway_http_requests_total") {
		t.Fatalf("metrics missing expected series: %d", st)
	}
	st, body = getBody("/api/v1/gateway/info")
	if st != http.StatusOK || !strings.Contains(body, "gateway_instance_id") {
		t.Fatalf("gateway/info: %d %s", st, body)
	}
	st, body = getBody("/api/v1/auth/bootstrap-status")
	if st != http.StatusOK || !strings.Contains(body, `"needs_bootstrap":true`) {
		t.Fatalf("bootstrap-status before bootstrap: %d %s", st, body)
	}
	// Verify auth routes are mounted (POST /api/v1/auth/login wrong creds returns 401 envelope not 404)
	resp, err := client.Post(baseURL+"/api/v1/auth/login", "application/json", bytes.NewBufferString(`{"username":"nobody","password":"wrongpass"}`))
	if err != nil {
		t.Fatalf("post login: %v", err)
	}
	raw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 from mounted auth login, got %d body=%s", resp.StatusCode, string(raw))
	}

	// Second serve on same DataDir must fail fast on flock.
	cfg2 := cfg
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	cfg2.Server.ListenAddr = ln.Addr().String()
	_ = ln.Close()
	err = runServe(context.Background(), cfg2, "", io.Discard)
	if err == nil || !strings.Contains(err.Error(), "lock") {
		t.Fatalf("expected second instance on same data dir to fail on flock, got %v", err)
	}

	// Persisted files have 0600 permissions.
	for _, name := range []string{"jwt_signing_secret", "instance.id", "gateway_internal_endpoint"} {
		fi, err := os.Stat(filepath.Join(cfg.Server.DataDir, name))
		if err != nil || fi.Mode().Perm() != 0o600 {
			t.Fatalf("expected 0600 file %s, fi=%v err=%v", name, fi, err)
		}
	}

	cardText := card.String()
	for _, want := range []string{"kimimi-gateway 已启动", "初始化码：", baseURL, "/healthz", "/readyz", "/metrics", "/connect#b=", "手机连不上"} {
		if !strings.Contains(cardText, want) {
			t.Fatalf("startup card missing %q", want)
		}
	}
	if strings.ContainsAny(cardText, "█▀▄") {
		t.Fatal("loopback-only startup card must skip the misleading QR code")
	}
	if strings.Contains(cardText, "level=INFO") {
		t.Fatal("startup stdout card must not contain slog log lines")
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("runServe shutdown error: %v", err)
		}
	case <-time.After(8 * time.Second):
		t.Fatal("runServe did not shut down cleanly")
	}
}
