package supervisor

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"go.uber.org/goleak"
)

const helperToken = "test-token-123"

// TestHelperProcess is not a real test: it acts as a fake kimi web server when
// spawned by the supervisor under GO_WANT_HELPER_PROCESS=1.
func TestHelperProcess(t *testing.T) {
	if os.Getenv("GO_WANT_HELPER_PROCESS") != "1" {
		return
	}
	args := helperArgs(os.Args)
	fs := flag.NewFlagSet("helper", flag.ContinueOnError)
	port := fs.Int("port", 0, "")
	host := fs.String("host", "127.0.0.1", "")
	readyDelay := fs.Int("ready-delay-ms", 0, "")
	ignoreSIGTERM := fs.Bool("ignore-sigterm", false, "")
	tokenFile := fs.String("token-file", "", "")
	tokenVal := fs.String("token", helperToken, "")
	crashAfter := fs.Int("crash-after-ms", 0, "")
	failExit := fs.Int("fail-exit", 0, "")
	if err := fs.Parse(args); err != nil {
		fmt.Fprintf(os.Stderr, "helper: bad args: %v\n", err)
		os.Exit(2)
	}

	// Deliberately emit secrets to verify the supervisor redacts them.
	fmt.Fprintf(os.Stderr, "helper starting token=%s Authorization: Bearer %s\n", *tokenVal, *tokenVal)

	if *failExit != 0 {
		fmt.Fprintf(os.Stderr, "fatal: simulated startup failure\n")
		os.Exit(*failExit)
	}
	if *readyDelay > 0 {
		time.Sleep(time.Duration(*readyDelay) * time.Millisecond)
	}
	if *tokenFile != "" {
		if err := os.WriteFile(*tokenFile, []byte(*tokenVal), 0o600); err != nil {
			fmt.Fprintf(os.Stderr, "write token: %v\n", err)
			os.Exit(2)
		}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/meta", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+*tokenVal {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"code":401}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"code":0,"data":{"server_version":"fake"}}`))
	})
	addr := net.JoinHostPort(*host, strconv.Itoa(*port))
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "listen %s: %v\n", addr, err)
		os.Exit(2)
	}
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()

	if *crashAfter > 0 {
		time.AfterFunc(time.Duration(*crashAfter)*time.Millisecond, func() { os.Exit(1) })
	}

	sigCh := make(chan os.Signal, 4)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	for sig := range sigCh {
		if *ignoreSIGTERM && sig == syscall.SIGTERM {
			continue
		}
		if sig == syscall.SIGTERM || sig == syscall.SIGINT {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = srv.Shutdown(ctx)
			cancel()
			os.Exit(0)
		}
	}
	os.Exit(0)
}

func helperArgs(args []string) []string {
	for i, a := range args {
		if a == "--" {
			return args[i+1:]
		}
	}
	return args[1:]
}

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("freePort: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func waitFor(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", desc)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func helperFactory(spawns *atomic.Int32, extra ...string) func(ctx context.Context, cfg Config) *exec.Cmd {
	return func(_ context.Context, cfg Config) *exec.Cmd {
		if spawns != nil {
			spawns.Add(1)
		}
		args := []string{"-test.run=TestHelperProcess", "--", "--port", strconv.Itoa(cfg.Port), "--host", cfg.Host}
		args = append(args, extra...)
		cmd := exec.Command(os.Args[0], args...)
		cmd.Env = append(os.Environ(), "GO_WANT_HELPER_PROCESS=1")
		return cmd
	}
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func newTestSupervisor(t *testing.T, cfg Config) *Supervisor {
	t.Helper()
	if cfg.Logger == nil {
		cfg.Logger = discardLogger()
	}
	s, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = s.Close(ctx)
	})
	return s
}

func baseManagedConfig(t *testing.T, port int, tokenFile string, spawns *atomic.Int32, extra ...string) Config {
	return Config{
		Mode:           ModeManaged,
		Port:           port,
		TokenPath:      tokenFile,
		StartupTimeout: 5 * time.Second,
		StopGrace:      time.Second,
		ProbeInterval:  20 * time.Millisecond,
		CommandFactory: helperFactory(spawns, extra...),
	}
}

func metaClient(t *testing.T, baseURL, token string) error {
	t.Helper()
	client := &http.Client{Timeout: time.Second, Transport: &http.Transport{Proxy: nil, DisableKeepAlives: true}}
	req, err := http.NewRequest(http.MethodGet, baseURL+"/api/v1/meta", nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("status %d", resp.StatusCode)
	}
	return nil
}

type fakeServer struct {
	ln     net.Listener
	srv    *http.Server
	port   int
	token  string
	closed atomic.Bool
}

func startFakeServer(t *testing.T, token string) *fakeServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	fs := &fakeServer{ln: ln, port: ln.Addr().(*net.TCPAddr).Port, token: token}
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/meta", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+token {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"code":0,"data":{"server_version":"fake"}}`))
	})
	fs.srv = &http.Server{Handler: mux}
	go func() { _ = fs.srv.Serve(ln) }()
	t.Cleanup(func() {
		_ = fs.srv.Close()
		_ = ln.Close()
	})
	return fs
}

func startFakeServerOnPort(t *testing.T, port int, token string) *fakeServer {
	t.Helper()
	ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		t.Fatalf("listen port %d: %v", port, err)
	}
	fs := &fakeServer{ln: ln, port: port, token: token}
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/meta", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+token {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"code":0}`))
	})
	fs.srv = &http.Server{Handler: mux}
	go func() { _ = fs.srv.Serve(ln) }()
	t.Cleanup(func() {
		_ = fs.srv.Close()
		_ = ln.Close()
	})
	return fs
}

func TestManagedStartStopHappyPath(t *testing.T) {
	port := freePort(t)
	tokenFile := filepath.Join(t.TempDir(), "server.token")
	var spawns atomic.Int32
	cfg := baseManagedConfig(t, port, tokenFile, &spawns, "--token-file", tokenFile)
	var exitMu sync.Mutex
	var exits []ExitInfo
	cfg.OnExit = func(info ExitInfo) {
		exitMu.Lock()
		exits = append(exits, info)
		exitMu.Unlock()
	}
	s := newTestSupervisor(t, cfg)
	ctx := context.Background()

	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	st := s.Status()
	if st.State != StateRunning || !st.Ready || !st.ServerTokenLoaded {
		t.Fatalf("unexpected status after start: %+v", st)
	}
	if st.PID <= 0 || st.Port != port || st.Mode != ModeManaged {
		t.Fatalf("unexpected pid/port/mode: %+v", st)
	}
	if got := s.Token(); got != helperToken {
		t.Fatalf("Token()=%q want %q", got, helperToken)
	}
	if err := CheckLiveness(ctx, port); err != nil {
		t.Fatalf("CheckLiveness: %v", err)
	}

	logs := strings.Join(s.Logs(100), "\n")
	if logs == "" {
		t.Fatalf("expected child logs to be captured")
	}
	if strings.Contains(logs, helperToken) {
		t.Fatalf("logs leaked token: %q", logs)
	}
	if !strings.Contains(logs, "[REDACTED]") {
		t.Fatalf("expected redaction marker in logs: %q", logs)
	}

	pid := st.PID
	if err := s.Stop(ctx, false); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	st = s.Status()
	if st.State != StateStopped || st.PID != 0 || st.Ready {
		t.Fatalf("unexpected status after stop: %+v", st)
	}
	waitFor(t, 2*time.Second, "child process gone", func() bool { return !processAlive(pid) })
	exitMu.Lock()
	defer exitMu.Unlock()
	if len(exits) != 1 || !exits[0].Expected || exits[0].PID != pid {
		t.Fatalf("unexpected OnExit records: %+v", exits)
	}
	if spawns.Load() != 1 {
		t.Fatalf("spawns=%d want 1", spawns.Load())
	}
}

func TestManagedStopEscalatesToKill(t *testing.T) {
	port := freePort(t)
	tokenFile := filepath.Join(t.TempDir(), "server.token")
	var spawns atomic.Int32
	cfg := baseManagedConfig(t, port, tokenFile, &spawns, "--token-file", tokenFile, "--ignore-sigterm")
	cfg.StopGrace = 200 * time.Millisecond
	s := newTestSupervisor(t, cfg)
	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	pid := s.Status().PID
	start := time.Now()
	if err := s.Stop(ctx, false); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	elapsed := time.Since(start)
	if elapsed > 3*time.Second {
		t.Fatalf("Stop took too long: %s", elapsed)
	}
	if s.Status().State != StateStopped {
		t.Fatalf("state=%s want stopped", s.Status().State)
	}
	waitFor(t, 2*time.Second, "killed child gone", func() bool { return !processAlive(pid) })
}

func TestExternalModeDoesNotSpawnOrKill(t *testing.T) {
	ext := startFakeServer(t, "ext-token-abcdef")
	tokenFile := filepath.Join(t.TempDir(), "server.token")
	if err := os.WriteFile(tokenFile, []byte("ext-token-abcdef"), 0o600); err != nil {
		t.Fatal(err)
	}
	var spawns atomic.Int32
	cfg := Config{
		Mode:           ModeExternal,
		Port:           ext.port,
		TokenPath:      tokenFile,
		ProbeInterval:  30 * time.Millisecond,
		StartupTimeout: time.Second,
		Logger:         discardLogger(),
		CommandFactory: helperFactory(&spawns),
	}
	s := newTestSupervisor(t, cfg)
	ctx := context.Background()

	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	st := s.Status()
	if st.State != StateExternal || !st.Ready || st.PID != 0 || st.Mode != ModeExternal {
		t.Fatalf("unexpected status: %+v", st)
	}
	if spawns.Load() != 0 {
		t.Fatalf("external mode spawned %d processes", spawns.Load())
	}
	if err := s.Stop(ctx, false); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if s.Status().Ready || s.Status().State != StateStopped {
		t.Fatalf("unexpected status after stop: %+v", s.Status())
	}
	if err := metaClient(t, "http://127.0.0.1:"+strconv.Itoa(ext.port), "ext-token-abcdef"); err != nil {
		t.Fatalf("external server should still be alive after Stop: %v", err)
	}
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start again: %v", err)
	}
	if err := s.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := metaClient(t, "http://127.0.0.1:"+strconv.Itoa(ext.port), "ext-token-abcdef"); err != nil {
		t.Fatalf("external server should still be alive after Close: %v", err)
	}
	if spawns.Load() != 0 {
		t.Fatalf("external mode spawned %d processes", spawns.Load())
	}
}

func TestExternalModeRecoversWhenServerAppears(t *testing.T) {
	port := freePort(t)
	tokenFile := filepath.Join(t.TempDir(), "server.token")
	if err := os.WriteFile(tokenFile, []byte("recover-token-xyz"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := Config{
		Mode:           ModeExternal,
		Port:           port,
		TokenPath:      tokenFile,
		ProbeInterval:  30 * time.Millisecond,
		StartupTimeout: time.Second,
		Logger:         discardLogger(),
	}
	s := newTestSupervisor(t, cfg)
	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	st := s.Status()
	if st.State != StateExternal || st.Ready {
		t.Fatalf("expected unready external state, got %+v", st)
	}
	_ = startFakeServerOnPort(t, port, "recover-token-xyz")
	waitFor(t, 3*time.Second, "external readiness recovery", func() bool {
		st := s.Status()
		return st.Ready && st.LastError == ""
	})
	if err := s.Stop(ctx, false); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestStartIdempotent(t *testing.T) {
	port := freePort(t)
	tokenFile := filepath.Join(t.TempDir(), "server.token")
	var spawns atomic.Int32
	s := newTestSupervisor(t, baseManagedConfig(t, port, tokenFile, &spawns, "--token-file", tokenFile))
	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	first := s.Status()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("second Start: %v", err)
	}
	second := s.Status()
	if spawns.Load() != 1 || first.PID != second.PID || second.State != StateRunning {
		t.Fatalf("idempotent Start broke: spawns=%d first=%+v second=%+v", spawns.Load(), first, second)
	}
	if err := s.Stop(ctx, false); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestConcurrentOperationsRejected(t *testing.T) {
	port := freePort(t)
	tokenFile := filepath.Join(t.TempDir(), "server.token")
	var spawns atomic.Int32
	cfg := baseManagedConfig(t, port, tokenFile, &spawns, "--token-file", tokenFile, "--ready-delay-ms", "300")
	s := newTestSupervisor(t, cfg)
	ctx := context.Background()

	startErr := make(chan error, 1)
	go func() { startErr <- s.Start(ctx) }()
	waitFor(t, 2*time.Second, "state starting", func() bool {
		return s.Status().State == StateStarting
	})
	if err := s.Start(ctx); !errors.Is(err, ErrOperationInProgress) {
		t.Fatalf("concurrent Start err=%v want ErrOperationInProgress", err)
	}
	if err := s.Stop(ctx, false); !errors.Is(err, ErrOperationInProgress) {
		t.Fatalf("concurrent Stop err=%v want ErrOperationInProgress", err)
	}
	if err := s.Restart(ctx, RestartOptions{}); !errors.Is(err, ErrOperationInProgress) {
		t.Fatalf("concurrent Restart err=%v want ErrOperationInProgress", err)
	}
	if err := <-startErr; err != nil {
		t.Fatalf("first Start: %v", err)
	}
	if st := s.Status(); st.State != StateRunning || !st.Ready {
		t.Fatalf("first Start status: %+v", st)
	}
	if err := s.Stop(ctx, false); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestStartupFailureFailsFast(t *testing.T) {
	port := freePort(t)
	tokenFile := filepath.Join(t.TempDir(), "server.token")
	var spawns atomic.Int32
	cfg := baseManagedConfig(t, port, tokenFile, &spawns, "--token-file", tokenFile, "--fail-exit", "1")
	cfg.StartupTimeout = 5 * time.Second
	s := newTestSupervisor(t, cfg)
	ctx := context.Background()
	start := time.Now()
	err := s.Start(ctx)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected startup failure")
	}
	if elapsed > 2*time.Second {
		t.Fatalf("Startup failure took too long: %s", elapsed)
	}
	msg := err.Error()
	if !strings.Contains(msg, "exit code 1") {
		t.Fatalf("error should include exit code: %v", err)
	}
	if !strings.Contains(msg, "simulated startup failure") {
		t.Fatalf("error should include stderr tail: %v", err)
	}
	if strings.Contains(msg, helperToken) {
		t.Fatalf("error leaked token: %v", err)
	}
	st := s.Status()
	if st.State != StateStopped || st.PID != 0 || st.LastError == "" {
		t.Fatalf("unexpected status: %+v", st)
	}
	if strings.Contains(st.LastError, helperToken) {
		t.Fatalf("LastError leaked token: %q", st.LastError)
	}
	if logs := strings.Join(s.Logs(50), "\n"); strings.Contains(logs, helperToken) {
		t.Fatalf("logs leaked token: %q", logs)
	}
}

func TestStartupTimeout(t *testing.T) {
	port := freePort(t)
	tokenFile := filepath.Join(t.TempDir(), "server.token")
	var spawns atomic.Int32
	cfg := baseManagedConfig(t, port, tokenFile, &spawns, "--token-file", tokenFile, "--ready-delay-ms", "10000")
	cfg.StartupTimeout = 250 * time.Millisecond
	cfg.StopGrace = 100 * time.Millisecond
	s := newTestSupervisor(t, cfg)
	ctx := context.Background()

	errCh := make(chan error, 1)
	go func() { errCh <- s.Start(ctx) }()
	var pid int
	waitFor(t, 2*time.Second, "starting pid", func() bool {
		st := s.Status()
		if st.State == StateStarting && st.PID > 0 {
			pid = st.PID
			return true
		}
		return false
	})
	select {
	case err := <-errCh:
		if !errors.Is(err, ErrStartupTimeout) {
			t.Fatalf("err=%v want ErrStartupTimeout", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Start did not time out")
	}
	st := s.Status()
	if st.State != StateStopped || st.PID != 0 {
		t.Fatalf("unexpected status after timeout: %+v", st)
	}
	waitFor(t, 2*time.Second, "timed-out child gone", func() bool { return !processAlive(pid) })
}

func TestRestartBusyBlocked(t *testing.T) {
	port := freePort(t)
	tokenFile := filepath.Join(t.TempDir(), "server.token")
	var spawns atomic.Int32
	cfg := baseManagedConfig(t, port, tokenFile, &spawns, "--token-file", tokenFile)
	cfg.BusyChecker = func(ctx context.Context) (int, error) { return 2, nil }
	s := newTestSupervisor(t, cfg)
	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	pid := s.Status().PID
	err := s.Restart(ctx, RestartOptions{})
	if !errors.Is(err, ErrProcessBusy) {
		t.Fatalf("err=%v want ErrProcessBusy", err)
	}
	var busy *BusyError
	if !errors.As(err, &busy) || busy.BusyCount != 2 {
		t.Fatalf("expected BusyError{2}, got %#v", err)
	}
	st := s.Status()
	if st.State != StateRunning || st.PID != pid || !processAlive(pid) {
		t.Fatalf("busy restart must not stop process: %+v", st)
	}
	if spawns.Load() != 1 {
		t.Fatalf("spawns=%d want 1", spawns.Load())
	}
	if err := s.Stop(ctx, false); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestRestartForceSuccessAndStages(t *testing.T) {
	port := freePort(t)
	tokenFile := filepath.Join(t.TempDir(), "server.token")
	var spawns atomic.Int32
	cfg := baseManagedConfig(t, port, tokenFile, &spawns, "--token-file", tokenFile)
	cfg.BusyChecker = func(ctx context.Context) (int, error) { return 2, nil }
	s := newTestSupervisor(t, cfg)
	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	oldPID := s.Status().PID
	var stages []string
	err := s.Restart(ctx, RestartOptions{
		Force: true,
		OnStage: func(stage, detail string) {
			stages = append(stages, stage)
		},
	})
	if err != nil {
		t.Fatalf("Restart: %v", err)
	}
	want := []string{"stopping", "starting", "probing", "ready"}
	if strings.Join(stages, ",") != strings.Join(want, ",") {
		t.Fatalf("stages=%v want %v", stages, want)
	}
	st := s.Status()
	if st.State != StateRunning || !st.Ready || st.PID <= 0 || st.PID == oldPID {
		t.Fatalf("unexpected status after restart: %+v oldPID=%d", st, oldPID)
	}
	if !processAlive(st.PID) {
		t.Fatalf("new pid %d not alive", st.PID)
	}
	waitFor(t, 2*time.Second, "old pid gone", func() bool { return !processAlive(oldPID) })
	if spawns.Load() != 2 {
		t.Fatalf("spawns=%d want 2", spawns.Load())
	}
	if err := s.Stop(ctx, false); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestCrashAndCircuitBreaker(t *testing.T) {
	port := freePort(t)
	tokenFile := filepath.Join(t.TempDir(), "server.token")
	var spawns atomic.Int32
	var crashMode atomic.Bool
	crashMode.Store(true)
	factory := func(_ context.Context, cfg Config) *exec.Cmd {
		spawns.Add(1)
		args := []string{"-test.run=TestHelperProcess", "--", "--port", strconv.Itoa(cfg.Port), "--host", cfg.Host, "--token-file", tokenFile}
		if crashMode.Load() {
			args = append(args, "--crash-after-ms", "100")
		}
		cmd := exec.Command(os.Args[0], args...)
		cmd.Env = append(os.Environ(), "GO_WANT_HELPER_PROCESS=1")
		return cmd
	}
	cfg := Config{
		Mode:                ModeManaged,
		Port:                port,
		TokenPath:           tokenFile,
		StartupTimeout:      3 * time.Second,
		StopGrace:           300 * time.Millisecond,
		ProbeInterval:       20 * time.Millisecond,
		MaxRestartsInWindow: 2,
		WindowDuration:      time.Minute,
		RestartBackoff:      20 * time.Millisecond,
		AutoRestart:         true,
		Logger:              discardLogger(),
		CommandFactory:      factory,
	}
	s := newTestSupervisor(t, cfg)
	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	waitFor(t, 5*time.Second, "circuit breaker fused", func() bool {
		st := s.Status()
		return st.State == StateFused && st.Fused
	})
	gotSpawns := spawns.Load()
	if gotSpawns != 3 {
		t.Fatalf("spawns=%d want 3 (initial + 2 auto restarts)", gotSpawns)
	}
	st := s.Status()
	if st.RestartCountWindow != 3 {
		t.Fatalf("RestartCountWindow=%d want 3", st.RestartCountWindow)
	}
	// Ensure no further spawns happen while fused.
	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) {
		if spawns.Load() != gotSpawns {
			t.Fatalf("spawned while fused: %d -> %d", gotSpawns, spawns.Load())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := s.ResetCircuit(ctx); err != nil {
		t.Fatalf("ResetCircuit: %v", err)
	}
	if st := s.Status(); st.Fused || st.State != StateStopped {
		t.Fatalf("unexpected status after reset: %+v", st)
	}
	crashMode.Store(false)
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start after reset: %v", err)
	}
	if st := s.Status(); st.State != StateRunning || st.Fused {
		t.Fatalf("unexpected status after manual start: %+v", st)
	}
	if spawns.Load() != gotSpawns+1 {
		t.Fatalf("spawns=%d want %d", spawns.Load(), gotSpawns+1)
	}
	if err := s.Stop(ctx, false); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestCrashOnExitCallbackNoAutoRestart(t *testing.T) {
	port := freePort(t)
	tokenFile := filepath.Join(t.TempDir(), "server.token")
	var spawns atomic.Int32
	cfg := baseManagedConfig(t, port, tokenFile, &spawns, "--token-file", tokenFile, "--crash-after-ms", "80")
	exitCh := make(chan ExitInfo, 1)
	cfg.OnExit = func(info ExitInfo) { exitCh <- info }
	s := newTestSupervisor(t, cfg)
	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	select {
	case info := <-exitCh:
		if info.ExitCode != 1 || info.Expected || info.PID <= 0 {
			t.Fatalf("unexpected exit info: %+v", info)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("OnExit not called")
	}
	waitFor(t, 2*time.Second, "stopped after crash", func() bool {
		st := s.Status()
		return st.State == StateStopped && !st.Ready && st.PID == 0
	})
	st := s.Status()
	if !strings.Contains(st.LastExitReason, "exit code 1") {
		t.Fatalf("LastExitReason=%q", st.LastExitReason)
	}
	if st.RestartCountWindow != 1 || st.Fused {
		t.Fatalf("unexpected circuit state: %+v", st)
	}
	deadline := time.Now().Add(250 * time.Millisecond)
	for time.Now().Before(deadline) {
		if spawns.Load() != 1 {
			t.Fatalf("AutoRestart disabled but spawned again: %d", spawns.Load())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := s.Stop(ctx, false); err != nil {
		t.Fatalf("Stop after crash: %v", err)
	}
}

func TestAdoptModeAdoptsExisting(t *testing.T) {
	ext := startFakeServer(t, "adopt-token-abcdef")
	tokenFile := filepath.Join(t.TempDir(), "server.token")
	if err := os.WriteFile(tokenFile, []byte("adopt-token-abcdef"), 0o600); err != nil {
		t.Fatal(err)
	}
	var spawns atomic.Int32
	cfg := Config{
		Mode:           ModeAdopt,
		Port:           ext.port,
		TokenPath:      tokenFile,
		ProbeInterval:  30 * time.Millisecond,
		StartupTimeout: time.Second,
		Logger:         discardLogger(),
		CommandFactory: helperFactory(&spawns, "--token-file", tokenFile),
	}
	s := newTestSupervisor(t, cfg)
	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	st := s.Status()
	if st.State != StateExternal || !st.Ready || st.PID != 0 || st.Mode != ModeAdopt {
		t.Fatalf("unexpected adopt status: %+v", st)
	}
	if spawns.Load() != 0 {
		t.Fatalf("adopt spawned %d processes", spawns.Load())
	}
	if err := s.Stop(ctx, false); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := metaClient(t, "http://127.0.0.1:"+strconv.Itoa(ext.port), "adopt-token-abcdef"); err != nil {
		t.Fatalf("adopted external server should still be alive: %v", err)
	}
	if err := s.Restart(ctx, RestartOptions{}); !errors.Is(err, ErrExternalManaged) {
		t.Fatalf("adopt restart err=%v want ErrExternalManaged", err)
	}
}

func TestAdoptModeSpawnsWhenNoServer(t *testing.T) {
	port := freePort(t)
	tokenFile := filepath.Join(t.TempDir(), "server.token")
	var spawns atomic.Int32
	cfg := Config{
		Mode:           ModeAdopt,
		Port:           port,
		TokenPath:      tokenFile,
		StartupTimeout: 3 * time.Second,
		StopGrace:      time.Second,
		ProbeInterval:  20 * time.Millisecond,
		Logger:         discardLogger(),
		CommandFactory: helperFactory(&spawns, "--token-file", tokenFile),
	}
	s := newTestSupervisor(t, cfg)
	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	st := s.Status()
	if st.State != StateRunning || !st.Ready || st.PID <= 0 || spawns.Load() != 1 {
		t.Fatalf("unexpected status: %+v spawns=%d", st, spawns.Load())
	}
	pid := st.PID
	if err := s.Stop(ctx, false); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	waitFor(t, 2*time.Second, "adopt-spawned child gone", func() bool { return !processAlive(pid) })
}

func TestManagedPortOccupiedFailsCleanly(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	port := ln.Addr().(*net.TCPAddr).Port
	tokenFile := filepath.Join(t.TempDir(), "server.token")
	var spawns atomic.Int32
	cfg := baseManagedConfig(t, port, tokenFile, &spawns, "--token-file", tokenFile)
	s := newTestSupervisor(t, cfg)
	err = s.Start(context.Background())
	if err == nil || !strings.Contains(err.Error(), "already in use") {
		t.Fatalf("err=%v want port-in-use error", err)
	}
	if spawns.Load() != 0 {
		t.Fatalf("must not spawn when port occupied, spawns=%d", spawns.Load())
	}
	st := s.Status()
	if st.State != StateStopped || !strings.Contains(st.LastError, "already in use") {
		t.Fatalf("unexpected status: %+v", st)
	}
	// The unrelated listener must still be alive.
	conn, derr := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), time.Second)
	if derr != nil {
		t.Fatalf("unrelated listener was killed: %v", derr)
	}
	_ = conn.Close()
}

func TestTokenHotReload(t *testing.T) {
	port := freePort(t)
	tokenFile := filepath.Join(t.TempDir(), "server.token")
	var spawns atomic.Int32
	s := newTestSupervisor(t, baseManagedConfig(t, port, tokenFile, &spawns, "--token-file", tokenFile))
	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if got := s.Token(); got != helperToken {
		t.Fatalf("Token=%q", got)
	}
	if err := os.WriteFile(tokenFile, []byte("rotated-token-456"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := s.Token(); got != "rotated-token-456" {
		t.Fatalf("hot-reloaded Token=%q want rotated-token-456", got)
	}
	if err := s.Stop(ctx, false); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestCheckLivenessAndReadiness(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	if err := CheckLiveness(context.Background(), port); err != nil {
		t.Fatalf("CheckLiveness on live port: %v", err)
	}
	_ = ln.Close()
	waitFor(t, time.Second, "listener closed", func() bool {
		return CheckLiveness(context.Background(), port) != nil
	})

	srv := startFakeServer(t, "probe-token-123456")
	base := "http://127.0.0.1:" + strconv.Itoa(srv.port)
	if err := CheckReadiness(context.Background(), base, "probe-token-123456"); err != nil {
		t.Fatalf("CheckReadiness: %v", err)
	}
	if err := CheckReadiness(context.Background(), base, "wrong-token"); err == nil {
		t.Fatal("CheckReadiness with wrong token should fail")
	}
	if err := CheckReadiness(context.Background(), "http://127.0.0.1:1", "x"); err == nil {
		t.Fatal("CheckReadiness on closed port should fail")
	}
}

func TestWaitTokenReadable(t *testing.T) {
	dir := t.TempDir()
	missing := filepath.Join(dir, "missing.token")
	start := time.Now()
	if _, err := WaitTokenReadable(context.Background(), missing, 100*time.Millisecond); err == nil {
		t.Fatal("expected timeout error for missing token")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("WaitTokenReadable timeout took %s", elapsed)
	}

	path := filepath.Join(dir, "server.token")
	go func() {
		time.Sleep(60 * time.Millisecond)
		_ = os.WriteFile(path, []byte("delayed-token-789\n"), 0o644)
	}()
	tok, err := WaitTokenReadable(context.Background(), path, 2*time.Second)
	if err != nil {
		t.Fatalf("WaitTokenReadable: %v", err)
	}
	if tok != "delayed-token-789" {
		t.Fatalf("token=%q", tok)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("token file permissions=%o want 600", perm)
	}
}

func TestSdNotifyUnixgram(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unixgram not supported in this test on windows")
	}
	path := filepath.Join(t.TempDir(), "notify.sock")
	conn, err := net.ListenUnixgram("unixgram", &net.UnixAddr{Name: path, Net: "unixgram"})
	if err != nil {
		t.Fatalf("ListenUnixgram: %v", err)
	}
	defer conn.Close()
	t.Setenv("NOTIFY_SOCKET", path)

	for _, msg := range []string{"READY=1", "STOPPING=1", "STATUS=probing"} {
		if err := SdNotify(msg); err != nil {
			t.Fatalf("SdNotify(%q): %v", msg, err)
		}
		if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 128)
		n, err := conn.Read(buf)
		if err != nil {
			t.Fatalf("read notify: %v", err)
		}
		if got := string(buf[:n]); got != msg {
			t.Fatalf("notify payload=%q want %q", got, msg)
		}
	}
}

func TestSdNotifyNoSocketAndAddressMapping(t *testing.T) {
	t.Setenv("NOTIFY_SOCKET", "")
	if err := SdNotify("READY=1"); err != nil {
		t.Fatalf("SdNotify without NOTIFY_SOCKET: %v", err)
	}
	if got := NotifySocketName("@abstract"); got != "\x00abstract" {
		t.Fatalf("NotifySocketName(@abstract)=%q", got)
	}
	if got := NotifySocketName("/run/systemd/notify"); got != "/run/systemd/notify" {
		t.Fatalf("NotifySocketName(path)=%q", got)
	}
}

func TestSdNotifyAbstractSocket(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("abstract unix sockets are linux-only")
	}
	name := fmt.Sprintf("@kimigw-test-%d", os.Getpid())
	conn, err := net.ListenUnixgram("unixgram", &net.UnixAddr{Name: name, Net: "unixgram"})
	if err != nil {
		t.Fatalf("ListenUnixgram abstract: %v", err)
	}
	defer conn.Close()
	t.Setenv("NOTIFY_SOCKET", name)
	if err := SdNotify("READY=1"); err != nil {
		t.Fatalf("SdNotify abstract: %v", err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 64)
	n, err := conn.Read(buf)
	if err != nil {
		t.Fatalf("read abstract notify: %v", err)
	}
	if got := string(buf[:n]); got != "READY=1" {
		t.Fatalf("payload=%q", got)
	}
}

func TestNotifyWatchdogTicker(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unixgram not supported on windows")
	}
	path := filepath.Join(t.TempDir(), "watchdog.sock")
	conn, err := net.ListenUnixgram("unixgram", &net.UnixAddr{Name: path, Net: "unixgram"})
	if err != nil {
		t.Fatalf("ListenUnixgram: %v", err)
	}
	defer conn.Close()
	t.Setenv("NOTIFY_SOCKET", path)
	t.Setenv("WATCHDOG_USEC", "40000") // 20ms interval

	ctx, cancel := context.WithCancel(context.Background())
	NotifyWatchdogTicker(ctx)
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 64)
	n, err := conn.Read(buf)
	if err != nil {
		t.Fatalf("no watchdog tick: %v", err)
	}
	if got := string(buf[:n]); got != "WATCHDOG=1" {
		t.Fatalf("watchdog payload=%q", got)
	}
	cancel()
}

func TestConfigValidationAndDefaults(t *testing.T) {
	if _, err := New(Config{Port: 70000}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("port validation err=%v", err)
	}
	if _, err := New(Config{Port: -1}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("negative port err=%v", err)
	}
	if _, err := New(Config{Mode: Mode("bogus")}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("mode validation err=%v", err)
	}
	if _, err := New(Config{Host: "0.0.0.0"}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("non-loopback host err=%v", err)
	}
	if _, err := New(Config{StartupTimeout: -time.Second}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("negative timeout err=%v", err)
	}

	s, err := New(Config{})
	if err != nil {
		t.Fatalf("default New: %v", err)
	}
	defer func() { _ = s.Close(context.Background()) }()
	if s.cfg.Mode != ModeExternal || s.cfg.Port != 58627 || s.cfg.Host != "127.0.0.1" || s.cfg.KimiBinary != "kimi" {
		t.Fatalf("unexpected defaults: %+v", s.cfg)
	}
	if s.cfg.StartupTimeout != 45*time.Second || s.cfg.StopGrace != 10*time.Second || s.cfg.ProbeInterval != 500*time.Millisecond {
		t.Fatalf("unexpected duration defaults: %+v", s.cfg)
	}
	if s.cfg.MaxRestartsInWindow != 5 || s.cfg.WindowDuration != 10*time.Minute {
		t.Fatalf("unexpected circuit defaults: %+v", s.cfg)
	}
	if !strings.HasSuffix(s.tokenPath, filepath.Join(".kimi-code", "server.token")) {
		t.Fatalf("default tokenPath=%q", s.tokenPath)
	}

	s2, err := New(Config{ExtraEnv: []string{"KIMI_CODE_HOME=/tmp/kimi-home-test"}})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = s2.Close(context.Background()) }()
	if s2.tokenPath != filepath.Join("/tmp/kimi-home-test", "server.token") {
		t.Fatalf("tokenPath from ExtraEnv=%q", s2.tokenPath)
	}

	s3, err := New(Config{KimiHomeDir: "/tmp/explicit-home", TokenPath: "/tmp/explicit.token"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = s3.Close(context.Background()) }()
	if s3.tokenPath != "/tmp/explicit.token" {
		t.Fatalf("explicit TokenPath=%q", s3.tokenPath)
	}
	s4, err := New(Config{KimiHomeDir: "/tmp/explicit-home"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = s4.Close(context.Background()) }()
	if s4.tokenPath != filepath.Join("/tmp/explicit-home", "server.token") {
		t.Fatalf("KimiHomeDir tokenPath=%q", s4.tokenPath)
	}
	if !envSliceHasKey(s4.childEnv, "KIMI_CODE_HOME") {
		t.Fatal("KimiHomeDir should be injected into child env as KIMI_CODE_HOME")
	}
}

func TestLogSanitizationAndRing(t *testing.T) {
	line := sanitizeLogLine("token=secret-abc123 Authorization: Bearer eyJhbGciOiJIUzI1NiJ9", "secret-abc123")
	if strings.Contains(line, "secret-abc123") || strings.Contains(line, "eyJhbGciOiJIUzI1NiJ9") {
		t.Fatalf("sanitizeLogLine leaked secret: %q", line)
	}
	if !strings.Contains(line, "[REDACTED]") {
		t.Fatalf("sanitizeLogLine should redact: %q", line)
	}
	long := strings.Repeat("a", maxStoredLogLine+500)
	if got := sanitizeLogLine(long, ""); len(got) > maxStoredLogLine+32 {
		t.Fatalf("long line not truncated: len=%d", len(got))
	}

	ring := newLogRing(5)
	for i := 0; i < 8; i++ {
		ring.append(fmt.Sprintf("line-%d", i))
	}
	got := ring.tail(3)
	want := []string{"line-5", "line-6", "line-7"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("tail(3)=%v want %v", got, want)
	}
	all := ring.tail(0)
	if len(all) != 5 || all[0] != "line-3" {
		t.Fatalf("tail(0)=%v", all)
	}
}

func TestUnusedPortProbeHelper(t *testing.T) {
	// Guard that a freshly allocated port is reported free.
	port := freePort(t)
	if err := CheckLiveness(context.Background(), port); err == nil {
		t.Fatal("expected fresh port to be closed")
	}
}

func TestGoroutineLeakFreeLifecycle(t *testing.T) {
	ignore := goleak.IgnoreCurrent()
	port := freePort(t)
	tokenFile := filepath.Join(t.TempDir(), "server.token")
	var spawns atomic.Int32
	s := newTestSupervisor(t, baseManagedConfig(t, port, tokenFile, &spawns, "--token-file", tokenFile))
	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	_ = s.Logs(10)
	_ = s.Token()
	if err := s.Restart(ctx, RestartOptions{OnStage: func(stage, detail string) {}}); err != nil {
		t.Fatalf("Restart: %v", err)
	}
	if err := s.Stop(ctx, false); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := s.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := goleak.Find(ignore); err != nil {
		t.Fatalf("goroutine leak: %v", err)
	}
}

func TestExternalGoroutineLeakFree(t *testing.T) {
	ignore := goleak.IgnoreCurrent()
	ext := startFakeServer(t, "leak-token-abcdef")
	tokenFile := filepath.Join(t.TempDir(), "server.token")
	if err := os.WriteFile(tokenFile, []byte("leak-token-abcdef"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := Config{
		Mode:          ModeExternal,
		Port:          ext.port,
		TokenPath:     tokenFile,
		ProbeInterval: 30 * time.Millisecond,
		Logger:        discardLogger(),
	}
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := s.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	_ = ext.srv.Close()
	_ = ext.ln.Close()
	if err := goleak.Find(ignore); err != nil {
		t.Fatalf("goroutine leak: %v", err)
	}
}
