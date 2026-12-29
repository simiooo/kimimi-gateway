package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/simiooo/kimimi-gateway/internal/auth"
	"github.com/simiooo/kimimi-gateway/internal/autorecover"
	"github.com/simiooo/kimimi-gateway/internal/config"
	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/simiooo/kimimi-gateway/internal/supervisor"
	"github.com/simiooo/kimimi-gateway/internal/version"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	sub := os.Args[1]
	args := os.Args[2:]
	switch sub {
	case "serve":
		fs := flag.NewFlagSet("serve", flag.ContinueOnError)
		cfgPath := fs.String("config", os.Getenv("KIMI_GATEWAY_CONFIG"), "path to config yaml")
		if err := fs.Parse(args); err != nil {
			os.Exit(2)
		}
		cfg, err := config.Load(*cfgPath)
		if err != nil {
			fmt.Fprintln(os.Stderr, "load config:", err)
			os.Exit(1)
		}
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		if err := runServe(ctx, cfg); err != nil {
			fmt.Fprintln(os.Stderr, "serve error:", err)
			os.Exit(1)
		}
	case "version", "--version":
		fmt.Println(version.Version)
	case "hook-relay":
		os.Exit(autorecover.RunHookRelayCLI(args, os.Stdin, os.Stdout, os.Stderr))
	case "create-admin", "pair":
		fmt.Fprintf(os.Stderr, "subcommand %q pending integration workstream\n", sub)
		os.Exit(1)
	default:
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: kimimi-gateway <serve|create-admin|pair|hook-relay|version> [flags]")
}

func runServe(ctx context.Context, cfg config.Config) error {
	dataDir := expandHome(cfg.Server.DataDir)
	if dataDir == "" {
		return errors.New("server.data_dir must not be empty")
	}
	// 1. Process single-instance lock BEFORE opening DB / running migrations / starting River.
	flockHandle, err := store.AcquireDataDirLock(dataDir)
	if err != nil {
		return fmt.Errorf("acquire data dir lock: %w", err)
	}
	defer flockHandle.Unlock()

	// 2. Open store and run migrations (River + Bun).
	db, err := store.Open(ctx, store.Config{
		Driver:       cfg.Database.Driver,
		DSN:          cfg.Database.DSN,
		DataDir:      dataDir,
		MaxOpenConns: cfg.Database.MaxOpenConns,
		MaxIdleConns: cfg.Database.MaxIdleConns,
	})
	if err != nil {
		return fmt.Errorf("open store: %w", err)
	}
	defer db.Close()
	if err := store.RunMigrations(ctx, db); err != nil {
		return fmt.Errorf("run migrations: %w", err)
	}

	// 3. Auth service and handler.
	secret, err := loadOrCreateSecret(filepath.Join(dataDir, "jwt_signing_secret"), 32)
	if err != nil {
		return fmt.Errorf("load jwt signing secret: %w", err)
	}
	tokens, err := auth.NewTokenService(secret, auth.WithAccessTTL(cfg.Auth.AccessTokenTTL), auth.WithRefreshTTL(cfg.Auth.RefreshTokenTTL))
	if err != nil {
		return fmt.Errorf("new token service: %w", err)
	}
	authSvc := auth.NewService(auth.NewSQLRepository(db.Bun()), tokens, auth.WithDataDir(dataDir))
	if _, err := authSvc.EnsureBootstrap(ctx, dataDir); err != nil {
		return fmt.Errorf("ensure bootstrap token: %w", err)
	}
	instanceID, err := loadOrCreateInstanceID(dataDir)
	if err != nil {
		return fmt.Errorf("load gateway_instance_id: %w", err)
	}

	// 4. Cloud-native probes, metrics and public handlers.
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector())
	reg.MustRegister(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	httpRequests := prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "kimimi_gateway",
		Name:      "http_requests_total",
		Help:      "Total HTTP requests processed by kimimi-gateway.",
	}, []string{"method", "path", "status"})
	httpDuration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "kimimi_gateway",
		Name:      "http_request_duration_seconds",
		Help:      "HTTP request latency in seconds.",
		Buckets:   prometheus.DefBuckets,
	}, []string{"method", "path"})
	reg.MustRegister(httpRequests, httpDuration)

	var ready atomic.Bool
	ready.Store(true) // set after migrations succeed; ping checked per request
	mux := chi.NewRouter()
	mux.Use(metricsMiddleware(httpRequests, httpDuration))
	mux.Get("/healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "version": version.Version})
	})
	mux.Get("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if !ready.Load() {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "not_ready", "reason": "bootstrapping"})
			return
		}
		pingCtx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := db.SQLDB().PingContext(pingCtx); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "not_ready", "reason": "database_unreachable"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "ready", "checks": map[string]any{"database": "ok", "migrations": "ok"}})
	})
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.Get("/api/v1/gateway/info", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"code": 0, "msg": "ok",
			"data": map[string]any{
				"gateway_version":             version.Version,
				"gateway_instance_id":         instanceID,
				"sync_protocol_version":       version.SyncProtocolVersion,
				"min_supported_sync_protocol": 1,
			},
		})
	})
	mux.Mount("/", auth.NewHandler(authSvc))

	ln, err := net.Listen("tcp", cfg.Server.ListenAddr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", cfg.Server.ListenAddr, err)
	}
	boundURL := "http://" + ln.Addr().String()
	if err := os.WriteFile(filepath.Join(dataDir, "gateway_internal_endpoint"), []byte(boundURL+"\n"), 0o600); err != nil {
		_ = ln.Close()
		return fmt.Errorf("write internal endpoint file: %w", err)
	}

	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	errCh := make(chan error, 1)
	go func() {
		slog.Info("kimimi-gateway listening", "addr", ln.Addr().String(), "instance_id", instanceID)
		errCh <- srv.Serve(ln)
	}()

	// Cloud-native sd_notify readiness and watchdog support.
	_ = supervisor.SdNotify("READY=1")
	go supervisor.NotifyWatchdogTicker(ctx)

	select {
	case <-ctx.Done():
		_ = supervisor.SdNotify("STOPPING=1")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return srv.Shutdown(shutdownCtx)
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

func metricsMiddleware(counter *prometheus.CounterVec, hist *prometheus.HistogramVec) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
			next.ServeHTTP(sw, r)
			path := r.URL.Path
			if len(path) > 64 {
				path = path[:64]
			}
			counter.WithLabelValues(r.Method, path, fmt.Sprint(sw.status)).Inc()
			hist.WithLabelValues(r.Method, path).Observe(time.Since(start).Seconds())
		})
	}
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (s *statusWriter) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

func loadOrCreateSecret(path string, n int) ([]byte, error) {
	if raw, err := os.ReadFile(path); err == nil && len(strings.TrimSpace(string(raw))) >= n {
		return []byte(strings.TrimSpace(string(raw))), nil
	}
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return nil, err
	}
	encoded := hex.EncodeToString(buf)
	if err := os.WriteFile(path, []byte(encoded+"\n"), 0o600); err != nil {
		return nil, err
	}
	return []byte(encoded), nil
}

func loadOrCreateInstanceID(dataDir string) (string, error) {
	p := filepath.Join(dataDir, "instance.id")
	if raw, err := os.ReadFile(p); err == nil {
		s := strings.TrimSpace(string(raw))
		if s != "" {
			return s, nil
		}
	}
	id := fmt.Sprintf("gw_%d_%s", time.Now().UnixMilli(), hex.EncodeToString(mustRand(4)))
	if err := os.WriteFile(p, []byte(id+"\n"), 0o600); err != nil {
		return "", err
	}
	return id, nil
}

func mustRand(n int) []byte {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return b
}

func expandHome(p string) string {
	if strings.HasPrefix(p, "~/") {
		if home, err := os.UserHomeDir(); err == nil {
			return filepath.Join(home, p[2:])
		}
	}
	return p
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
