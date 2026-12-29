package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/simiooo/kimimi-gateway/internal/config"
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
	case "create-admin", "pair", "hook-relay":
		fmt.Fprintf(os.Stderr, "subcommand %q pending implementation in module workstream\n", sub)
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
	instanceID, err := loadOrCreateInstanceID(cfg.Server.DataDir)
	if err != nil {
		return fmt.Errorf("load gateway_instance_id: %w", err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "version": version.Version})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": "ready", "stage": "bootstrap"})
	})
	mux.HandleFunc("GET /api/v1/gateway/info", func(w http.ResponseWriter, r *http.Request) {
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
	srv := &http.Server{
		Addr:              cfg.Server.ListenAddr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	errCh := make(chan error, 1)
	go func() {
		slog.Info("kimimi-gateway listening", "addr", cfg.Server.ListenAddr, "instance_id", instanceID)
		errCh <- srv.ListenAndServe()
	}()
	select {
	case <-ctx.Done():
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

func loadOrCreateInstanceID(dataDir string) (string, error) {
	dir := expandHome(dataDir)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	p := filepath.Join(dir, "instance.id")
	if raw, err := os.ReadFile(p); err == nil {
		s := strings.TrimSpace(string(raw))
		if s != "" {
			return s, nil
		}
	}
	id := fmt.Sprintf("gw_%d_%x", time.Now().UnixMilli(), os.Getpid())
	if err := os.WriteFile(p, []byte(id+"\n"), 0o600); err != nil {
		return "", err
	}
	return id, nil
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
