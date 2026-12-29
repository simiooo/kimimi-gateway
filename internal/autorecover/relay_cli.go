package autorecover

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	// HookSecretHeader carries the shared secret from hook-relay to Gateway.
	HookSecretHeader = "X-Kimimi-Hook-Secret"
	// HookSecretFileName is the 0600 shared secret file inside the data dir.
	HookSecretFileName = "hook_secret"
	// InternalEndpointFileName stores the loopback endpoint URL written by
	// Gateway serve on startup so hook-relay can find the current port without
	// configuration.
	InternalEndpointFileName = "gateway_internal_endpoint"
	// InternalHookPath is the loopback-only hook event receiver path.
	InternalHookPath = "/internal/hooks/event"
	// HookRelayMaxStdinBytes bounds stdin and response bodies to 1 MiB.
	HookRelayMaxStdinBytes = 1 << 20
	// HookRelayHTTPTimeout is the hard total timeout for hook-relay requests.
	HookRelayHTTPTimeout = 800 * time.Millisecond
	hookSecretNumBytes   = 32
)

// LoadHookSecret reads and trims "<dataDir>/hook_secret". It never creates the
// file; a missing or empty file returns an error.
func LoadHookSecret(dataDir string) ([]byte, error) {
	if strings.TrimSpace(dataDir) == "" {
		return nil, errors.New("autorecover: empty data dir")
	}
	raw, err := os.ReadFile(filepath.Join(dataDir, HookSecretFileName))
	if err != nil {
		return nil, err
	}
	secret := bytes.TrimSpace(raw)
	if len(secret) == 0 {
		return nil, errors.New("autorecover: hook secret file is empty")
	}
	return secret, nil
}

// LoadOrCreateHookSecret returns the shared hook secret, creating a 32-byte
// random hex secret at "<dataDir>/hook_secret" (0600) when absent. Repeated
// calls return the same stable secret.
func LoadOrCreateHookSecret(dataDir string) ([]byte, error) {
	if strings.TrimSpace(dataDir) == "" {
		return nil, errors.New("autorecover: empty data dir")
	}
	if secret, err := LoadHookSecret(dataDir); err == nil && len(secret) > 0 {
		return secret, nil
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, fmt.Errorf("autorecover: create data dir: %w", err)
	}
	path := filepath.Join(dataDir, HookSecretFileName)
	buf := make([]byte, hookSecretNumBytes)
	if _, err := rand.Read(buf); err != nil {
		return nil, fmt.Errorf("autorecover: generate hook secret: %w", err)
	}
	secret := []byte(hex.EncodeToString(buf))
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			if existing, loadErr := LoadHookSecret(dataDir); loadErr == nil && len(existing) > 0 {
				return existing, nil
			}
			if writeErr := os.WriteFile(path, secret, 0o600); writeErr != nil {
				return nil, fmt.Errorf("autorecover: rewrite hook secret: %w", writeErr)
			}
			return secret, nil
		}
		return nil, fmt.Errorf("autorecover: write hook secret: %w", err)
	}
	if _, err := f.Write(secret); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return nil, fmt.Errorf("autorecover: write hook secret: %w", err)
	}
	if err := f.Close(); err != nil {
		return nil, fmt.Errorf("autorecover: close hook secret: %w", err)
	}
	return secret, nil
}

// WriteInternalEndpointFile atomically writes the loopback internal URL to
// "<dataDir>/gateway_internal_endpoint" (0600) so hook-relay can discover the
// Gateway port even when it changes.
func WriteInternalEndpointFile(dataDir, internalURL string) error {
	if strings.TrimSpace(dataDir) == "" {
		return errors.New("autorecover: empty data dir")
	}
	endpoint := strings.TrimSpace(internalURL)
	if endpoint == "" {
		return errors.New("autorecover: empty internal endpoint url")
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return fmt.Errorf("autorecover: create data dir: %w", err)
	}
	dir := dataDir
	tmp, err := os.CreateTemp(dir, ".kimi-gw-endpoint-*.tmp")
	if err != nil {
		return fmt.Errorf("autorecover: create endpoint temp: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.WriteString(endpoint + "\n"); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, filepath.Join(dataDir, InternalEndpointFileName)); err != nil {
		return fmt.Errorf("autorecover: rename endpoint file: %w", err)
	}
	cleanup = false
	return nil
}

// ReadInternalEndpointFile reads the endpoint URL written by
// WriteInternalEndpointFile.
func ReadInternalEndpointFile(dataDir string) (string, error) {
	raw, err := os.ReadFile(filepath.Join(dataDir, InternalEndpointFileName))
	if err != nil {
		return "", err
	}
	endpoint := strings.TrimSpace(string(raw))
	if endpoint == "" {
		return "", errors.New("autorecover: internal endpoint file is empty")
	}
	return endpoint, nil
}

// RunHookRelayCLI implements the `kimi-gateway hook-relay` subcommand. It
// forwards stdin JSON to POST <gateway>/internal/hooks/event with a hard 800ms
// total timeout and is strictly fail-open: any error (missing secret, dead
// port, timeout, non-2xx, invalid JSON, panic) returns exit code 0 and writes
// nothing to stdout or stderr.
//
// Flags: --data-dir (default $KIMI_GATEWAY_DATA_DIR), --url (full internal
// base URL, e.g. http://127.0.0.1:12345), --addr (host:port or URL override).
func RunHookRelayCLI(args []string, stdin io.Reader, stdout io.Writer, stderr io.Writer) (code int) {
	_ = stderr
	code = 0
	defer func() {
		if r := recover(); r != nil {
			code = 0
		}
	}()

	fs := flag.NewFlagSet("hook-relay", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var dataDirFlag, urlFlag, addrFlag string
	fs.StringVar(&dataDirFlag, "data-dir", "", "gateway data directory")
	fs.StringVar(&urlFlag, "url", "", "full internal gateway URL override")
	fs.StringVar(&addrFlag, "addr", "", "internal listen address/URL override")
	if err := fs.Parse(args); err != nil {
		return 0
	}
	dataDir := strings.TrimSpace(dataDirFlag)
	if dataDir == "" {
		dataDir = strings.TrimSpace(os.Getenv("KIMI_GATEWAY_DATA_DIR"))
	}

	baseURL := strings.TrimSpace(urlFlag)
	if baseURL == "" {
		if addr := strings.TrimSpace(addrFlag); addr != "" {
			if strings.HasPrefix(addr, "http://") || strings.HasPrefix(addr, "https://") {
				baseURL = addr
			} else {
				baseURL = "http://" + addr
			}
		}
	}
	if baseURL == "" {
		if dataDir == "" {
			return 0
		}
		endpoint, err := ReadInternalEndpointFile(dataDir)
		if err != nil {
			return 0
		}
		baseURL = endpoint
	}
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if baseURL == "" || dataDir == "" {
		return 0
	}

	if stdin == nil {
		return 0
	}
	body, err := io.ReadAll(io.LimitReader(stdin, HookRelayMaxStdinBytes+1))
	if err != nil || len(body) == 0 || len(body) > HookRelayMaxStdinBytes {
		return 0
	}
	if !json.Valid(body) {
		return 0
	}

	secret, err := LoadHookSecret(dataDir)
	if err != nil || len(secret) == 0 {
		return 0
	}

	ctx, cancel := context.WithTimeout(context.Background(), HookRelayHTTPTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+InternalHookPath, bytes.NewReader(body))
	if err != nil {
		return 0
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(HookSecretHeader, string(secret))

	client := &http.Client{
		Timeout: HookRelayHTTPTimeout,
		Transport: &http.Transport{
			Proxy: nil,
			DialContext: (&net.Dialer{
				Timeout: 300 * time.Millisecond,
			}).DialContext,
			DisableKeepAlives: true,
		},
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, HookRelayMaxStdinBytes))
		return 0
	}
	respBody, err := io.ReadAll(io.LimitReader(resp.Body, HookRelayMaxStdinBytes+1))
	if err != nil || len(respBody) > HookRelayMaxStdinBytes {
		return 0
	}
	respBody = bytes.TrimSpace(respBody)
	if len(respBody) == 0 {
		return 0
	}
	if !json.Valid(respBody) {
		return 0
	}
	// Buffer the entire response locally and write stdout only once at the very
	// end so a failure/panic can never emit partial output.
	if stdout != nil {
		_, _ = stdout.Write(respBody)
	}
	return 0
}
