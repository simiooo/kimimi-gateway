// Package kapharness starts an isolated `kimi web` (kap-server) process backed by
// a local faux LLM server. It never reads the real user ~/.kimi-code directory and
// never makes external paid LLM calls.
package kapharness

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/simiooo/kimimi-gateway/internal/testutil/fauxllm"
	"github.com/simiooo/kimimi-gateway/internal/upstream"
)

type Options struct {
	KimiBinary string
	ExtraEnv   map[string]string
	ConfigTOML string // extra TOML appended after faux provider/model block
}

type Harness struct {
	RootDir    string
	KimiHome   string
	UserHome   string
	Workspace  string
	BaseURL    string
	Faux       *fauxllm.Server
	Tokens     *upstream.FileTokenSource
	Client     *upstream.Client
	configPath string
	cmd        *exec.Cmd
	mu         sync.Mutex
	logBuf     *boundedBuffer
	closeOnce  sync.Once
}

type boundedBuffer struct {
	mu    sync.Mutex
	limit int
	buf   bytes.Buffer
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := len(p)
	if b.buf.Len()+len(p) > b.limit {
		keep := b.limit - len(p)
		if keep < 0 {
			keep = 0
		}
		old := b.buf.Bytes()
		b.buf.Reset()
		b.buf.Write(old[len(old)-keep:])
	}
	b.buf.Write(p)
	return n, nil
}

func (b *boundedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.buf.String()
	// Redact bearer-like tokens defensively in diagnostic output.
	lines := strings.Split(s, "\n")
	for i, l := range lines {
		if idx := strings.Index(strings.ToLower(l), "bearer "); idx >= 0 {
			lines[i] = l[:idx+7] + "***"
		}
		if idx := strings.Index(l, "#token="); idx >= 0 {
			end := strings.IndexAny(l[idx+7:], " \t")
			if end < 0 {
				lines[i] = l[:idx+7] + "***"
			} else {
				lines[i] = l[:idx+7] + "***" + l[idx+7+end:]
			}
		}
	}
	return strings.Join(lines, "\n")
}

func FindKimiBinary(override string) (string, error) {
	if override != "" {
		return override, nil
	}
	if v := strings.TrimSpace(os.Getenv("KIMI_BINARY")); v != "" {
		return v, nil
	}
	if p, err := exec.LookPath("kimi"); err == nil {
		return p, nil
	}
	if home, err := os.UserHomeDir(); err == nil {
		cand := filepath.Join(home, ".local", "node", "bin", "kimi")
		if st, err := os.Stat(cand); err == nil && !st.IsDir() {
			return cand, nil
		}
	}
	return "", errors.New("kimi binary not found; set KIMI_BINARY")
}

func reservePort() (int, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port, nil
}

func Start(ctx context.Context, opts Options) (*Harness, error) {
	bin, err := FindKimiBinary(opts.KimiBinary)
	if err != nil {
		return nil, err
	}
	root, err := os.MkdirTemp("", "kimimi-e2e-")
	if err != nil {
		return nil, err
	}
	h := &Harness{
		RootDir:  root,
		KimiHome: filepath.Join(root, "kimi-home"),
		UserHome: filepath.Join(root, "home"),
		logBuf:   &boundedBuffer{limit: 256 * 1024},
	}
	cleanupOnErr := func(e error) (*Harness, error) {
		_ = h.Close()
		return nil, e
	}
	for _, d := range []string{h.KimiHome, h.UserHome} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			return cleanupOnErr(err)
		}
	}
	ws, err := os.MkdirTemp("", "kimimi-e2e-ws-")
	if err != nil {
		return cleanupOnErr(err)
	}
	h.Workspace = ws

	h.Faux = fauxllm.NewServer()
	cfg := fmt.Sprintf(`default_model = "faux/test-model"
default_permission_mode = "yolo"

[providers.faux]
type = "openai"
base_url = %q
api_key = "local-faux-key"

[models."faux/test-model"]
provider = "faux"
model = "faux-test-model"
max_context_size = 131072
capabilities = ["tool_use", "thinking", "image_in"]
`, h.Faux.BaseURL())
	if opts.ConfigTOML != "" {
		cfg += "\n" + opts.ConfigTOML + "\n"
	}
	h.configPath = filepath.Join(h.KimiHome, "config.toml")
	if err := os.WriteFile(h.configPath, []byte(cfg), 0o600); err != nil {
		return cleanupOnErr(err)
	}

	var port int
	var lastErr error
	var stderr = io.Writer(h.logBuf)
	for attempt := 0; attempt < 5; attempt++ {
		port, err = reservePort()
		if err != nil {
			return cleanupOnErr(err)
		}
		baseURL := fmt.Sprintf("http://127.0.0.1:%d", port)
		cmd := exec.Command(bin, "web", "--port", fmt.Sprint(port), "--host", "127.0.0.1", "--no-open", "--log-level", "warn")
		cmd.Dir = h.Workspace
		cmd.Env = []string{
			"PATH=" + os.Getenv("PATH"),
			"HOME=" + h.UserHome,
			"KIMI_CODE_HOME=" + h.KimiHome,
			"TMPDIR=/tmp",
			"NO_COLOR=1",
			"CI=1",
		}
		for k, v := range opts.ExtraEnv {
			cmd.Env = append(cmd.Env, k+"="+v)
		}
		configureProc(cmd)
		cmd.Stdout = h.logBuf
		cmd.Stderr = stderr
		if err := cmd.Start(); err != nil {
			lastErr = err
			continue
		}
		h.cmd = cmd
		h.BaseURL = baseURL
		tokenPath := filepath.Join(h.KimiHome, "server.token")
		deadline := time.Now().Add(30 * time.Second)
		for time.Now().Before(deadline) {
			if _, err := os.Stat(tokenPath); err == nil {
				h.Tokens = upstream.NewFileTokenSource(tokenPath)
				tok, terr := h.Tokens.Token()
				if terr == nil && tok != "" {
					req, _ := http.NewRequest(http.MethodGet, baseURL+"/api/v1/meta", nil)
					req.Header.Set("Authorization", "Bearer "+tok)
					hc := &http.Client{Timeout: 3 * time.Second}
					resp, derr := hc.Do(req)
					if derr == nil {
						_, _ = io.Copy(io.Discard, resp.Body)
						resp.Body.Close()
						if resp.StatusCode == http.StatusOK {
							cl, cerr := upstream.NewClient(baseURL, h.Tokens)
							if cerr != nil {
								return cleanupOnErr(cerr)
							}
							h.Client = cl
							return h, nil
						}
					}
				}
			}
			select {
			case <-ctx.Done():
				return cleanupOnErr(ctx.Err())
			case <-time.After(150 * time.Millisecond):
			}
		}
		lastErr = fmt.Errorf("kap-server did not become ready at %s", baseURL)
		terminateGroup(cmd.Process.Pid, true)
		_ = cmd.Wait()
		h.cmd = nil
	}
	return cleanupOnErr(fmt.Errorf("%w\nlogs:\n%s", lastErr, h.logBuf.String()))
}

func (h *Harness) Close() error {
	var err error
	h.closeOnce.Do(func() {
		if h.Client != nil {
			h.Client.Close()
		}
		if h.cmd != nil && h.cmd.Process != nil {
			pid := h.cmd.Process.Pid
			terminateGroup(pid, true)
			done := make(chan error, 1)
			go func() { done <- h.cmd.Wait() }()
			select {
			case <-done:
			case <-time.After(8 * time.Second):
				terminateGroup(pid, false)
				select {
				case <-done:
				case <-time.After(3 * time.Second):
				}
			}
		}
		if h.Faux != nil {
			h.Faux.Close()
		}
		_ = os.RemoveAll(h.RootDir)
		_ = os.RemoveAll(h.Workspace)
	})
	return err
}

// Logs returns sanitized recent server output for test failure diagnostics.
func (h *Harness) Logs() string {
	return h.logBuf.String()
}

// DoJSON performs an upstream JSON request and returns data or an error with code/msg.
func (h *Harness) DoJSON(ctx context.Context, method, path string, body any) (json.RawMessage, error) {
	var raw []byte
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		raw = b
	}
	resp, err := h.Client.Do(ctx, method, path, raw, nil)
	if err != nil {
		return nil, err
	}
	if resp.Code != 0 {
		return nil, fmt.Errorf("%s %s failed: http=%d code=%d msg=%s body=%s", method, path, resp.HTTPStatus, resp.Code, resp.Msg, string(resp.RawBody))
	}
	return resp.Data, nil
}
