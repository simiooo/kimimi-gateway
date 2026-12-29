package e2e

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
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/simiooo/kimimi-gateway/internal/auth"
	"github.com/simiooo/kimimi-gateway/internal/config"
	"github.com/simiooo/kimimi-gateway/internal/httpapi"
	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/simiooo/kimimi-gateway/internal/testutil/kapharness"
)

type gwEnvelope struct {
	Code      int            `json:"code"`
	Msg       string         `json:"msg"`
	Data      map[string]any `json:"data"`
	RequestID string         `json:"request_id"`
	Details   map[string]any `json:"details"`
}

type gwEnv struct {
	t          *testing.T
	ctx        context.Context
	h          *kapharness.Harness
	app        *httpapi.App
	srv        *httptest.Server
	baseURL    string
	wsURL      string
	adminToken string
	dataDir    string
	httpClient *http.Client
	readStore  *store.Store
	closeOnce  sync.Once
}

func requireKIME2E(t *testing.T) {
	t.Helper()
	if os.Getenv("KIMI_E2E") != "1" {
		t.Skip("set KIMI_E2E=1 to run real kap-server E2E")
	}
}

func startGatewayEnv(t *testing.T, ctx context.Context) *gwEnv {
	t.Helper()
	h, err := kapharness.Start(ctx, kapharness.Options{})
	if err != nil {
		t.Fatalf("start kap-server harness: %v", err)
	}
	t.Cleanup(func() { _ = h.Close() })

	cfg := config.Default()
	cfg.Server.DataDir = t.TempDir()
	cfg.Server.ListenAddr = "127.0.0.1:0"
	cfg.Database.Driver = "sqlite"
	cfg.Database.MaxOpenConns = 1
	cfg.Upstream.BaseURL = h.BaseURL
	cfg.Upstream.HomeDir = h.KimiHome
	cfg.Upstream.WSShards = 2
	cfg.Supervisor.Mode = "external"
	cfg.Projects.AllowedParentRoots = []string{filepath.Dir(h.Workspace), h.Workspace}

	app, err := httpapi.NewApp(ctx, cfg)
	if err != nil {
		t.Fatalf("httpapi.NewApp: %v\nlogs:\n%s", err, h.Logs())
	}
	srv := httptest.NewServer(app.Handler())
	if err := app.Start(ctx); err != nil {
		t.Fatalf("app.Start: %v\nlogs:\n%s", err, h.Logs())
	}
	pollUntil(t, 10*time.Second, 25*time.Millisecond, "gateway app ready", func() bool { return app.Ready() })

	e := &gwEnv{
		t:          t,
		ctx:        ctx,
		h:          h,
		app:        app,
		srv:        srv,
		baseURL:    srv.URL,
		wsURL:      "ws" + strings.TrimPrefix(srv.URL, "http") + "/api/v1/ws",
		dataDir:    cfg.Server.DataDir,
		httpClient: &http.Client{Transport: &http.Transport{Proxy: nil}, Timeout: 45 * time.Second},
	}

	bootTokenRaw, err := os.ReadFile(filepath.Join(cfg.Server.DataDir, auth.BootstrapTokenFilename))
	if err != nil {
		t.Fatalf("read bootstrap token: %v", err)
	}
	st, raw, env := e.do(http.MethodPost, "/api/v1/auth/bootstrap", "", nil, map[string]any{
		"token":       strings.TrimSpace(string(bootTokenRaw)),
		"username":    "e2e-admin",
		"password":    "admin-strong-pass-1",
		"device_name": "e2e",
	})
	if st != http.StatusOK {
		t.Fatalf("bootstrap: status=%d body=%s", st, raw)
	}
	tok, _ := env.Data["access_token"].(string)
	if tok == "" {
		t.Fatalf("bootstrap returned no token: %s", raw)
	}
	e.adminToken = tok
	t.Cleanup(e.close)
	return e
}

// close shuts the gateway app and HTTP test server down, asserting the close
// completes within the bounded timeout.
func (e *gwEnv) close() {
	e.closeOnce.Do(func() {
		start := time.Now()
		err := e.app.Close()
		elapsed := time.Since(start)
		if err != nil {
			e.t.Errorf("app.Close: %v", err)
		}
		if elapsed > 15*time.Second {
			e.t.Errorf("app.Close took %v (>15s)", elapsed)
		}
		e.srv.Close()
	})
}

// syncChannelSeq reads the persisted channel head sequence for (session, agent)
// from the Gateway SQLite DB. Used only to wait until upstream frames have been
// ingested before exercising a reconnect-cursor handshake.
func (e *gwEnv) syncChannelSeq(sid, aid string) int64 {
	e.t.Helper()
	if e.readStore == nil {
		st, err := store.Open(e.ctx, store.Config{Driver: "sqlite", DataDir: e.dataDir, MaxOpenConns: 1})
		if err != nil {
			e.t.Fatalf("open gateway db for cursor poll: %v", err)
		}
		e.readStore = st
		e.t.Cleanup(func() { _ = st.Close() })
	}
	var seq int64
	err := e.readStore.SQLDB().QueryRowContext(e.ctx,
		`SELECT current_seq FROM sync_channels WHERE session_id = ? AND agent_id = ?`, sid, aid).Scan(&seq)
	if err != nil {
		return 0
	}
	return seq
}

func (e *gwEnv) do(method, path, token string, headers map[string]string, body any) (int, []byte, gwEnvelope) {
	e.t.Helper()
	var reader io.Reader
	switch v := body.(type) {
	case nil:
	case []byte:
		reader = bytes.NewReader(v)
	case string:
		reader = strings.NewReader(v)
	default:
		b, err := json.Marshal(v)
		if err != nil {
			e.t.Fatalf("marshal request body: %v", err)
		}
		reader = bytes.NewReader(b)
	}
	rawURL := path
	if !strings.HasPrefix(path, "http://") && !strings.HasPrefix(path, "https://") {
		rawURL = e.baseURL + path
	}
	req, err := http.NewRequestWithContext(e.ctx, method, rawURL, reader)
	if err != nil {
		e.t.Fatalf("new request: %v", err)
	}
	if body != nil {
		if _, isBytes := body.([]byte); !isBytes {
			req.Header.Set("Content-Type", "application/json")
		}
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := e.httpClient.Do(req)
	if err != nil {
		e.t.Fatalf("%s %s: %v", method, rawURL, err)
	}
	raw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	var env gwEnvelope
	_ = json.Unmarshal(raw, &env)
	return resp.StatusCode, raw, env
}

func (e *gwEnv) rawHTTP(method, rawURL string, token string, headers map[string]string, body []byte) (int, http.Header, []byte) {
	e.t.Helper()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	if !strings.HasPrefix(rawURL, "http://") && !strings.HasPrefix(rawURL, "https://") {
		rawURL = e.baseURL + rawURL
	}
	req, err := http.NewRequestWithContext(e.ctx, method, rawURL, reader)
	if err != nil {
		e.t.Fatalf("new request: %v", err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := e.httpClient.Do(req)
	if err != nil {
		e.t.Fatalf("%s %s: %v", method, rawURL, err)
	}
	raw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode, resp.Header.Clone(), raw
}

func pollUntil(t *testing.T, timeout, step time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", timeout, what)
		}
		time.Sleep(step)
	}
}

func (e *gwEnv) createUpstreamWorkspace(name string) string {
	e.t.Helper()
	raw, err := e.h.DoJSON(e.ctx, http.MethodPost, "/workspaces", map[string]any{
		"root": e.h.Workspace,
		"name": name,
	})
	if err != nil {
		e.t.Fatalf("create upstream workspace: %v\nlogs:\n%s", err, e.h.Logs())
	}
	var ws struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(raw, &ws); err != nil || ws.ID == "" {
		e.t.Fatalf("decode workspace id: %v raw=%s", err, string(raw))
	}
	return ws.ID
}

func (e *gwEnv) createGatewaySession(wsID, draftULID, title string) string {
	e.t.Helper()
	body := map[string]any{
		"draft_ulid":     draftULID,
		"workspace_id":   wsID,
		"workspace_root": e.h.Workspace,
		"title":          title,
	}
	headers := map[string]string{"Idempotency-Key": draftULID}
	deadline := time.Now().Add(30 * time.Second)
	for {
		st, raw, env := e.do(http.MethodPost, "/api/v1/sessions", e.adminToken, headers, body)
		if st != http.StatusOK && st != http.StatusAccepted {
			e.t.Fatalf("create session: status=%d body=%s\nlogs:\n%s", st, raw, e.h.Logs())
		}
		if sid, ok := env.Data["session_id"].(string); ok && sid != "" {
			return sid
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("session creation timed out; last body=%s\nlogs:\n%s", raw, e.h.Logs())
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (e *gwEnv) waitOutboxSubmitted(promptID string) {
	e.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		st, raw, env := e.do(http.MethodGet, "/api/v1/outbox/"+promptID, e.adminToken, nil, nil)
		if st == http.StatusOK {
			ds, _ := env.Data["delivery_state"].(string)
			if ds == "submitted" {
				return
			}
			if ds == "failed" {
				e.t.Fatalf("delivery %s failed: %s", promptID, raw)
			}
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("timed out waiting for outbox %s submitted; last status=%d body=%s", promptID, st, raw)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (e *gwEnv) commitPrompt(sid, promptID, text, delivery string) gwEnvelope {
	e.t.Helper()
	body := map[string]any{
		"prompt_id":      promptID,
		"payload_source": "fixed_payload",
		"agent_id":       "main",
		"content":        []map[string]any{{"type": "text", "text": text}},
	}
	if delivery != "" {
		body["delivery"] = delivery
	}
	st, raw, env := e.do(http.MethodPost, "/api/v1/sessions/"+sid+"/prompts:commit", e.adminToken,
		map[string]string{"Idempotency-Key": promptID}, body)
	if st != http.StatusOK && st != http.StatusAccepted {
		e.t.Fatalf("commit prompt %s: status=%d body=%s\nlogs:\n%s", promptID, st, raw, e.h.Logs())
	}
	if st == http.StatusAccepted {
		e.waitOutboxSubmitted(promptID)
		return env
	}
	if state, _ := env.Data["state"].(string); state != "submitted" {
		e.t.Fatalf("commit prompt %s state=%q body=%s", promptID, state, raw)
	}
	return env
}

func (e *gwEnv) upstreamPrompts(sid string) (map[string]any, []map[string]any) {
	e.t.Helper()
	raw, err := e.h.DoJSON(e.ctx, http.MethodGet, "/sessions/"+sid+"/prompts", nil)
	if err != nil {
		e.t.Fatalf("get upstream prompts: %v\nlogs:\n%s", err, e.h.Logs())
	}
	var payload struct {
		Active map[string]any   `json:"active"`
		Queued []map[string]any `json:"queued"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		e.t.Fatalf("decode upstream prompts: %v raw=%s", err, string(raw))
	}
	return payload.Active, payload.Queued
}

func (e *gwEnv) upstreamTurns(sid string) []map[string]any {
	e.t.Helper()
	raw, err := e.h.DoJSON(e.ctx, http.MethodGet, "/sessions/"+sid+"/agents/main/turns?page_size=20", nil)
	if err != nil {
		e.t.Fatalf("get upstream turns: %v\nlogs:\n%s", err, e.h.Logs())
	}
	var page struct {
		Turns []map[string]any `json:"turns"`
	}
	if err := json.Unmarshal(raw, &page); err != nil {
		e.t.Fatalf("decode upstream turns: %v raw=%s", err, string(raw))
	}
	return page.Turns
}

func (e *gwEnv) waitTurnCountDone(sid string, minTurns int, timeout time.Duration) []map[string]any {
	e.t.Helper()
	deadline := time.Now().Add(timeout)
	var last []map[string]any
	for {
		last = e.upstreamTurns(sid)
		if len(last) >= minTurns {
			allDone := true
			for _, tn := range last {
				if s, _ := tn["status"].(string); s == "running" {
					allDone = false
					break
				}
			}
			if allDone {
				return last
			}
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("timed out waiting for %d completed turns, got %d\nlogs:\n%s", minTurns, len(last), e.h.Logs())
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (e *gwEnv) waitFauxRequests(n int64, timeout time.Duration) {
	e.t.Helper()
	pollUntil(e.t, timeout, 50*time.Millisecond, "faux LLM request count", func() bool {
		return e.h.Faux.RequestCount() >= n
	})
}

type wsOut struct {
	Type      string `json:"type"`
	RequestID string `json:"request_id,omitempty"`
	Channel   string `json:"channel"`
	Payload   any    `json:"payload,omitempty"`
	Bin       []byte `json:"bin,omitempty"`
}

type wsFrame struct {
	Type      string          `json:"type"`
	RequestID string          `json:"request_id,omitempty"`
	Channel   string          `json:"channel"`
	Payload   json.RawMessage `json:"payload,omitempty"`
	Bin       []byte          `json:"bin,omitempty"`
}

func (f wsFrame) payloadMap() map[string]any {
	m := map[string]any{}
	if len(f.Payload) > 0 {
		_ = json.Unmarshal(f.Payload, &m)
	}
	return m
}

func (f wsFrame) summary() string {
	m := f.payloadMap()
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	b, _ := json.Marshal(m)
	if len(b) > 240 {
		b = append(b[:240], []byte("...")...)
	}
	return f.Type + " req=" + f.RequestID + " ch=" + f.Channel + " bin=" + itoa(len(f.Bin)) + " payload=" + string(b)
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

type wsClient struct {
	name   string
	conn   *websocket.Conn
	cancel context.CancelFunc
	frames chan wsFrame
	mu     sync.Mutex
	seen   []wsFrame
	err    error
}

func (e *gwEnv) dialWS(token, name string) *wsClient {
	e.t.Helper()
	dctx, dcancel := context.WithTimeout(e.ctx, 10*time.Second)
	defer dcancel()
	conn, _, err := websocket.Dial(dctx, e.wsURL, &websocket.DialOptions{
		HTTPHeader:   http.Header{"Authorization": []string{"Bearer " + token}},
		Subprotocols: []string{"kimi-code.v1"},
	})
	if err != nil {
		e.t.Fatalf("ws dial %s: %v\nlogs:\n%s", name, err, e.h.Logs())
	}
	rctx, cancel := context.WithCancel(context.Background())
	c := &wsClient{name: name, conn: conn, cancel: cancel, frames: make(chan wsFrame, 2048)}
	go func() {
		defer close(c.frames)
		for {
			_, data, rerr := conn.Read(rctx)
			if rerr != nil {
				c.mu.Lock()
				c.err = rerr
				c.mu.Unlock()
				return
			}
			var f wsFrame
			if json.Unmarshal(data, &f) != nil {
				continue
			}
			c.mu.Lock()
			c.seen = append(c.seen, f)
			c.mu.Unlock()
			select {
			case c.frames <- f:
			case <-rctx.Done():
				return
			}
		}
	}()
	e.t.Cleanup(func() {
		cancel()
		_ = conn.CloseNow()
	})
	return c
}

func (c *wsClient) send(env wsOut) {
	c.sendFatal(nil, env)
}

func (c *wsClient) sendFatal(t *testing.T, env wsOut) {
	raw, err := json.Marshal(env)
	if err != nil {
		if t != nil {
			t.Fatalf("marshal ws envelope: %v", err)
		}
		return
	}
	wctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.conn.Write(wctx, websocket.MessageText, raw); err != nil {
		if t != nil {
			t.Fatalf("ws write %s: %v", c.name, err)
		}
	}
}

func (c *wsClient) write(env wsOut) error {
	raw, err := json.Marshal(env)
	if err != nil {
		return err
	}
	wctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return c.conn.Write(wctx, websocket.MessageText, raw)
}

func (c *wsClient) closeNow() {
	c.cancel()
	_ = c.conn.CloseNow()
}

func (c *wsClient) waitFrame(ctx context.Context, timeout time.Duration, pred func(wsFrame) bool) (wsFrame, error) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case f, ok := <-c.frames:
			if !ok {
				c.mu.Lock()
				err := c.err
				c.mu.Unlock()
				return wsFrame{}, &wsWaitError{name: c.name, what: "channel closed", err: err}
			}
			if pred(f) {
				return f, nil
			}
		case <-timer.C:
			return wsFrame{}, &wsWaitError{name: c.name, what: "timeout", seen: c.recentSeen(12)}
		case <-ctx.Done():
			return wsFrame{}, &wsWaitError{name: c.name, what: "context done", err: ctx.Err(), seen: c.recentSeen(12)}
		}
	}
}

func (c *wsClient) recentSeen(n int) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	start := len(c.seen) - n
	if start < 0 {
		start = 0
	}
	out := make([]string, 0, len(c.seen)-start)
	for _, f := range c.seen[start:] {
		out = append(out, f.summary())
	}
	return out
}

type wsWaitError struct {
	name string
	what string
	err  error
	seen []string
}

func (e *wsWaitError) Error() string {
	var sb strings.Builder
	sb.WriteString("ws client " + e.name + " wait " + e.what)
	if e.err != nil {
		sb.WriteString(": " + e.err.Error())
	}
	if len(e.seen) > 0 {
		sb.WriteString("\nrecent frames:\n")
		for _, s := range e.seen {
			sb.WriteString("  " + s + "\n")
		}
	}
	return sb.String()
}

func (e *gwEnv) mustWaitFrame(c *wsClient, timeout time.Duration, what string, pred func(wsFrame) bool) wsFrame {
	e.t.Helper()
	f, err := c.waitFrame(e.ctx, timeout, pred)
	if err != nil {
		e.t.Fatalf("wait %s on ws %s: %v\nlogs:\n%s", what, c.name, err, e.h.Logs())
	}
	return f
}

func containsAny(s string, needles ...string) bool {
	for _, n := range needles {
		if n != "" && strings.Contains(s, n) {
			return true
		}
	}
	return false
}
