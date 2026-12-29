package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/simiooo/kimimi-gateway/internal/auth"
	"github.com/simiooo/kimimi-gateway/internal/config"
	"github.com/simiooo/kimimi-gateway/internal/httpapi"
	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/simiooo/kimimi-gateway/internal/testutil/kapharness"
)

type e2eEnvelope struct {
	Code      int            `json:"code"`
	Msg       string         `json:"msg"`
	Data      map[string]any `json:"data"`
	RequestID string         `json:"request_id"`
	Details   map[string]any `json:"details"`
}

func e2eRequest(t *testing.T, method, rawURL, token string, headers map[string]string, body any) (int, []byte, e2eEnvelope) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		reader = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, rawURL, reader)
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
	client := &http.Client{Transport: &http.Transport{Proxy: nil}, Timeout: 45 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, rawURL, err)
	}
	raw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	var env e2eEnvelope
	_ = json.Unmarshal(raw, &env)
	return resp.StatusCode, raw, env
}

func pollUntil(t *testing.T, timeout time.Duration, step time.Duration, what string, cond func() bool) {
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

func TestRealKapServerAssembledGatewayE2E(t *testing.T) {
	if os.Getenv("KIMI_E2E") != "1" {
		t.Skip("set KIMI_E2E=1 to run real kap-server E2E")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()

	h, err := kapharness.Start(ctx, kapharness.Options{})
	if err != nil {
		t.Fatalf("start kap-server harness: %v", err)
	}
	defer func() { _ = h.Close() }()

	cfg := config.Default()
	cfg.Server.DataDir = t.TempDir()
	cfg.Server.ListenAddr = "127.0.0.1:0"
	cfg.Database.MaxOpenConns = 1
	cfg.Upstream.BaseURL = h.BaseURL
	cfg.Upstream.HomeDir = h.KimiHome
	cfg.Upstream.WSShards = 2
	cfg.Supervisor.Mode = "external"
	cfg.Projects.AllowedParentRoots = []string{h.Workspace}

	app, err := httpapi.NewApp(ctx, cfg)
	if err != nil {
		t.Fatalf("httpapi.NewApp: %v\nlogs:\n%s", err, h.Logs())
	}
	srv := httptest.NewServer(app.Handler())
	closedApp := false
	defer func() {
		if !closedApp {
			_ = app.Close()
		}
		srv.Close()
	}()
	if err := app.Start(ctx); err != nil {
		t.Fatalf("app.Start: %v", err)
	}
	pollUntil(t, 10*time.Second, 20*time.Millisecond, "app ready", func() bool { return app.Ready() })

	// Probes.
	st, raw, _ := e2eRequest(t, http.MethodGet, srv.URL+"/healthz", "", nil, nil)
	if st != http.StatusOK {
		t.Fatalf("healthz: %d %s", st, raw)
	}
	st, raw, _ = e2eRequest(t, http.MethodGet, srv.URL+"/readyz", "", nil, nil)
	if st != http.StatusOK {
		t.Fatalf("readyz: %d %s", st, raw)
	}

	// Bootstrap admin.
	bootTokenRaw, err := os.ReadFile(filepath.Join(cfg.Server.DataDir, auth.BootstrapTokenFilename))
	if err != nil {
		t.Fatalf("read bootstrap token: %v", err)
	}
	st, raw, env := e2eRequest(t, http.MethodPost, srv.URL+"/api/v1/auth/bootstrap", "", nil, map[string]any{
		"token":       strings.TrimSpace(string(bootTokenRaw)),
		"username":    "e2e-admin",
		"password":    "admin-strong-pass-1",
		"device_name": "e2e",
	})
	if st != http.StatusOK {
		t.Fatalf("bootstrap: status=%d body=%s", st, raw)
	}
	adminToken, _ := env.Data["access_token"].(string)
	if adminToken == "" {
		t.Fatalf("bootstrap returned no token: %s", raw)
	}

	// Admin creates a one-time member invite, member registers.
	st, raw, env = e2eRequest(t, http.MethodPost, srv.URL+"/api/v1/admin/invites", adminToken, nil, map[string]any{
		"system_role":    "member",
		"max_uses":       1,
		"expires_in_sec": 900,
	})
	if st != http.StatusOK {
		t.Fatalf("create invite: status=%d body=%s", st, raw)
	}
	inviteCode, _ := env.Data["code"].(string)
	if inviteCode == "" {
		t.Fatalf("invite response missing code: %s", raw)
	}
	st, raw, env = e2eRequest(t, http.MethodPost, srv.URL+"/api/v1/auth/register", "", nil, map[string]any{
		"invite_code": inviteCode,
		"username":    "e2e-member",
		"password":    "member-strong-pass-1",
		"device_name": "e2e-member",
	})
	if st != http.StatusOK {
		t.Fatalf("register member: status=%d body=%s", st, raw)
	}
	memberToken, _ := env.Data["access_token"].(string)
	if memberToken == "" {
		t.Fatalf("register returned no token: %s", raw)
	}

	// Create an unclaimed upstream workspace (no project_members row).
	wsRaw, err := h.DoJSON(ctx, http.MethodPost, "/workspaces", map[string]any{
		"root": h.Workspace,
		"name": "e2e-project",
	})
	if err != nil {
		t.Fatalf("create upstream workspace: %v\nlogs:\n%s", err, h.Logs())
	}
	var ws struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(wsRaw, &ws); err != nil || ws.ID == "" {
		t.Fatalf("decode workspace: %v raw=%s", err, string(wsRaw))
	}

	// Idempotent session create with draft_ulid + Idempotency-Key.
	createBody := map[string]any{
		"draft_ulid":     "draft_e2e_0001",
		"workspace_id":   ws.ID,
		"workspace_root": h.Workspace,
		"title":          "gateway e2e session",
	}
	createHeaders := map[string]string{"Idempotency-Key": "draft_e2e_0001"}
	var sid string
	deadline := time.Now().Add(30 * time.Second)
	for sid == "" {
		if time.Now().After(deadline) {
			t.Fatalf("session creation timed out\nlogs:\n%s", h.Logs())
		}
		st, raw, env = e2eRequest(t, http.MethodPost, srv.URL+"/api/v1/sessions", adminToken, createHeaders, createBody)
		if st != http.StatusOK && st != http.StatusAccepted {
			t.Fatalf("create session: status=%d body=%s", st, raw)
		}
		if v, ok := env.Data["session_id"].(string); ok && v != "" {
			sid = v
		}
		if sid == "" {
			time.Sleep(150 * time.Millisecond)
		}
	}
	// Same request again must return the exact same session id.
	st, raw, env = e2eRequest(t, http.MethodPost, srv.URL+"/api/v1/sessions", adminToken, createHeaders, createBody)
	if st != http.StatusOK {
		t.Fatalf("repeat create session: status=%d body=%s", st, raw)
	}
	sid2, _ := env.Data["session_id"].(string)
	if sid2 != sid {
		t.Fatalf("idempotent create returned different session_id: %q vs %q", sid2, sid)
	}
	// Upstream must have exactly one session.
	listRaw, err := h.DoJSON(ctx, http.MethodGet, "/sessions?workspace_id="+url.QueryEscape(ws.ID), nil)
	if err != nil {
		t.Fatalf("list upstream sessions: %v", err)
	}
	var upstreamList struct {
		Items []map[string]any `json:"items"`
	}
	if err := json.Unmarshal(listRaw, &upstreamList); err != nil {
		t.Fatalf("decode upstream sessions: %v raw=%s", err, string(listRaw))
	}
	if len(upstreamList.Items) != 1 {
		t.Fatalf("upstream session count = %d, want 1; raw=%s", len(upstreamList.Items), string(listRaw))
	}

	// admin_only unclaimed isolation: member sees neither list item nor detail.
	st, raw, env = e2eRequest(t, http.MethodGet, srv.URL+"/api/v1/sessions", memberToken, nil, nil)
	if st != http.StatusOK {
		t.Fatalf("member list sessions: status=%d body=%s", st, raw)
	}
	if strings.Contains(string(raw), sid) {
		t.Fatalf("member session list leaked admin session %s: %s", sid, raw)
	}
	if items, ok := env.Data["items"].([]any); ok && len(items) != 0 {
		t.Fatalf("member must see zero unclaimed sessions, got %d: %s", len(items), raw)
	}
	st, raw, env = e2eRequest(t, http.MethodGet, srv.URL+"/api/v1/sessions/"+url.PathEscape(sid), memberToken, nil, nil)
	if st != http.StatusForbidden || env.Code != 42010 {
		t.Fatalf("member get admin session: status=%d code=%d body=%s", st, env.Code, raw)
	}

	// Warm up the session with one Gateway prompt so upstream's first-turn
	// date-reminder injection is consumed before the measured prompt. Real
	// kimi appends that reminder as the last synthetic user message on the very
	// first step of a new session, which would otherwise mask the real prompt
	// text in fauxllm.LastUserPrompts().
	commitViaGateway := func(promptID, text string) (int, []byte, e2eEnvelope) {
		body := map[string]any{
			"prompt_id":      promptID,
			"payload_source": "fixed_payload",
			"agent_id":       "main",
			"content":        []map[string]any{{"type": "text", "text": text}},
		}
		cst, cbody, cenv := e2eRequest(t, http.MethodPost, srv.URL+"/api/v1/sessions/"+url.PathEscape(sid)+"/prompts:commit", adminToken,
			map[string]string{"Idempotency-Key": promptID}, body)
		if cst == http.StatusAccepted {
			pollUntil(t, 30*time.Second, 100*time.Millisecond, promptID+" delivery submitted", func() bool {
				ost, oraw, oenv := e2eRequest(t, http.MethodGet, srv.URL+"/api/v1/outbox/"+url.PathEscape(promptID), adminToken, nil, nil)
				if ost != http.StatusOK {
					return false
				}
				ds, _ := oenv.Data["delivery_state"].(string)
				if ds == "failed" {
					t.Fatalf("delivery %s failed: %s", promptID, oraw)
				}
				return ds == "submitted"
			})
		} else if cst == http.StatusOK {
			if state, _ := cenv.Data["state"].(string); state != "submitted" {
				t.Fatalf("commit %s state = %q body=%s", promptID, state, cbody)
			}
		} else {
			t.Fatalf("commit %s: status=%d body=%s", promptID, cst, cbody)
		}
		return cst, cbody, cenv
	}
	commitViaGateway("E2EWarmup0000", "warmup-gateway-e2e")
	warmupCalls := h.Faux.RequestCount()
	pollUntil(t, 15*time.Second, 100*time.Millisecond, "warmup turn to reach faux", func() bool {
		return h.Faux.RequestCount() >= warmupCalls+1 || h.Faux.RequestCount() >= 1
	})
	// Wait until the warmup turn has ended so the date reminder baseline is
	// folded into history before the measured prompt starts a new turn.
	pollUntil(t, 20*time.Second, 150*time.Millisecond, "warmup turn to finish", func() bool {
		turnsRaw, terr := h.DoJSON(ctx, http.MethodGet, "/sessions/"+url.PathEscape(sid)+"/agents/main/turns?page_size=10", nil)
		if terr != nil {
			return false
		}
		var page struct {
			Turns []struct {
				Status string `json:"status"`
			} `json:"turns"`
		}
		if json.Unmarshal(turnsRaw, &page) != nil || len(page.Turns) == 0 {
			return false
		}
		for _, tn := range page.Turns {
			if tn.Status == "running" {
				return false
			}
		}
		return true
	})

	// Prompt commit: exactly one faux LLM call, idempotent resend.
	beforeCalls := h.Faux.RequestCount()
	promptBody := map[string]any{
		"prompt_id":      "E2EPrompt0001",
		"payload_source": "fixed_payload",
		"agent_id":       "main",
		"content": []map[string]any{
			{"type": "text", "text": "hello-gateway-e2e"},
		},
	}
	promptHeaders := map[string]string{"Idempotency-Key": "E2EPrompt0001"}
	st, raw, env = e2eRequest(t, http.MethodPost, srv.URL+"/api/v1/sessions/"+url.PathEscape(sid)+"/prompts:commit", adminToken, promptHeaders, promptBody)
	if st != http.StatusOK && st != http.StatusAccepted {
		t.Fatalf("commit prompt: status=%d body=%s\nlogs:\n%s", st, raw, h.Logs())
	}
	if st == http.StatusAccepted {
		pollUntil(t, 30*time.Second, 100*time.Millisecond, "delivery submitted", func() bool {
			ost, oraw, oenv := e2eRequest(t, http.MethodGet, srv.URL+"/api/v1/outbox/E2EPrompt0001", adminToken, nil, nil)
			if ost != http.StatusOK {
				return false
			}
			ds, _ := oenv.Data["delivery_state"].(string)
			if ds == "failed" {
				t.Fatalf("delivery failed: %s", oraw)
			}
			return ds == "submitted"
		})
	} else if state, _ := env.Data["state"].(string); state != "submitted" {
		t.Fatalf("commit prompt state = %q body=%s", state, raw)
	}

	pollUntil(t, 20*time.Second, 100*time.Millisecond, "faux LLM call", func() bool {
		return h.Faux.RequestCount() >= beforeCalls+1
	})
	if got := h.Faux.RequestCount(); got != beforeCalls+1 {
		t.Fatalf("faux request count after first prompt = %d, want %d", got, beforeCalls+1)
	}
	foundPrompt := false
	for _, up := range h.Faux.LastUserPrompts() {
		if strings.Contains(up, "hello-gateway-e2e") {
			foundPrompt = true
			break
		}
	}
	if !foundPrompt {
		t.Fatalf("faux did not receive hello-gateway-e2e; prompts=%v", h.Faux.LastUserPrompts())
	}

	// Resend the exact same commit payload and idempotency key.
	st, raw, env = e2eRequest(t, http.MethodPost, srv.URL+"/api/v1/sessions/"+url.PathEscape(sid)+"/prompts:commit", adminToken, promptHeaders, promptBody)
	if st != http.StatusOK && st != http.StatusAccepted {
		t.Fatalf("repeat commit prompt: status=%d body=%s", st, raw)
	}
	if state, _ := env.Data["state"].(string); st == http.StatusOK && state != "submitted" {
		t.Fatalf("repeat commit state = %q body=%s", state, raw)
	}
	// Exactly one outbox row for this prompt_id.
	roStore, err := store.Open(ctx, store.Config{Driver: "sqlite", DataDir: cfg.Server.DataDir, MaxOpenConns: 1})
	if err != nil {
		t.Fatalf("open gateway db for verification: %v", err)
	}
	var outboxCount int
	if err := roStore.SQLDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM outbox_prompts WHERE prompt_id = ?`, "E2EPrompt0001").Scan(&outboxCount); err != nil {
		_ = roStore.Close()
		t.Fatalf("count outbox rows: %v", err)
	}
	_ = roStore.Close()
	if outboxCount != 1 {
		t.Fatalf("outbox rows for E2EPrompt0001 = %d, want 1", outboxCount)
	}
	roStore2, err := store.Open(ctx, store.Config{Driver: "sqlite", DataDir: cfg.Server.DataDir, MaxOpenConns: 1})
	if err != nil {
		t.Fatalf("open gateway db again: %v", err)
	}
	var totalOutbox int
	if err := roStore2.SQLDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM outbox_prompts WHERE session_id = ?`, sid).Scan(&totalOutbox); err != nil {
		_ = roStore2.Close()
		t.Fatalf("count session outbox rows: %v", err)
	}
	_ = roStore2.Close()
	if totalOutbox != 2 {
		t.Fatalf("session outbox rows after idempotent resend = %d, want 2 (warmup + E2EPrompt0001)", totalOutbox)
	}
	// Faux count must remain unchanged after resend.
	stableUntil := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(stableUntil) {
		if got := h.Faux.RequestCount(); got != beforeCalls+1 {
			t.Fatalf("resend triggered extra faux call: count=%d want=%d", got, beforeCalls+1)
		}
		time.Sleep(100 * time.Millisecond)
	}

	// WebSocket sync flow.
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/api/v1/ws"
	wsCtx, wsCancel := context.WithTimeout(ctx, 10*time.Second)
	conn, _, err := websocket.Dial(wsCtx, wsURL, &websocket.DialOptions{
		HTTPHeader:   http.Header{"Authorization": []string{"Bearer " + adminToken}},
		Subprotocols: []string{"kimi-code.v1"},
	})
	wsCancel()
	if err != nil {
		t.Fatalf("ws dial: %v\nlogs:\n%s", err, h.Logs())
	}
	defer conn.Close(websocket.StatusNormalClosure, "")
	sendWS := func(env map[string]any) {
		raw, _ := json.Marshal(env)
		wctx, wcancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer wcancel()
		if err := conn.Write(wctx, websocket.MessageText, raw); err != nil {
			t.Fatalf("ws write: %v", err)
		}
	}
	readWS := func(timeout time.Duration) map[string]any {
		rctx, rcancel := context.WithTimeout(context.Background(), timeout)
		defer rcancel()
		_, data, rerr := conn.Read(rctx)
		if rerr != nil {
			t.Fatalf("ws read: %v", rerr)
		}
		var frame map[string]any
		if err := json.Unmarshal(data, &frame); err != nil {
			t.Fatalf("invalid ws JSON frame: %v raw=%s", err, string(data))
		}
		ft, _ := frame["type"].(string)
		if ft == "response" {
			if p, ok := frame["payload"].(map[string]any); ok {
				if code, ok := p["code"].(float64); ok && code != 0 {
					t.Fatalf("ws response error frame: %s", string(data))
				}
			}
		}
		return frame
	}

	sendWS(map[string]any{
		"type": "sub.sync", "channel": "sync", "request_id": "sub-e2e-1",
		"payload": map[string]any{"session_id": sid, "agent_id": "main"},
	})
	var sawReady, sawSnapshot bool
	syncDeadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(syncDeadline) && !(sawReady && sawSnapshot) {
		frame := readWS(10 * time.Second)
		switch frame["type"] {
		case "sync.ready":
			sawReady = true
		case "sync.snapshot", "sync.catchup":
			sawSnapshot = true
		}
	}
	if !sawReady || !sawSnapshot {
		t.Fatalf("sub.sync handshake incomplete: ready=%v snapshot=%v\nlogs:\n%s", sawReady, sawSnapshot, h.Logs())
	}

	// Trigger a second prompt and expect live sync frames on the WS.
	prompt2 := map[string]any{
		"prompt_id":      "E2EPrompt0002",
		"payload_source": "fixed_payload",
		"agent_id":       "main",
		"content":        []map[string]any{{"type": "text", "text": "hello-gateway-e2e-2"}},
	}
	st, raw, env = e2eRequest(t, http.MethodPost, srv.URL+"/api/v1/sessions/"+url.PathEscape(sid)+"/prompts:commit", adminToken,
		map[string]string{"Idempotency-Key": "E2EPrompt0002"}, prompt2)
	if st != http.StatusOK && st != http.StatusAccepted {
		t.Fatalf("commit second prompt: status=%d body=%s", st, raw)
	}

	sawLive := false
	liveDeadline := time.Now().Add(25 * time.Second)
	for time.Now().Before(liveDeadline) && !sawLive {
		frame := readWS(10 * time.Second)
		switch frame["type"] {
		case "ev", "session_summary.updated":
			sawLive = true
		}
	}
	if !sawLive {
		t.Fatalf("did not receive live ev/session_summary frame after second prompt\nlogs:\n%s", h.Logs())
	}

	// Ping/pong still works on the live connection.
	sendWS(map[string]any{"type": "ping", "channel": "system", "request_id": "ping-e2e-1", "payload": map[string]any{"ts_ms": 42}})
	sawPong := false
	pingDeadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(pingDeadline) && !sawPong {
		frame := readWS(6 * time.Second)
		if frame["type"] == "pong" {
			sawPong = true
		}
	}
	if !sawPong {
		t.Fatal("did not receive pong on live WS connection")
	}
	_ = conn.Close(websocket.StatusNormalClosure, "")
	srv.Close()

	startClose := time.Now()
	if err := app.Close(); err != nil {
		t.Fatalf("app.Close: %v", err)
	}
	closedApp = true
	if elapsed := time.Since(startClose); elapsed > 15*time.Second {
		t.Fatalf("app.Close took %v (>15s)", elapsed)
	}

	// External supervisor mode must never kill the harness kap-server.
	metaResp, err := h.Client.Do(ctx, http.MethodGet, "/api/v1/meta", nil, nil)
	if err != nil || metaResp == nil || metaResp.Code != 0 {
		t.Fatalf("harness kap-server was affected by app.Close: err=%v resp=%+v", err, metaResp)
	}
}
