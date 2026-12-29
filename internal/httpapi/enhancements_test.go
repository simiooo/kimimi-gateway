package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/simiooo/kimimi-gateway/protocol"
)

func TestEnhancementsBusyCheckAndDynamicPreviewRoots(t *testing.T) {
	var wsCalls atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/meta", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"version": "fake"}})
	})
	mux.HandleFunc("/api/v1/sessions", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"code": 0,
			"data": map[string]any{
				"items": []map[string]any{
					{"id": "s1", "busy": true, "activity": "turn"},
					{"id": "s2", "busy": false, "activity": "background"},
					{"id": "s3", "busy": false, "activity": "idle"},
				},
				"has_more": false,
			},
		})
	})
	mux.HandleFunc("/api/v1/workspaces", func(w http.ResponseWriter, r *http.Request) {
		wsCalls.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"code": 0,
			"data": map[string]any{
				"workspaces": []map[string]any{
					{"id": "w_known", "root": "/tmp/kimi_ws_root", "additional_dirs": []string{"/tmp/kimi_ws_extra"}},
				},
			},
		})
	})
	fake := httptest.NewServer(mux)
	t.Cleanup(fake.Close)

	cfg := newTestConfig(t, fake.URL)
	ctx := context.Background()
	app, err := NewApp(ctx, cfg)
	if err != nil {
		t.Fatalf("NewApp: %v", err)
	}
	srv := httptest.NewServer(app.Handler())
	t.Cleanup(srv.Close)
	t.Cleanup(func() { _ = app.Close() })
	if err := app.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	token := bootstrapAdmin(t, srv.URL, cfg.Server.DataDir)

	// Busy count should be 2 (s1 busy, s2 activity=background).
	n, err := app.countBusyUpstreamSessions(ctx)
	if err != nil || n != 2 {
		t.Fatalf("expected 2 busy sessions, got %d err=%v", n, err)
	}

	// Process restart without allow_interrupt_running should be blocked by BusyChecker with PROCESS_BUSY.
	st, _, env := doRequest(t, http.MethodPost, srv.URL+"/api/v1/admin/process:restart", token, nil, map[string]any{"allow_interrupt_running": false})
	if st != http.StatusConflict || env.Details["reason"] != "PROCESS_BUSY" {
		t.Fatalf("expected 409 PROCESS_BUSY on busy restart, got st=%d env=%+v", st, env)
	}

	// Dynamic preview roots resolved and cached (second call within 30s uses cache).
	// Fetch admin user ID from /auth/me (data is the user object).
	_, _, meEnv := doRequest(t, http.MethodGet, srv.URL+"/api/v1/auth/me", token, nil, nil)
	uid, _ := meEnv.Data["user_id"].(string)
	if uid == "" {
		t.Fatalf("could not resolve admin user_id from /auth/me: %+v", meEnv.Data)
	}
	roots, rerr := app.userPreviewRoots(ctx, uid)
	if rerr != nil || len(roots) != 2 || roots[0] != "/tmp/kimi_ws_root" || roots[1] != "/tmp/kimi_ws_extra" {
		t.Fatalf("unexpected preview roots: %v err=%v", roots, rerr)
	}
	_, _ = app.userPreviewRoots(ctx, uid)
	if got := wsCalls.Load(); got != 1 {
		t.Fatalf("expected workspaces queried once due to cache, got %d calls", got)
	}
}

func TestDraftBoundMiddlewarePushesWSEvent(t *testing.T) {
	fake := fakeUpstreamServer(t)
	cfg := newTestConfig(t, fake.URL)
	ctx := context.Background()
	app, err := NewApp(ctx, cfg)
	if err != nil {
		t.Fatalf("NewApp: %v", err)
	}
	srv := httptest.NewServer(app.Handler())
	t.Cleanup(srv.Close)
	t.Cleanup(func() { _ = app.Close() })
	if err := app.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	token := bootstrapAdmin(t, srv.URL, cfg.Server.DataDir)

	wsURL := "ws" + srv.URL[len("http"):] + "/api/v1/ws"
	ws, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{HTTPHeader: http.Header{"Authorization": []string{"Bearer " + token}}})
	if err != nil {
		t.Fatalf("ws dial: %v", err)
	}
	defer ws.CloseNow()

	// websocket.Dial can return to the caller before the server's HTTP handler finishes
	// h.attach(c) on loaded/race builds; wait until the connection is registered in Hub.
	regDeadline := time.Now().Add(3 * time.Second)
	for len(app.hub.ConnectionsSnapshot()) == 0 && time.Now().Before(regDeadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if len(app.hub.ConnectionsSnapshot()) == 0 {
		t.Fatal("hub connection was not registered in time")
	}

	// Use middleware directly with a deterministic 200 session response to verify envelope delivery.
	mw := app.draftBoundNotifyMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Ensure downstream can still read request body after middleware peeked it.
		var m map[string]any
		_ = json.NewDecoder(r.Body).Decode(&m)
		if m["draft_ulid"] != "draft_ulid_777" {
			w.WriteHeader(400)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(200)
		_, _ = w.Write([]byte(`{"code":0,"msg":"ok","data":{"session_id":"s_new_777","draft_ulid":"draft_ulid_777","state":"ready"}}`))
	}))
	subSrv := httptest.NewServer(mw)
	defer subSrv.Close()

	st, _, _ := doRequest(t, http.MethodPost, subSrv.URL+"/api/v1/sessions", token, nil, map[string]any{"draft_ulid": "draft_ulid_777"})
	if st != http.StatusOK {
		t.Fatalf("session stub status=%d", st)
	}

	rctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	for {
		_, raw, rerr := ws.Read(rctx)
		if rerr != nil {
			t.Fatalf("did not receive draft.bound over WS: %v", rerr)
		}
		var env protocol.Envelope
		if json.Unmarshal(raw, &env) == nil && env.Type == "draft.bound" {
			var p map[string]any
			_ = json.Unmarshal(env.Payload, &p)
			if p["draft_ulid"] == "draft_ulid_777" && p["session_id"] == "s_new_777" {
				return // success
			}
		}
	}
}
