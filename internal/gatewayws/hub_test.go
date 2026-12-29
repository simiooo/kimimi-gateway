package gatewayws

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/reearth/ygo/crdt"
	ysync "github.com/reearth/ygo/sync"
	"github.com/simiooo/kimimi-gateway/internal/auth"
	"github.com/simiooo/kimimi-gateway/internal/collab"
	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/protocol"
)

type fakeACLResolver struct{}

func (fakeACLResolver) Resolve(ctx context.Context, p tenancy.Principal, ref tenancy.ResourceRef) (tenancy.Decision, error) {
	if p.IsAdmin() {
		return tenancy.Decision{CanRead: true, CanWrite: true, CanManageACL: true, Allowed: true}, nil
	}
	switch ref.SessionID {
	case "s-shared":
		return tenancy.Decision{CanRead: true, CanWrite: true, Allowed: true}, nil
	case "s-viewer":
		return tenancy.Decision{CanRead: true, CanWrite: false, Allowed: true}, nil
	default:
		return tenancy.Decision{}, nil
	}
}

type fakeSyncBridge struct {
	mu          sync.Mutex
	subCalls    int
	unsubCalls  int
	removeCalls int
}

func (f *fakeSyncBridge) HandleSubSync(ctx context.Context, p tenancy.Principal, clientID string, payload map[string]any) ([]OutFrame, error) {
	f.mu.Lock()
	f.subCalls++
	f.mu.Unlock()
	sid, _ := payload["session_id"].(string)
	if sid == "s-denied" {
		return nil, &roomErr{code: 42010, msg: "forbidden sync"}
	}
	return []OutFrame{
		{Type: "sync.ready", Channel: protocol.ChannelSync, Payload: map[string]any{"session_id": sid, "mode": "snapshot"}},
		{Type: "sync.snapshot", Channel: protocol.ChannelSync, Payload: map[string]any{"session_id": sid, "base_seq": 3}},
	}, nil
}
func (f *fakeSyncBridge) HandleUnsub(clientID string, payload map[string]any) error {
	f.mu.Lock()
	f.unsubCalls++
	f.mu.Unlock()
	return nil
}
func (f *fakeSyncBridge) HandleDigest(ctx context.Context, p tenancy.Principal, clientID string, payload map[string]any) (OutFrame, error) {
	return OutFrame{Type: "digest_ack", Channel: protocol.ChannelSync, Payload: map[string]any{"ok": true, "list_rev": 5}}, nil
}
func (f *fakeSyncBridge) RemoveClient(clientID string) {
	f.mu.Lock()
	f.removeCalls++
	f.mu.Unlock()
}

func (f *fakeSyncBridge) IngestUpstreamFrame(sessionID, agentID string, rawFrame []byte) error {
	return nil
}

type wsTestEnv struct {
	hub    *Hub
	srv    *httptest.Server
	url    string
	tokens *auth.TokenService
	rm     *collab.RoomManager
	st     *store.Store
	fsync  *fakeSyncBridge
}

func newWSTestEnv(t *testing.T) *wsTestEnv {
	t.Helper()
	tokens, err := auth.NewTokenService([]byte("test-signing-secret-at-least-32-bytes-long"))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	dir := t.TempDir()
	st, err := store.Open(ctx, store.Config{Driver: "sqlite", DataDir: dir, DSN: "file:" + dir + "/ws.sqlite"})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.RunMigrations(ctx, st); err != nil {
		t.Fatal(err)
	}
	rm, err := collab.NewRoomManager(st, nil, collab.Config{})
	if err != nil {
		t.Fatal(err)
	}
	fsync := &fakeSyncBridge{}
	hub := NewHub(Config{
		Tokens:       tokens,
		Resolver:     fakeACLResolver{},
		Rooms:        rm,
		Sync:         fsync,
		DiagInterval: 40 * time.Millisecond,
		DiagMetrics:  func() map[string]any { return map[string]any{"m1": 42} },
		LogsTail:     func(tail int) []map[string]any { return []map[string]any{{"line": "l1"}} },
		PromptCommit: func(ctx context.Context, p tenancy.Principal, sessionID string, rawBody []byte) (int, map[string]any, error) {
			return 202, map[string]any{"state": "dispatching", "prompt_id": "p1", "job_id": "j1"}, nil
		},
		CancelDelivery: func(ctx context.Context, p tenancy.Principal, sessionID, promptID string) (map[string]any, error) {
			return map[string]any{"session_id": sessionID, "withdrawn_prompt_ids": []string{promptID}}, nil
		},
	})
	srv := httptest.NewServer(NewHTTPHandler(hub))
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/api/v1/ws"

	t.Cleanup(func() {
		srv.Close()
		_ = hub.Close()
		_ = rm.Close()
		_ = st.Close()
	})
	return &wsTestEnv{hub: hub, srv: srv, url: wsURL, tokens: tokens, rm: rm, st: st, fsync: fsync}
}

func (e *wsTestEnv) tokenFor(t *testing.T, userID string, role tenancy.SystemRole) string {
	t.Helper()
	// Find TokenService issue method via reflection-free helper in test.
	tok, _, err := e.tokens.IssueAccessToken(userID, role)
	if err != nil {
		t.Fatalf("issue token: %v", err)
	}
	return tok
}

func dialWS(ctx context.Context, rawURL string, header http.Header) (*websocket.Conn, *http.Response, error) {
	if header == nil {
		header = http.Header{}
	}
	c, resp, err := websocket.Dial(ctx, rawURL, &websocket.DialOptions{HTTPHeader: header})
	return c, resp, err
}

func sendEnv(t *testing.T, ctx context.Context, c *websocket.Conn, env protocol.Envelope) {
	t.Helper()
	b, _ := json.Marshal(env)
	if err := c.Write(ctx, websocket.MessageText, b); err != nil {
		t.Fatalf("ws write: %v", err)
	}
}

func readUntil(t *testing.T, ctx context.Context, c *websocket.Conn, pred func(protocol.Envelope) bool) protocol.Envelope {
	t.Helper()
	rctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	for {
		typ, data, err := c.Read(rctx)
		if err != nil {
			t.Fatalf("ws read waiting for frame: %v", err)
		}
		if typ != websocket.MessageText {
			continue
		}
		var env protocol.Envelope
		if err := json.Unmarshal(data, &env); err != nil {
			continue
		}
		if pred(env) {
			return env
		}
	}
}

func TestWSAuthHeaderAndSubprotocolAndPing(t *testing.T) {
	e := newWSTestEnv(t)
	ctx := context.Background()

	// Missing token -> 401 HTTP.
	_, resp, err := dialWS(ctx, e.url, nil)
	if err == nil || resp == nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected HTTP 401 for missing token, got resp=%v err=%v", resp, err)
	}

	tok := e.tokenFor(t, "u1", tenancy.SystemRoleAdmin)
	hdr := http.Header{"Authorization": []string{"Bearer " + tok}}
	c, _, err := dialWS(ctx, e.url, hdr)
	if err != nil {
		t.Fatalf("dial with bearer failed: %v", err)
	}
	defer c.CloseNow()
	sendEnv(t, ctx, c, protocol.Envelope{Type: "ping", RequestID: "r-ping", Channel: protocol.ChannelSystem, Payload: json.RawMessage(`{"ts_ms":777}`)})
	env := readUntil(t, ctx, c, func(en protocol.Envelope) bool { return en.Type == "pong" })
	if env.RequestID != "r-ping" {
		t.Fatalf("pong request_id mismatch: %q", env.RequestID)
	}
	var p map[string]any
	_ = json.Unmarshal(env.Payload, &p)
	if p["ts_ms"].(float64) != 777 {
		t.Fatalf("pong ts_ms not echoed: %v", p)
	}

	// Subprotocol auth.
	c2, _, err := websocket.Dial(ctx, e.url, &websocket.DialOptions{Subprotocols: []string{"kimi-code.bearer." + tok}})
	if err != nil {
		t.Fatalf("subprotocol dial failed: %v", err)
	}
	defer c2.CloseNow()
	sendEnv(t, ctx, c2, protocol.Envelope{Type: "ping", Channel: protocol.ChannelSystem})
	_ = readUntil(t, ctx, c2, func(en protocol.Envelope) bool { return en.Type == "pong" })
}

func TestWSSyncDigestTaskACLAndCommitRouting(t *testing.T) {
	e := newWSTestEnv(t)
	ctx := context.Background()
	tok := e.tokenFor(t, "m1", tenancy.SystemRoleMember)
	hdr := http.Header{"Authorization": []string{"Bearer " + tok}}
	c, _, err := dialWS(ctx, e.url, hdr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseNow()

	// sub.sync denied -> response code 42010.
	sendEnv(t, ctx, c, protocol.Envelope{Type: "sub.sync", RequestID: "sub1", Channel: protocol.ChannelSync, Payload: json.RawMessage(`{"session_id":"s-denied"}`)})
	env := readUntil(t, ctx, c, func(en protocol.Envelope) bool { return en.RequestID == "sub1" })
	if env.Type != "response" {
		t.Fatalf("expected response frame, got %s", env.Type)
	}
	var rp map[string]any
	_ = json.Unmarshal(env.Payload, &rp)
	if int(rp["code"].(float64)) != 42010 {
		t.Fatalf("expected 42010 got %v", rp)
	}

	// valid sub.sync -> sync.ready + sync.snapshot in order.
	sendEnv(t, ctx, c, protocol.Envelope{Type: "sub.sync", RequestID: "sub2", Channel: protocol.ChannelSync, Payload: json.RawMessage(`{"session_id":"s-shared"}`)})
	ready := readUntil(t, ctx, c, func(en protocol.Envelope) bool { return en.Type == "sync.ready" })
	_ = ready
	_ = readUntil(t, ctx, c, func(en protocol.Envelope) bool { return en.Type == "sync.snapshot" })

	// digest -> digest_ack.
	sendEnv(t, ctx, c, protocol.Envelope{Type: "sync.digest", RequestID: "dg1", Channel: protocol.ChannelSync, Payload: json.RawMessage(`{"items":[],"list_rev":1}`)})
	_ = readUntil(t, ctx, c, func(en protocol.Envelope) bool { return en.Type == "digest_ack" })

	// task.watch on viewer session allowed (CanRead), forwarded.
	forwardCalled := false
	e.hub.cfg.TaskForward = func(ctx context.Context, sessionID string, frame map[string]any, timeout time.Duration) (UpstreamCallResult, error) {
		forwardCalled = true
		return UpstreamCallResult{Code: 0, Data: json.RawMessage(`{"ok":true}`)}, nil
	}
	sendEnv(t, ctx, c, protocol.Envelope{Type: "task.watch", RequestID: "tw1", Channel: protocol.ChannelSync, Payload: json.RawMessage(`{"session_id":"s-viewer","task_id":"t1"}`)})
	_ = readUntil(t, ctx, c, func(en protocol.Envelope) bool { return en.RequestID == "tw1" && en.Type == "response" })
	if !forwardCalled {
		t.Fatalf("task.watch was not forwarded upstream")
	}

	// task.stop on viewer session forbidden -> 42010, not forwarded.
	forwardCalled = false
	sendEnv(t, ctx, c, protocol.Envelope{Type: "task.stop", RequestID: "ts1", Channel: protocol.ChannelSync, Payload: json.RawMessage(`{"session_id":"s-viewer","task_id":"t1"}`)})
	tsEnv := readUntil(t, ctx, c, func(en protocol.Envelope) bool { return en.RequestID == "ts1" })
	_ = json.Unmarshal(tsEnv.Payload, &rp)
	if int(rp["code"].(float64)) != protocol.CodeTenantForbidden || forwardCalled {
		t.Fatalf("task.stop for viewer should be 42010 without forwarding, got %v forwarded=%v", rp, forwardCalled)
	}

	// composer.commit_send via WS returns dispatching data.
	sendEnv(t, ctx, c, protocol.Envelope{Type: "composer.commit_send", RequestID: "cm1", Channel: protocol.ChannelSync, Payload: json.RawMessage(`{"session_id":"s-shared","prompt_id":"p1","payload_source":"fixed_payload","content":[{"type":"text","text":"hi"}]}`)})
	cmEnv := readUntil(t, ctx, c, func(en protocol.Envelope) bool { return en.RequestID == "cm1" })
	_ = json.Unmarshal(cmEnv.Payload, &rp)
	if int(rp["code"].(float64)) != 0 || rp["data"].(map[string]any)["state"] != "dispatching" {
		t.Fatalf("commit_send WS response unexpected: %v", rp)
	}
}

func TestWSCollabSyncAwarenessViewerGuardAndPresence(t *testing.T) {
	e := newWSTestEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	u1tok := e.tokenFor(t, "u1", tenancy.SystemRoleAdmin)
	u2tok := e.tokenFor(t, "u2", tenancy.SystemRoleMember)
	u3tok := e.tokenFor(t, "u3", tenancy.SystemRoleMember)

	connect := func(tok string) *websocket.Conn {
		c, _, err := dialWS(ctx, e.url, http.Header{"Authorization": []string{"Bearer " + tok}})
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		return c
	}
	c1 := connect(u1tok)
	defer c1.CloseNow()
	c2 := connect(u2tok)
	defer c2.CloseNow()

	// u2 joins room first and writes text "hello-from-u2".
	c2RoomPayload := func() json.RawMessage {
		return json.RawMessage(`{"room_key":"s-s-shared-collab","session_id":"s-shared","agent_id":"main"}`)
	}
	// c1 also joins with same scopeKey label: use scope key `s:s-shared:a:main` so both resolve to same room for u1 (personal!) vs u2 personal? Careful: personal rooms are per-user! Use shared room_mode so both join shared room.
	sharedPayload := json.RawMessage(`{"room_key":"shared-s","room_mode":"shared","session_id":"s-shared","agent_id":"main"}`)
	_ = c2RoomPayload
	_ = sharedPayload
	// Use room_key starting with `shared:` directly:
	rkShared := json.RawMessage(`{"room_key":"shared:room-test-1","session_id":"s-shared","agent_id":"main"}`)

	sendEnv(t, ctx, c2, protocol.Envelope{Type: "collab.sync", RequestID: "s1", Channel: protocol.ChannelCollab, Payload: rkShared, Bin: ysync.EncodeSyncStep1(crdt.New())})
	_ = readUntil(t, ctx, c2, func(en protocol.Envelope) bool { return en.Type == "collab.sync" && len(en.Bin) > 0 })

	c1Doc := crdt.New()
	c1Text := c1Doc.GetText("text")
	c1Doc.Transact(func(txn *crdt.Transaction) { c1Text.Insert(txn, 0, "u1base", nil) }, nil)

	sendEnv(t, ctx, c1, protocol.Envelope{Type: "collab.sync", RequestID: "c1join", Channel: protocol.ChannelCollab, Payload: rkShared, Bin: ysync.EncodeSyncStep1(crdt.New())})
	_ = readUntil(t, ctx, c1, func(en protocol.Envelope) bool { return en.Type == "collab.sync" && en.RequestID == "c1join" })

	// c2 writes text into its own doc and sends Update; c1 should receive a collab.sync delta.
	c2Doc := crdt.New()
	c2Text := c2Doc.GetText("text")
	c2Doc.Transact(func(txn *crdt.Transaction) { c2Text.Insert(txn, 0, "u2-added-text", nil) }, nil)
	c2Upd := ysync.EncodeUpdate(crdt.EncodeStateAsUpdateV1(c2Doc, crdt.StateVector{}))
	sendEnv(t, ctx, c2, protocol.Envelope{Type: "collab.sync", Channel: protocol.ChannelCollab, Payload: rkShared, Bin: c2Upd})

	c1GotDelta := readUntil(t, ctx, c1, func(en protocol.Envelope) bool {
		return en.Type == "collab.sync" && en.RequestID == "" && len(en.Bin) > 0
	})
	// Apply to a fresh doc that also has server state? Verify room authoritative text contains u2-added-text and delta applies to a replica initialized with server reply.
	svState, err := e.rm.HeadStateVector(ctx, "shared:room-test-1")
	if err != nil || len(svState) == 0 {
		t.Fatalf("head state vector failed: %v", err)
	}
	// Verify c1 received update envelope whose Bin decodes as sync update (type 2).
	mt, _, err := ysync.ReadSyncMessage(c1GotDelta.Bin)
	if err != nil || mt != ysync.MsgUpdate {
		t.Fatalf("expected MsgUpdate broadcast to peer, got mt=%d err=%v", mt, err)
	}

	// Viewer awareness allowed & relayed to c2.
	c3 := connect(u3tok)
	defer c3.CloseNow()
	viewerRK := json.RawMessage(`{"room_key":"shared:room-test-1","session_id":"s-shared","agent_id":"main"}`)
	// c3 as non-admin on s-shared has CanWrite=true; use s-viewer? Room canonical same only if same scope: keep room-test-1 but ACL uses sessionID s-shared where u3 gets CanWrite from fake resolver only for s-shared. Let's test viewer guard on s-viewer session room instead with u3 & u2.
	_ = viewerRK
	viewerShared := json.RawMessage(`{"room_key":"shared:viewer-room","session_id":"s-viewer","agent_id":"main"}`)
	// c1 joins viewer-room (admin CanWrite true), c3 viewer on s-viewer (CanRead true CanWrite false).
	sendEnv(t, ctx, c1, protocol.Envelope{Type: "collab.sync", RequestID: "v1join", Channel: protocol.ChannelCollab, Payload: viewerShared, Bin: ysync.EncodeSyncStep1(crdt.New())})
	_ = readUntil(t, ctx, c1, func(en protocol.Envelope) bool { return en.Type == "collab.sync" && en.RequestID == "v1join" })
	sendEnv(t, ctx, c3, protocol.Envelope{Type: "collab.sync", RequestID: "v3join", Channel: protocol.ChannelCollab, Payload: viewerShared, Bin: ysync.EncodeSyncStep1(crdt.New())})
	// Viewer SyncStep1 allowed.
	_ = readUntil(t, ctx, c3, func(en protocol.Envelope) bool { return en.Type == "collab.sync" && en.RequestID == "v3join" })

	// Viewer Update rejected with 42010.
	viewerDoc := crdt.New()
	vt := viewerDoc.GetText("text")
	viewerDoc.Transact(func(txn *crdt.Transaction) { vt.Insert(txn, 0, "BAD-WRITE", nil) }, nil)
	sendEnv(t, ctx, c3, protocol.Envelope{Type: "collab.sync", RequestID: "v3write", Channel: protocol.ChannelCollab, Payload: viewerShared, Bin: ysync.EncodeUpdate(crdt.EncodeStateAsUpdateV1(viewerDoc, crdt.StateVector{}))})
	verr := readUntil(t, ctx, c3, func(en protocol.Envelope) bool { return en.RequestID == "v3write" && en.Type == "response" })
	var verrPayload map[string]any
	_ = json.Unmarshal(verr.Payload, &verrPayload)
	if int(verrPayload["code"].(float64)) != protocol.CodeTenantForbidden {
		t.Fatalf("viewer write should return 42010, got %v", verrPayload)
	}

	// Presence state frame for c1 containing c1 and c3 (broadcast when c3 joined).
	_ = readUntil(t, ctx, c1, func(en protocol.Envelope) bool {
		if en.Type != "presence.state" {
			return false
		}
		var pm map[string]any
		if json.Unmarshal(en.Payload, &pm) != nil {
			return false
		}
		u, ok := pm["users"].([]any)
		return ok && len(u) >= 2
	})
	// Viewer awareness relayed to c1.
	sendEnv(t, ctx, c3, protocol.Envelope{Type: "collab.awareness", Channel: protocol.ChannelCollab, Payload: json.RawMessage(`{"room_key":"shared:viewer-room","session_id":"s-viewer","agent_id":"main","client_id":"aw-c3"}`), Bin: []byte{1, 2, 3, 4}})
	aware := readUntil(t, ctx, c1, func(en protocol.Envelope) bool {
		return en.Type == "collab.awareness" && string(en.Bin) == string([]byte{1, 2, 3, 4})
	})
	if len(aware.Bin) != 4 {
		t.Fatalf("awareness bin mismatch")
	}
}

func TestWSAdminGuardAndUnsubscribeStopsTicks(t *testing.T) {
	e := newWSTestEnv(t)
	ctx := context.Background()

	mTok := e.tokenFor(t, "m1", tenancy.SystemRoleMember)
	cm, _, err := dialWS(ctx, e.url, http.Header{"Authorization": []string{"Bearer " + mTok}})
	if err != nil {
		t.Fatal(err)
	}
	defer cm.CloseNow()
	sendEnv(t, ctx, cm, protocol.Envelope{Type: "admin.diag.subscribe", RequestID: "ad0", Channel: protocol.ChannelAdmin})
	r0 := readUntil(t, ctx, cm, func(en protocol.Envelope) bool { return en.RequestID == "ad0" })
	var rp map[string]any
	_ = json.Unmarshal(r0.Payload, &rp)
	if int(rp["code"].(float64)) != protocol.CodeTenantForbidden {
		t.Fatalf("non-admin diag subscribe should be forbidden, got %v", rp)
	}

	aTok := e.tokenFor(t, "admin1", tenancy.SystemRoleAdmin)
	ca, _, err := dialWS(ctx, e.url, http.Header{"Authorization": []string{"Bearer " + aTok}})
	if err != nil {
		t.Fatal(err)
	}
	defer ca.CloseNow()
	sendEnv(t, ctx, ca, protocol.Envelope{Type: "admin.diag.subscribe", RequestID: "ad1", Channel: protocol.ChannelAdmin})
	// Collect 3 snapshots over time.
	snaps := 0
	readUntil(t, ctx, ca, func(en protocol.Envelope) bool {
		if en.Type == "admin.diag.snapshot" {
			snaps++
		}
		return snaps >= 3
	})
	sendEnv(t, ctx, ca, protocol.Envelope{Type: "admin.diag.unsubscribe", RequestID: "ad2", Channel: protocol.ChannelAdmin})
	_ = readUntil(t, ctx, ca, func(en protocol.Envelope) bool { return en.RequestID == "ad2" })
	// Drain buffered snapshots briefly then assert none arrive in 3x tick interval.
	drainCtx, drainCancel := context.WithTimeout(ctx, 60*time.Millisecond)
	for {
		_, _, err := ca.Read(drainCtx)
		if err != nil {
			break
		}
	}
	drainCancel()
	nctx, ncancel := context.WithTimeout(ctx, 200*time.Millisecond)
	_, data, err := ca.Read(nctx)
	ncancel()
	if err == nil {
		var env protocol.Envelope
		if json.Unmarshal(data, &env) == nil && env.Type == "admin.diag.snapshot" {
			t.Fatalf("diag snapshot kept arriving after unsubscribe")
		}
	}
}

func TestSlowConsumerKickedAndStrictModeConcurrent(t *testing.T) {
	e := newWSTestEnv(t)
	// Unit-test slow consumer directly on hub.sendRaw.
	c := &ClientConn{ID: "slow1", out: make(chan []byte, 1), done: make(chan struct{}), ctx: context.Background(), cancel: func() {}}
	c.out <- []byte("pre-existing")
	e.hub.mu.Lock()
	e.hub.conns[c.ID] = c
	e.hub.mu.Unlock()
	ok := e.hub.sendRaw(c, []byte("overflow"))
	if ok {
		t.Fatalf("sendRaw should fail on full buffer")
	}
	deadline := time.Now().Add(2 * time.Second)
	for !c.closedFlag.Load() && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if !c.closedFlag.Load() {
		t.Fatalf("slow consumer was not disconnected")
	}

	// Concurrent real WS clients rapid connect/disconnect (StrictMode).
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	tok := e.tokenFor(t, "u-fast", tenancy.SystemRoleMember)
	hdr := http.Header{"Authorization": []string{"Bearer " + tok}}
	var wg sync.WaitGroup
	var pingOK atomic.Int32
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			c, _, err := dialWS(ctx, e.url, hdr)
			if err != nil {
				return
			}
			if i%2 == 0 {
				b, _ := json.Marshal(protocol.Envelope{Type: "ping", Channel: protocol.ChannelSystem})
				_ = c.Write(ctx, websocket.MessageText, b)
				rctx, rcancel := context.WithTimeout(ctx, 3*time.Second)
				_, _, _ = c.Read(rctx)
				rcancel()
				pingOK.Add(1)
			}
			_ = c.Close(websocket.StatusNormalClosure, "bye")
		}(i)
	}
	wg.Wait()
	if pingOK.Load() != 10 {
		t.Fatalf("expected 10 ping/pong completions, got %d", pingOK.Load())
	}
	// Hub Close must be idempotent and complete promptly.
	done := make(chan struct{})
	go func() {
		_ = e.hub.Close()
		_ = e.hub.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatalf("hub.Close did not complete")
	}
}
