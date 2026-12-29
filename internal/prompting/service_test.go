package prompting

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/simiooo/kimimi-gateway/internal/collab"
	"github.com/simiooo/kimimi-gateway/internal/delivery"
	"github.com/simiooo/kimimi-gateway/internal/locks"
	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/internal/upstream"
	"github.com/uptrace/bun"
)

type stubResolver struct {
	canWrite bool
}

func (r stubResolver) Resolve(ctx context.Context, p tenancy.Principal, ref tenancy.ResourceRef) (tenancy.Decision, error) {
	if p.IsAdmin() {
		return tenancy.Decision{CanRead: true, CanWrite: true}, nil
	}
	return tenancy.Decision{CanRead: true, CanWrite: r.canWrite}, nil
}

type fakeCanceler struct {
	db          *bun.DB
	mu          sync.Mutex
	cancelCalls []string
	sweepCalls  int
}

func (f *fakeCanceler) RequestCancel(ctx context.Context, promptID string) (delivery.CancelResult, error) {
	f.mu.Lock()
	f.cancelCalls = append(f.cancelCalls, promptID)
	f.mu.Unlock()
	if f.db != nil {
		_, _ = f.db.ExecContext(ctx, `UPDATE outbox_prompts SET delivery_state = 'withdrawn', updated_at_ms = ? WHERE prompt_id = ? AND delivery_state IN ('pending','dispatching')`, time.Now().UnixMilli(), promptID)
	}
	return delivery.CancelResult{PromptID: promptID, State: store.OutboxStateWithdrawn, Changed: true}, nil
}
func (f *fakeCanceler) SweepExpiredIntents(ctx context.Context, batchLimit int) (int, error) {
	f.mu.Lock()
	f.sweepCalls++
	f.mu.Unlock()
	return 1, nil
}

type env struct {
	svc     *Service
	st      *store.Store
	rm      *collab.RoomManager
	lm      *locks.Manager
	canc    *fakeCanceler
	mu      sync.Mutex
	calls   []string
	doerFn  func(method, path string, body []byte) *upstream.UpstreamResponse
	notices []map[string]any
}

func setupEnv(t *testing.T) *env {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	st, err := store.Open(ctx, store.Config{Driver: "sqlite", DataDir: dir, DSN: "file:" + dir + "/t.sqlite"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := store.RunMigrations(ctx, st); err != nil {
		t.Fatal(err)
	}
	rm, err := collab.NewRoomManager(st, nil, collab.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rm.Close() })
	lm := locks.NewManager()
	t.Cleanup(lm.Close)
	canc := &fakeCanceler{db: st.Bun()}
	e := &env{st: st, rm: rm, lm: lm, canc: canc}
	e.doerFn = func(method, path string, body []byte) *upstream.UpstreamResponse {
		return &upstream.UpstreamResponse{HTTPStatus: 200, Code: 0, Data: json.RawMessage(`{"cancelled":true,"outcome":"approved"}`)}
	}
	doer := func(ctx context.Context, method, path string, body []byte, hdr map[string]string) (*upstream.UpstreamResponse, error) {
		e.mu.Lock()
		e.calls = append(e.calls, method+" "+path)
		fn := e.doerFn
		e.mu.Unlock()
		return fn(method, path, body), nil
	}
	svc, err := NewService(Config{
		DB: st.Bun(), Rooms: rm, Locks: lm, Doer: doer, Resolver: stubResolver{canWrite: true},
		Canceler: canc, FastPathTimeout: 120 * time.Millisecond, PollInterval: 10 * time.Millisecond,
		OnDeliveryNotice: func(sid string, payload map[string]any) {
			e.mu.Lock()
			e.notices = append(e.notices, payload)
			e.mu.Unlock()
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	e.svc = svc
	return e
}

func adminP() tenancy.Principal {
	return tenancy.Principal{UserID: "u1", SystemRole: tenancy.SystemRoleAdmin}
}

func TestCommitPromptConsumeAndFixedPayload(t *testing.T) {
	e := setupEnv(t)
	ctx := context.Background()
	// Seed personal draft room for u1 session s1.
	roomKey := "personal:u1:s:s1:a:main"
	if err := e.rm.RestoreDraftContent(ctx, roomKey, collab.DraftRestore{Text: "hello draft"}); err != nil {
		t.Fatal(err)
	}

	body, _ := json.Marshal(map[string]any{"prompt_id": "PCommit001", "payload_source": "consume_room"})
	st, data, err := e.svc.CommitPrompt(ctx, adminP(), "s1", body)
	if err != nil {
		t.Fatalf("commit failed: %v", err)
	}
	if st != http.StatusAccepted || data["state"] != "dispatching" || data["updated_doc_state"] == "" {
		t.Fatalf("unexpected commit response: st=%d data=%v", st, data)
	}
	// Draft consumed in CRDT room.
	rkText := ""
	_ = e.rm.WithRoom(ctx, roomKey, func(r *collab.Room) error {
		rkText = r.TextLocked()
		return nil
	})
	if rkText != "" {
		t.Fatalf("draft text not consumed: %q", rkText)
	}
	// Same prompt_id replay is idempotent (outbox still 1 row).
	_, _, err = e.svc.CommitPrompt(ctx, adminP(), "s1", body)
	if err != nil {
		t.Fatal(err)
	}
	var cnt int
	_ = e.st.Bun().QueryRowContext(ctx, `SELECT COUNT(*) FROM outbox_prompts WHERE prompt_id = ?`, "PCommit001").Scan(&cnt)
	if cnt != 1 {
		t.Fatalf("expected 1 outbox row, got %d", cnt)
	}

	// Empty consume_room -> nothing to send 40001.
	bodyEmpty := []byte(`{"prompt_id":"PEmpty0001","payload_source":"consume_room"}`)
	_, _, err = e.svc.CommitPrompt(ctx, adminP(), "s1", bodyEmpty)
	var se *ServiceError
	if !asServiceErr(err, &se) || se.Code != 40001 {
		t.Fatalf("expected nothing to send 40001, got %v", err)
	}

	// fixed_payload does not consume draft text.
	_ = e.rm.RestoreDraftContent(ctx, roomKey, collab.DraftRestore{Text: "keep me"})
	fb, _ := json.Marshal(map[string]any{
		"prompt_id": "PFixed0001", "payload_source": "fixed_payload",
		"content": []map[string]any{{"type": "text", "text": "fixed snapshot text"}},
	})
	st, _, err = e.svc.CommitPrompt(ctx, adminP(), "s1", fb)
	if err != nil || st != http.StatusAccepted {
		t.Fatalf("fixed payload commit failed: st=%d err=%v", st, err)
	}
	_ = e.rm.WithRoom(ctx, roomKey, func(r *collab.Room) error {
		rkText = r.TextLocked()
		return nil
	})
	if rkText != "keep me" {
		t.Fatalf("fixed_payload should not consume draft, got %q", rkText)
	}
	row, _ := store.GetOutbox(ctx, e.st.Bun(), "PFixed0001")
	if !strings.Contains(row.BodyJSON, "fixed snapshot text") {
		t.Fatalf("unexpected outbox body_json: %s", row.BodyJSON)
	}

	// Security: forged room_key targeting another user's personal room rejected.
	forge, _ := json.Marshal(map[string]any{
		"prompt_id": "PForge001", "payload_source": "consume_room", "room_key": "personal:otheruser:s:s1:a:main",
	})
	_, _, err = e.svc.CommitPrompt(ctx, tenancy.Principal{UserID: "u1"}, "s1", forge)
	if !asServiceErr(err, &se) || se.HTTPStatus != 403 {
		t.Fatalf("forged personal room key must be 403, got %v", err)
	}
	// Invalid prompt_id characters rejected.
	_, _, err = e.svc.CommitPrompt(ctx, adminP(), "s1", []byte(`{"prompt_id":"bad id!","content":[{"type":"text","text":"x"}],"payload_source":"fixed_payload"}`))
	if !asServiceErr(err, &se) || se.Code != 40001 {
		t.Fatalf("bad prompt_id should 40001, got %v", err)
	}
}

func asServiceErr(err error, target **ServiceError) bool {
	for err != nil {
		if se, ok := err.(*ServiceError); ok {
			*target = se
			return true
		}
		u, ok := err.(interface{ Unwrap() error })
		if !ok {
			return false
		}
		err = u.Unwrap()
	}
	return false
}

func TestCommitFastPathSubmittedAndCanSendExtra(t *testing.T) {
	e := setupEnv(t)
	ctx := context.Background()
	// Wrap commit to simulate immediate worker ack.
	orig := e.svc.cfg.Rooms
	e.svc.cfg.Rooms = &ackRoomWrapper{inner: orig, db: e.st.Bun()}
	body := []byte(`{"prompt_id":"PFast001","payload_source":"fixed_payload","content":[{"type":"text","text":"quick"}]}`)
	st, data, err := e.svc.CommitPrompt(ctx, adminP(), "s1", body)
	if err != nil || st != http.StatusOK || data["state"] != "submitted" || data["delivery_state"] != "submitted" {
		t.Fatalf("expected fast 200 submitted, got st=%d data=%v err=%v", st, data, err)
	}

	// CanSendExtra false blocks (preparing_fork).
	e.svc.cfg.CanSendExtra = func(ctx context.Context, p tenancy.Principal, sid string) (bool, string, error) {
		return false, "PREPARING_FORK", nil
	}
	_, _, err = e.svc.CommitPrompt(ctx, adminP(), "s1", body)
	var se *ServiceError
	if !asServiceErr(err, &se) || se.HTTPStatus != 409 || se.Details["reason"] != "PREPARING_FORK" {
		t.Fatalf("expected CanSendExtra block, got %v", err)
	}
}

type ackRoomWrapper struct {
	inner RoomCommitter
	db    *bun.DB
}

func (w *ackRoomWrapper) CommitSend(ctx context.Context, in collab.CommitInput) (*collab.CommitResult, error) {
	res, err := w.inner.CommitSend(ctx, in)
	if err != nil {
		return nil, err
	}
	if res.Kind == collab.PromptKindPrompt {
		_, _ = store.SetOutboxStateCAS(ctx, w.db, in.PromptID, store.OutboxStatePending, store.OutboxStateSubmitted, time.Now().UnixMilli())
	}
	return res, nil
}

func TestStopSessionScopesAndOutboxWithdraw(t *testing.T) {
	e := setupEnv(t)
	ctx := context.Background()
	// Seed one gateway outbox pending row on s1 and one on other session s2.
	insertOutbox := func(pid, sid string) {
		_, err := e.st.Bun().ExecContext(ctx, `INSERT INTO outbox_prompts
			(prompt_id, upstream_prompt_id, session_id, agent_id, user_id, delivery_seq, delivery_state, attachments_ready, body_json, body_rev, attempt_count, intent_ttl_ms, created_at_ms, updated_at_ms)
			VALUES (?, ?, ?, 'main', 'u1', 1, 'pending', 1, '{"content":[{"type":"text","text":"x"}]}', 1, 0, 60000, 1000, 1000)`, pid, pid, sid)
		if err != nil {
			t.Fatal(err)
		}
	}
	insertOutbox("gw_p1", "s1")
	insertOutbox("gw_other", "s2")

	e.mu.Lock()
	e.doerFn = func(method, path string, body []byte) *upstream.UpstreamResponse {
		if method == http.MethodGet && path == "/sessions/s1/prompts" {
			return &upstream.UpstreamResponse{HTTPStatus: 200, Code: 0, Data: json.RawMessage(`{"active":null,"queued":[{"prompt_id":"q1"},{"prompt_id":"q2"}]}`)}
		}
		if strings.Contains(path, "/prompts/q2:abort") {
			return &upstream.UpstreamResponse{HTTPStatus: 404, Code: 40402, Msg: "already gone"}
		}
		return &upstream.UpstreamResponse{HTTPStatus: 200, Code: 0, Data: json.RawMessage(`{"cancelled":true}`)}
	}
	e.mu.Unlock()

	// Default include_gateway_outbox=false does NOT silently drop outbox rows.
	out, err := e.svc.StopSession(ctx, adminP(), "s1", []byte(`{"scope":"all_pending"}`))
	if err != nil {
		t.Fatalf("stop failed: %v", err)
	}
	if out["scope"] != "all_pending" || out["withdrawn_count"].(int) != 2 || out["gateway_outbox_pending_count"] != 1 {
		t.Fatalf("unexpected stop response: %v", out)
	}
	// Verify aborts happened before :cancel in recorded call order.
	e.mu.Lock()
	calls := append([]string(nil), e.calls...)
	e.mu.Unlock()
	cancelIdx := -1
	abortQ1 := -1
	for i, c := range calls {
		if strings.HasSuffix(c, ":cancel") && cancelIdx == -1 {
			cancelIdx = i
		}
		if strings.Contains(c, "q1:abort") {
			abortQ1 = i
		}
	}
	if cancelIdx == -1 || abortQ1 == -1 || abortQ1 > cancelIdx {
		t.Fatalf("expected abort before cancel, calls=%v", calls)
	}
	// gw_p1 still pending (not silently withdrawn).
	r, _ := store.GetOutbox(ctx, e.st.Bun(), "gw_p1")
	if r.DeliveryState != store.OutboxStatePending {
		t.Fatalf("default stop must not withdraw gateway outbox, state=%s", r.DeliveryState)
	}

	// Withdraw specific prompt_ids must not touch other session rows.
	wOut, err := e.svc.WithdrawOutbox(ctx, adminP(), "s1", []byte(`{"all_pending":false,"prompt_ids":["gw_p1","gw_other"]}`))
	if err != nil {
		t.Fatalf("withdraw failed: %v", err)
	}
	if len(wOut["withdrawn_prompt_ids"].([]string)) != 1 || wOut["withdrawn_prompt_ids"].([]string)[0] != "gw_p1" {
		t.Fatalf("cross-session withdraw leaked or missed: %v", wOut)
	}
	// include_gateway_outbox=true withdraws pending gateway outbox rows too.
	insertOutbox("gw_p2", "s1")
	stop2, err := e.svc.StopSession(ctx, adminP(), "s1", []byte(`{"scope":"active","include_gateway_outbox":true}`))
	if err != nil {
		t.Fatalf("stop2 failed: %v", err)
	}
	if len(stop2["gateway_outbox_withdrawn_prompt_ids"].([]string)) != 1 {
		t.Fatalf("expected 1 withdrawn gateway outbox row, got %v", stop2)
	}

	// Invalid scope / non-writable principal.
	_, err = e.svc.StopSession(ctx, adminP(), "s1", []byte(`{"scope":"bogus"}`))
	var se *ServiceError
	if !asServiceErr(err, &se) || se.Code != 40001 {
		t.Fatalf("bad scope expected 40001, got %v", err)
	}
	_, err = e.svc.StopSession(ctx, tenancy.Principal{UserID: "member1"}, "s1", []byte(`{"scope":"active"}`))
	// Resolver stub allows member1 (canWrite true); test unauthenticated resolver via custom resolver:
	e.svc.cfg.Resolver = stubResolver{canWrite: false}
	_, err = e.svc.StopSession(ctx, tenancy.Principal{UserID: "member1"}, "s1", []byte(`{"scope":"active"}`))
	if !asServiceErr(err, &se) || se.HTTPStatus != 403 {
		t.Fatalf("non-writer stop must be 403, got %v", err)
	}
}

func TestCompensatorAndSweeperAndDraftList(t *testing.T) {
	e := setupEnv(t)
	ctx := context.Background()
	roomKey := "personal:u1:s:s1:a:main"
	_ = e.rm.RestoreDraftContent(ctx, roomKey, collab.DraftRestore{Text: "current typing"})
	// User2 personal draft on s2 must NOT appear in u1's list.
	_ = e.rm.RestoreDraftContent(ctx, "personal:u2:s:s2:a:main", collab.DraftRestore{Text: "secret u2"})

	comp := NewCRDTDraftCompensator(e.rm)
	var noticePayload map[string]any
	comp.OnNotice = func(uid, sid string, notice map[string]any) { noticePayload = notice }
	row := &store.OutboxPrompt{PromptID: "PC1", SessionID: "s1", AgentID: "main", UserID: "u1", BodyJSON: `{"content":[{"type":"text","text":"restore me"}]}`}
	if err := comp.Compensate(ctx, row, delivery.CompensateReasonFailed); err != nil {
		t.Fatalf("compensate failed: %v", err)
	}
	_ = e.rm.WithRoom(ctx, roomKey, func(r *collab.Room) error {
		txt := r.TextLocked()
		if txt != "current typing\n\nrestore me" {
			t.Fatalf("compensation overwrote or misordered text: %q", txt)
		}
		return nil
	})
	if noticePayload == nil || noticePayload["content_preview"] != "restore me" {
		t.Fatalf("compensation notice missing: %v", noticePayload)
	}

	// ListDrafts isolates u1 vs u2 personal rooms.
	dl, err := e.svc.ListDrafts(ctx, tenancy.Principal{UserID: "u1", SystemRole: tenancy.SystemRoleMember}, "", "")
	if err != nil {
		t.Fatalf("ListDrafts: %v", err)
	}
	list := dl["drafts"].([]map[string]any)
	if len(list) != 1 || list[0]["session_id"] != "s1" {
		t.Fatalf("personal draft list leaked other user's draft: %v", list)
	}

	// Sweeper: stuck withdraw_requested row triggers RequestCancel and expired sweep runs.
	_, err = e.st.Bun().ExecContext(ctx, `INSERT INTO outbox_prompts
		(prompt_id, upstream_prompt_id, session_id, agent_id, user_id, delivery_seq, delivery_state, attachments_ready, body_json, body_rev, attempt_count, intent_ttl_ms, created_at_ms, updated_at_ms)
		VALUES ('stuck_w', 'stuck_w', 's1', 'main', 'u1', 9, 'withdraw_requested', 1, '{}', 1, 0, 60000, 1, 1)`)
	if err != nil {
		t.Fatal(err)
	}
	n, err := e.svc.SweepOnce(ctx)
	if err != nil || n < 2 {
		t.Fatalf("SweepOnce expected >=2 processed, got %d err=%v", n, err)
	}
	e.canc.mu.Lock()
	foundStuck := false
	for _, id := range e.canc.cancelCalls {
		if id == "stuck_w" {
			foundStuck = true
		}
	}
	sweeps := e.canc.sweepCalls
	e.canc.mu.Unlock()
	if !foundStuck || sweeps == 0 {
		t.Fatalf("sweeper did not converge stuck withdraw_requested: calls=%v sweeps=%d", e.canc.cancelCalls, sweeps)
	}
}

func TestConcurrentCommitSamePromptIDSingleOutbox(t *testing.T) {
	e := setupEnv(t)
	ctx := context.Background()
	var wg sync.WaitGroup
	var okCount atomic.Int32
	body := []byte(`{"prompt_id":"PRace0001","payload_source":"fixed_payload","content":[{"type":"text","text":"race body"}]}`)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _, err := e.svc.CommitPrompt(ctx, adminP(), "s1", body)
			if err == nil {
				okCount.Add(1)
			}
		}()
	}
	wg.Wait()
	if okCount.Load() != 16 {
		t.Fatalf("expected all 16 concurrent idempotent commits to succeed, got %d", okCount.Load())
	}
	var cnt int
	_ = e.st.Bun().QueryRowContext(ctx, `SELECT COUNT(*) FROM outbox_prompts WHERE prompt_id = 'PRace0001'`).Scan(&cnt)
	if cnt != 1 {
		t.Fatalf("expected 1 outbox row after 16 concurrent commits, got %d", cnt)
	}
}
