package delivery

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/riverqueue/river"
	"github.com/simiooo/kimimi-gateway/internal/jobs"
	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/stretchr/testify/require"
	"github.com/uptrace/bun"
)

func discardTestLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func newTestStore(t *testing.T) *store.Store {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{Driver: "sqlite", DataDir: t.TempDir()})
	require.NoError(t, err)
	require.NoError(t, store.RunMigrations(ctx, st))
	t.Cleanup(func() {
		require.NoError(t, st.Close())
	})
	return st
}

func waitForCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func defaultTestConfig() Config {
	return Config{
		MaxAttempts:        DefaultMaxAttempts,
		IntentTTLDefaultMs: DefaultIntentTTLMs,
		ReconcileTimeout:   500 * time.Millisecond,
		RequestTimeout:     1 * time.Second,
		NowMs:              func() int64 { return 2000 },
		Logger:             discardTestLogger(),
	}
}

type outboxSeed struct {
	PromptID         string
	UpstreamPromptID string
	SessionID        string
	AgentID          string
	UserID           string
	DraftID          *string
	AttachmentsReady bool
	BodyJSON         string
	IntentTTLMs      int64
	CreatedAtMs      int64
	UpdatedAtMs      int64
	DeliveryState    string
}

func seedOutbox(t *testing.T, st *store.Store, seed outboxSeed) *store.OutboxPrompt {
	t.Helper()
	if seed.SessionID == "" {
		seed.SessionID = "sess-1"
	}
	if seed.AgentID == "" {
		seed.AgentID = "main"
	}
	if seed.UserID == "" {
		seed.UserID = "user-1"
	}
	if seed.AttachmentsReady == false {
		// Default to ready unless explicitly overridden via SeedNotReady helper.
		seed.AttachmentsReady = true
	}
	if seed.BodyJSON == "" {
		seed.BodyJSON = fmt.Sprintf(`{"prompt_id":%q,"content":[{"type":"text","text":"hello"}]}`, seed.PromptID)
	}
	if seed.IntentTTLMs == 0 {
		seed.IntentTTLMs = 60000
	}
	if seed.CreatedAtMs == 0 {
		seed.CreatedAtMs = 1000
	}
	if seed.UpdatedAtMs == 0 {
		seed.UpdatedAtMs = seed.CreatedAtMs
	}
	ctx := context.Background()
	var out *store.OutboxPrompt
	err := st.Bun().RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		p, err := store.InsertOutboxTx(ctx, tx, store.NewOutboxPrompt{
			PromptID:         seed.PromptID,
			UpstreamPromptID: seed.UpstreamPromptID,
			SessionID:        seed.SessionID,
			AgentID:          seed.AgentID,
			UserID:           seed.UserID,
			DraftID:          seed.DraftID,
			AttachmentsReady: seed.AttachmentsReady,
			BodyJSON:         seed.BodyJSON,
			IntentTTLMs:      seed.IntentTTLMs,
			CreatedAtMs:      seed.CreatedAtMs,
			UpdatedAtMs:      seed.UpdatedAtMs,
		})
		if err != nil {
			return err
		}
		out = p
		return nil
	})
	require.NoError(t, err)
	if seed.DeliveryState != "" && seed.DeliveryState != store.OutboxStatePending {
		res, err := st.SQLDB().ExecContext(ctx,
			`UPDATE outbox_prompts SET delivery_state = ?, updated_at_ms = ? WHERE prompt_id = ?`,
			seed.DeliveryState, seed.UpdatedAtMs, seed.PromptID)
		require.NoError(t, err)
		n, err := res.RowsAffected()
		require.NoError(t, err)
		require.Equal(t, int64(1), n)
		out.DeliveryState = seed.DeliveryState
	}
	return out
}

func seedNotReadyOutbox(t *testing.T, st *store.Store, promptID, sessionID, agentID, body string) *store.OutboxPrompt {
	t.Helper()
	if sessionID == "" {
		sessionID = "sess-1"
	}
	if agentID == "" {
		agentID = "main"
	}
	ctx := context.Background()
	var out *store.OutboxPrompt
	err := st.Bun().RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		p, err := store.InsertOutboxTx(ctx, tx, store.NewOutboxPrompt{
			PromptID:         promptID,
			SessionID:        sessionID,
			AgentID:          agentID,
			UserID:           "user-1",
			AttachmentsReady: false,
			BodyJSON:         body,
			IntentTTLMs:      60000,
			CreatedAtMs:      1000,
			UpdatedAtMs:      1000,
		})
		if err != nil {
			return err
		}
		out = p
		return nil
	})
	require.NoError(t, err)
	return out
}

func getRow(t *testing.T, st *store.Store, promptID string) *store.OutboxPrompt {
	t.Helper()
	p, err := store.GetOutbox(context.Background(), st.Bun(), promptID)
	require.NoError(t, err)
	return p
}

func getState(t *testing.T, st *store.Store, promptID string) string {
	t.Helper()
	return getRow(t, st, promptID).DeliveryState
}

type putCall struct {
	SessionID        string
	UpstreamPromptID string
	Body             []byte
	Number           int
}

type abortCall struct {
	SessionID        string
	UpstreamPromptID string
}

type fakeUpstream struct {
	mu sync.Mutex

	puts         []putCall
	aborts       []abortCall
	getPromptsN  int
	getTurnsN    int
	turnsPageSz  int
	lastAbortCtx error

	putFn       func(ctx context.Context, sessionID, upstreamID string, body []byte, callNumber int) (UpstreamCallResult, error)
	getPromptsF func(ctx context.Context, sessionID string) (UpstreamCallResult, error)
	getTurnsF   func(ctx context.Context, sessionID, agentID string, pageSize int) (UpstreamCallResult, error)
	abortFn     func(ctx context.Context, sessionID, upstreamID string) (UpstreamCallResult, error)
}

func newFakeUpstream() *fakeUpstream { return &fakeUpstream{} }

func (f *fakeUpstream) PutPrompt(ctx context.Context, sessionID, upstreamPromptID string, bodyJSON []byte) (UpstreamCallResult, error) {
	f.mu.Lock()
	callNumber := len(f.puts) + 1
	bodyCopy := append([]byte(nil), bodyJSON...)
	f.puts = append(f.puts, putCall{SessionID: sessionID, UpstreamPromptID: upstreamPromptID, Body: bodyCopy, Number: callNumber})
	fn := f.putFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, sessionID, upstreamPromptID, bodyCopy, callNumber)
	}
	return okEnvelope(map[string]any{"submitted": true, "accepted_as": "turn"}), nil
}

func (f *fakeUpstream) GetPrompts(ctx context.Context, sessionID string) (UpstreamCallResult, error) {
	f.mu.Lock()
	f.getPromptsN++
	fn := f.getPromptsF
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, sessionID)
	}
	return okEnvelope(map[string]any{"active": nil, "queued": []any{}}), nil
}

func (f *fakeUpstream) GetRecentTurns(ctx context.Context, sessionID, agentID string, pageSize int) (UpstreamCallResult, error) {
	f.mu.Lock()
	f.getTurnsN++
	f.turnsPageSz = pageSize
	fn := f.getTurnsF
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, sessionID, agentID, pageSize)
	}
	return okEnvelope(map[string]any{"turns": []any{}}), nil
}

func (f *fakeUpstream) AbortPrompt(ctx context.Context, sessionID, upstreamPromptID string) (UpstreamCallResult, error) {
	f.mu.Lock()
	f.aborts = append(f.aborts, abortCall{SessionID: sessionID, UpstreamPromptID: upstreamPromptID})
	fn := f.abortFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, sessionID, upstreamPromptID)
	}
	return errEnvelope(404, 40402, "prompt not found"), nil
}

func (f *fakeUpstream) putCalls() []putCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]putCall, len(f.puts))
	copy(out, f.puts)
	return out
}

func (f *fakeUpstream) putCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.puts)
}

func (f *fakeUpstream) abortCalls() []abortCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]abortCall, len(f.aborts))
	copy(out, f.aborts)
	return out
}

func (f *fakeUpstream) abortCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.aborts)
}

func (f *fakeUpstream) counts() (prompts, turns int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.getPromptsN, f.getTurnsN
}

func okEnvelope(data map[string]any) UpstreamCallResult {
	raw, _ := json.Marshal(map[string]any{"code": 0, "msg": "ok", "data": data})
	return UpstreamCallResult{HTTPStatus: 200, Code: 0, Msg: "ok", Data: data, RawBody: raw}
}

func errEnvelope(status, code int, msg string) UpstreamCallResult {
	raw, _ := json.Marshal(map[string]any{"code": code, "msg": msg})
	return UpstreamCallResult{HTTPStatus: status, Code: code, Msg: msg, RawBody: raw}
}

func ackSubmitted(acceptedAs string) UpstreamCallResult {
	return okEnvelope(map[string]any{"submitted": true, "accepted_as": acceptedAs})
}

func ackAbortedCached() UpstreamCallResult {
	return okEnvelope(map[string]any{"submitted": false, "aborted": true})
}

func ackSubmittedFalse() UpstreamCallResult {
	return okEnvelope(map[string]any{"submitted": false})
}

func promptsResult(active string, queued []string) UpstreamCallResult {
	data := map[string]any{"active": nil, "queued": []any{}}
	if active != "" {
		data["active"] = map[string]any{"prompt_id": active}
	}
	q := make([]any, 0, len(queued))
	for _, id := range queued {
		q = append(q, map[string]any{"prompt_id": id})
	}
	data["queued"] = q
	return okEnvelope(data)
}

func turnsResult(turnID string, promptIDs []string) UpstreamCallResult {
	ids := make([]any, 0, len(promptIDs))
	for _, id := range promptIDs {
		ids = append(ids, id)
	}
	return okEnvelope(map[string]any{
		"turns": []any{map[string]any{"turn_id": turnID, "prompt_ids": ids}},
	})
}

type compRecord struct {
	PromptID string
	Reason   string
	State    string
	Body     string
	Attempt  int64
}

type fakeCompensator struct {
	mu    sync.Mutex
	calls []compRecord
	err   error
}

func (c *fakeCompensator) Compensate(ctx context.Context, outbox *store.OutboxPrompt, reason string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, compRecord{
		PromptID: outbox.PromptID,
		Reason:   reason,
		State:    outbox.DeliveryState,
		Body:     outbox.BodyJSON,
		Attempt:  outbox.AttemptCount,
	})
	return c.err
}

func (c *fakeCompensator) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.calls)
}

func (c *fakeCompensator) countFor(promptID string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, rec := range c.calls {
		if rec.PromptID == promptID {
			n++
		}
	}
	return n
}

func (c *fakeCompensator) records() []compRecord {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]compRecord, len(c.calls))
	copy(out, c.calls)
	return out
}

type fakePublisher struct {
	mu             sync.Mutex
	events         []PromptDeliveryEvent
	panicOnPublish bool
}

func (p *fakePublisher) PublishPromptDelivery(ctx context.Context, event PromptDeliveryEvent) {
	p.mu.Lock()
	p.events = append(p.events, event)
	shouldPanic := p.panicOnPublish
	p.mu.Unlock()
	if shouldPanic {
		panic("publisher boom")
	}
}

func (p *fakePublisher) all() []PromptDeliveryEvent {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]PromptDeliveryEvent, len(p.events))
	copy(out, p.events)
	return out
}

func (p *fakePublisher) states() []string {
	evs := p.all()
	out := make([]string, 0, len(evs))
	for _, ev := range evs {
		out = append(out, ev.State)
	}
	return out
}

func (p *fakePublisher) last() PromptDeliveryEvent {
	evs := p.all()
	if len(evs) == 0 {
		return PromptDeliveryEvent{}
	}
	return evs[len(evs)-1]
}

type fakeRefresher struct {
	mu    sync.Mutex
	calls int
	fn    func(body []byte) ([]byte, bool, error)
}

func (r *fakeRefresher) RefreshPromptFileIDs(ctx context.Context, bodyJSON []byte) ([]byte, bool, error) {
	r.mu.Lock()
	r.calls++
	fn := r.fn
	r.mu.Unlock()
	if fn != nil {
		return fn(bodyJSON)
	}
	return bodyJSON, false, nil
}

func (r *fakeRefresher) callCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

type fakeReuploader struct {
	mu    sync.Mutex
	calls int
	fn    func(body []byte) ([]byte, bool, error)
}

func (r *fakeReuploader) ReuploadStaleFiles(ctx context.Context, bodyJSON []byte) ([]byte, bool, error) {
	r.mu.Lock()
	r.calls++
	fn := r.fn
	r.mu.Unlock()
	if fn != nil {
		return fn(bodyJSON)
	}
	return bodyJSON, false, nil
}

func (r *fakeReuploader) callCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

func sequentialIDGen(prefix string) func() string {
	var mu sync.Mutex
	n := 0
	return func() string {
		mu.Lock()
		defer mu.Unlock()
		n++
		return fmt.Sprintf("%s-%02d", prefix, n)
	}
}

type testHarness struct {
	st   *store.Store
	up   *fakeUpstream
	comp *fakeCompensator
	pub  *fakePublisher
	ref  *fakeRefresher
	reup *fakeReuploader
	orch *Orchestrator
	cfg  Config
}

func newHarness(t *testing.T, cfg Config, opts ...Option) *testHarness {
	t.Helper()
	st := newTestStore(t)
	up := newFakeUpstream()
	comp := &fakeCompensator{}
	pub := &fakePublisher{}
	allOpts := []Option{
		WithDraftCompensator(comp),
		WithEventPublisher(pub),
	}
	allOpts = append(allOpts, opts...)
	orch := NewOrchestrator(st.Bun(), up, cfg, allOpts...)
	return &testHarness{st: st, up: up, comp: comp, pub: pub, orch: orch, cfg: cfg}
}

func (h *testHarness) requireState(t *testing.T, promptID, want string) {
	t.Helper()
	require.Equal(t, want, getState(t, h.st, promptID), "outbox state for %s", promptID)
}

func newRiverTestClient(t *testing.T, st *store.Store, worker *jobs.PromptDeliveryWorker) *river.Client[*sql.Tx] {
	t.Helper()
	workers := river.NewWorkers()
	river.AddWorker(workers, worker)
	cfg := jobs.DefaultRiverConfig(workers)
	cfg.FetchCooldown = 5 * time.Millisecond
	cfg.FetchPollInterval = 25 * time.Millisecond
	cfg.SoftStopTimeout = 2 * time.Second
	client, err := jobs.NewRiverClient("sqlite", st.SQLDB(), cfg)
	require.NoError(t, err)
	worker.RiverClient = client
	return client
}

func execSQL(t *testing.T, st *store.Store, query string, args ...any) {
	t.Helper()
	_, err := st.SQLDB().ExecContext(context.Background(), query, args...)
	require.NoError(t, err)
}

func setAttemptCount(t *testing.T, st *store.Store, promptID string, n int64) {
	t.Helper()
	execSQL(t, st, `UPDATE outbox_prompts SET attempt_count = ? WHERE prompt_id = ?`, n, promptID)
}

func setBodyRev(t *testing.T, st *store.Store, promptID string, rev int64) {
	t.Helper()
	execSQL(t, st, `UPDATE outbox_prompts SET body_rev = ? WHERE prompt_id = ?`, rev, promptID)
}

func setIntentTTL(t *testing.T, st *store.Store, promptID string, ttl int64) {
	t.Helper()
	execSQL(t, st, `UPDATE outbox_prompts SET intent_ttl_ms = ? WHERE prompt_id = ?`, ttl, promptID)
}

func setDeliveryState(t *testing.T, st *store.Store, promptID, state string) {
	t.Helper()
	execSQL(t, st, `UPDATE outbox_prompts SET delivery_state = ? WHERE prompt_id = ?`, state, promptID)
}
