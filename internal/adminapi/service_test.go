package adminapi

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/simiooo/kimimi-gateway/internal/jobs"
	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/simiooo/kimimi-gateway/internal/supervisor"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

type fakeSup struct {
	st        supervisor.Status
	logs      []string
	busy      bool
	startCall int
	stopCall  int
	restartFn bool
}

func (f *fakeSup) Status() supervisor.Status { return f.st }
func (f *fakeSup) Start(ctx context.Context) error {
	f.startCall++
	if f.st.State == supervisor.StateRunning {
		return nil
	}
	f.st.State = supervisor.StateRunning
	f.st.PID = 4242
	f.st.Ready = true
	f.st.StartedAt = time.Now()
	return nil
}
func (f *fakeSup) Stop(ctx context.Context, force bool) error {
	f.stopCall++
	f.st.State = supervisor.StateStopped
	f.st.PID = 0
	return nil
}
func (f *fakeSup) Restart(ctx context.Context, opts supervisor.RestartOptions) error {
	f.restartFn = true
	if f.busy && !opts.Force {
		return &supervisor.BusyError{BusyCount: 2}
	}
	f.st.State = supervisor.StateRunning
	f.st.Ready = true
	return nil
}
func (f *fakeSup) ResetCircuit(ctx context.Context) error { return nil }
func (f *fakeSup) Logs(tail int) []string                 { return f.logs }

type fakeRiver struct {
	jobs  map[int64]*rivertype.JobRow
	retry int64
}

func (f *fakeRiver) JobList(ctx context.Context, p *river.JobListParams) (*river.JobListResult, error) {
	out := &river.JobListResult{}
	var states []string
	if p != nil {
		v := reflect.ValueOf(p).Elem().FieldByName("states")
		for i := 0; i < v.Len(); i++ {
			states = append(states, v.Index(i).String())
		}
	}
	for _, j := range f.jobs {
		if len(states) > 0 {
			match := false
			for _, st := range states {
				if string(j.State) == st {
					match = true
				}
			}
			if !match {
				continue
			}
		}
		out.Jobs = append(out.Jobs, j)
	}
	return out, nil
}
func (f *fakeRiver) JobGet(ctx context.Context, id int64) (*rivertype.JobRow, error) {
	if j, ok := f.jobs[id]; ok {
		return j, nil
	}
	return nil, errors.New("not found")
}
func (f *fakeRiver) JobRetry(ctx context.Context, id int64) (*rivertype.JobRow, error) {
	j, ok := f.jobs[id]
	if !ok {
		return nil, errors.New("not found")
	}
	j.State = rivertype.JobStateAvailable
	f.retry = id
	return j, nil
}
func (f *fakeRiver) JobCancel(ctx context.Context, id int64) (*rivertype.JobRow, error) {
	j, ok := f.jobs[id]
	if !ok {
		return nil, errors.New("not found")
	}
	j.State = rivertype.JobStateCancelled
	return j, nil
}
func (f *fakeRiver) QueueList(ctx context.Context, p *river.QueueListParams) (*river.QueueListResult, error) {
	return &river.QueueListResult{}, nil
}

type fakeConns struct {
	conns      []ConnectionInfo
	disconnID  string
	revokedUID string
}

func (f *fakeConns) ListConnections() []ConnectionInfo { return f.conns }
func (f *fakeConns) Disconnect(id, reason string) bool {
	f.disconnID = id
	for i, c := range f.conns {
		if c.ConnID == id {
			f.conns = append(f.conns[:i], f.conns[i+1:]...)
			return true
		}
	}
	return false
}

type fakeResolver struct{ canRead bool }

func (f fakeResolver) Resolve(ctx context.Context, p tenancy.Principal, ref tenancy.ResourceRef) (tenancy.Decision, error) {
	return tenancy.Decision{CanRead: f.canRead}, nil
}

func setupService(t *testing.T) (*Service, *fakeSup, *fakeRiver, *fakeConns) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	db, err := store.Open(ctx, store.Config{Driver: "sqlite", DataDir: dir, DSN: "file:" + dir + "/test.sqlite"})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := store.RunMigrations(ctx, db); err != nil {
		t.Fatalf("migrations: %v", err)
	}
	sup := &fakeSup{
		st:   supervisor.Status{State: supervisor.StateRunning, Mode: supervisor.ModeManaged, PID: 4242, Ready: true, StartedAt: time.Now().Add(-10 * time.Second)},
		logs: []string{"server started at http://127.0.0.1:1/#token=supersecret", "Authorization: Bearer abcdefghijk"},
	}
	fr := &fakeRiver{jobs: map[int64]*rivertype.JobRow{
		11: {ID: 11, Kind: "prompt_delivery", Queue: "default", State: rivertype.JobStateAvailable, CreatedAt: time.Now()},
		12: {ID: 12, Kind: "prompt_delivery", Queue: "default", State: rivertype.JobStateDiscarded, CreatedAt: time.Now()},
	}}
	fc := &fakeConns{conns: []ConnectionInfo{{ConnID: "c1", UserID: "u2", DeviceName: "pixel"}}}
	svc := NewService(Config{
		DB: db.Bun(), River: fr, Supervisor: sup, Connections: fc, Resolver: fakeResolver{canRead: true},
		GatewayVersion: "0.1.0-test", InstanceID: "gw_test",
		BusySessions: func(ctx context.Context) []string { return []string{"s-busy"} },
		RevokeUserSessions: func(ctx context.Context, uid string) error {
			fc.revokedUID = uid
			return nil
		},
	})
	t.Cleanup(svc.Close)
	return svc, sup, fr, fc
}

func setupHTTP(t *testing.T, svc *Service) http.Handler {
	t.Helper()
	return NewHandler(svc, func(r *http.Request) (tenancy.Principal, bool) {
		uid := r.Header.Get("X-User")
		if uid == "" {
			uid = "admin1"
		}
		role := tenancy.SystemRoleAdmin
		if r.Header.Get("X-Member") == "1" {
			role = tenancy.SystemRoleMember
		}
		return tenancy.Principal{UserID: uid, SystemRole: role}, true
	})
}

func req(t *testing.T, h http.Handler, method, path string, body string, member bool) (int, map[string]any, []byte) {
	t.Helper()
	r := httptest.NewRequest(method, path, bytes.NewBufferString(body))
	if body != "" {
		r.Header.Set("Content-Type", "application/json")
	}
	if member {
		r.Header.Set("X-Member", "1")
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	var m map[string]any
	_ = json.Unmarshal(w.Body.Bytes(), &m)
	return w.Code, m, w.Body.Bytes()
}

func TestAdminProcessPermissionsBusyAndRedaction(t *testing.T) {
	svc, _, _, _ := setupService(t)
	h := setupHTTP(t, svc)

	// Non-admin forbidden on process & logs.
	if st, _, _ := req(t, h, "GET", "/api/v1/admin/process", "", true); st != 403 {
		t.Fatalf("non-admin process get should be 403, got %d", st)
	}

	st, m, _ := req(t, h, "GET", "/api/v1/admin/process", "", false)
	if st != 200 || m["data"].(map[string]any)["state"] != "active" {
		t.Fatalf("unexpected process info: %d %v", st, m)
	}
	// Verify contract state enum only uses allowed values.
	allowed := map[string]bool{"active": true, "starting": true, "stopping": true, "inactive": true, "restarting": true, "backoff": true, "failed": true}
	if !allowed[m["data"].(map[string]any)["state"].(string)] {
		t.Fatalf("state not in contract enum: %v", m["data"])
	}

	_, m, _ = req(t, h, "GET", "/api/v1/admin/process/logs?tail=10", "", false)
	lines := m["data"].(map[string]any)["lines"].([]any)
	for _, l := range lines {
		line := l.(map[string]any)["line"].(string)
		if bytes.Contains([]byte(line), []byte("supersecret")) || bytes.Contains([]byte(line), []byte("abcdefghijk")) {
			t.Fatalf("token not redacted: %s", line)
		}
	}

	// Start idempotent 200.
	st, _, _ = req(t, h, "POST", "/api/v1/admin/process:start", "{}", false)
	if st != 200 {
		t.Fatalf("process start expected 200, got %d", st)
	}
	// Stop -> 200.
	st, _, _ = req(t, h, "POST", "/api/v1/admin/process:stop", "{}", false)
	if st != 200 {
		t.Fatalf("process stop expected 200, got %d", st)
	}

	// Busy restart without allow_interrupt_running -> 409 PROCESS_BUSY + busy_sessions.
	svc.cfg.Supervisor.(*fakeSup).busy = true
	st, m, _ = req(t, h, "POST", "/api/v1/admin/process:restart", `{"allow_interrupt_running":false}`, false)
	if st != 409 {
		t.Fatalf("expected 409 for busy restart, got %d %v", st, m)
	}
	det, _ := m["details"].(map[string]any)
	if det == nil || det["reason"] != "PROCESS_BUSY" {
		t.Fatalf("expected details.reason=PROCESS_BUSY, got %v", m)
	}
	if bs, ok := det["busy_sessions"].([]any); !ok || len(bs) != 1 || bs[0] != "s-busy" {
		t.Fatalf("expected busy_sessions list, got %v", det)
	}
	// With allow_interrupt_running=true -> 200.
	st, _, _ = req(t, h, "POST", "/api/v1/admin/process:restart", `{"allow_interrupt_running":true}`, false)
	if st != 200 {
		t.Fatalf("expected restart success 200, got %d", st)
	}
}

func TestConnectionsDisconnectEventsDiagnosticsAndRateLimit(t *testing.T) {
	svc, _, _, fc := setupService(t)
	h := setupHTTP(t, svc)

	st, m, _ := req(t, h, "GET", "/api/v1/admin/connections", "", false)
	if st != 200 || len(m["data"].(map[string]any)["connections"].([]any)) != 1 {
		t.Fatalf("connections list failed: %d %v", st, m)
	}
	st, m, _ = req(t, h, "POST", "/api/v1/admin/connections/c1:disconnect", `{"revoke_refresh_tokens":true}`, false)
	if st != 200 {
		t.Fatalf("disconnect failed: %d %v", st, m)
	}
	d := m["data"].(map[string]any)
	if d["conn_id"] != "c1" || d["disconnected"] != true || d["revoked_refresh_tokens"] != true || fc.revokedUID != "u2" {
		t.Fatalf("disconnect response mismatch: %v", d)
	}

	// Events pagination.
	for i := 0; i < 10; i++ {
		svc.Events().Add(GovernanceEvent{Type: "test.event", Summary: "e"})
	}
	_, m, _ = req(t, h, "GET", "/api/v1/admin/events?limit=5", "", false)
	ed := m["data"].(map[string]any)
	if len(ed["events"].([]any)) != 5 {
		t.Fatalf("expected 5 events, got %v", ed)
	}
	nextID := int64(ed["next_before_id"].(float64))
	if nextID == 0 {
		t.Fatalf("expected next_before_id > 0")
	}
	_, m2, _ := req(t, h, "GET", "/api/v1/admin/events?limit=5&before_id="+strconvFormat(nextID), "", false)
	evs2 := m2["data"].(map[string]any)["events"].([]any)
	if len(evs2) == 0 || evs2[0].(map[string]any)["id"].(float64) >= float64(nextID) {
		t.Fatalf("before_id pagination broken: %v", evs2)
	}

	// Diagnostics export, download zip, rate limit on 3rd.
	_, m, _ = req(t, h, "POST", "/api/v1/admin/diagnostics:export", "{}", false)
	dd := m["data"].(map[string]any)
	id := dd["id"].(string)
	if id == "" || dd["download_url"] != "/api/v1/admin/diagnostics/"+id+"/download" {
		t.Fatalf("bad export response: %v", dd)
	}
	code, _, raw := req(t, h, "GET", "/api/v1/admin/diagnostics/"+id+"/download", "", false)
	if code != 200 {
		t.Fatalf("download failed: %d", code)
	}
	zr, err := zip.NewReader(bytes.NewReader(raw), int64(len(raw)))
	if err != nil {
		t.Fatalf("invalid zip: %v", err)
	}
	foundOverview := false
	for _, f := range zr.File {
		rc, _ := f.Open()
		b, _ := io.ReadAll(rc)
		rc.Close()
		if f.Name == "overview.json" {
			foundOverview = true
		}
		if bytes.Contains(b, []byte("supersecret")) {
			t.Fatalf("token leaked in diagnostics file %s", f.Name)
		}
	}
	if !foundOverview {
		t.Fatalf("overview.json missing in diagnostics zip")
	}
	// Non-admin download forbidden.
	if st, _, _ := req(t, h, "GET", "/api/v1/admin/diagnostics/"+id+"/download", "", true); st != 403 {
		t.Fatalf("non-admin download should be 403, got %d", st)
	}
	// Second export OK, third rate-limited 429.
	if st, _, _ := req(t, h, "POST", "/api/v1/admin/diagnostics:export", "{}", false); st != 200 {
		t.Fatalf("2nd export should succeed, got %d", st)
	}
	if st, _, _ := req(t, h, "POST", "/api/v1/admin/diagnostics:export", "{}", false); st != 429 {
		t.Fatalf("3rd export should be rate limited 429, got %d", st)
	}
}

func strconvFormat(v int64) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func TestQueuesJobsAndOutbox(t *testing.T) {
	svc, _, fr, _ := setupService(t)
	h := setupHTTP(t, svc)

	_, m, _ := req(t, h, "GET", "/api/v1/admin/queues", "", false)
	qd := m["data"].(map[string]any)
	qs := qd["queues"].([]any)
	if len(qs) != 1 || qs[0].(map[string]any)["available"].(float64) != 1 {
		t.Fatalf("unexpected queues aggregation: %v", qs)
	}
	if len(qd["failed_jobs"].([]any)) != 1 {
		t.Fatalf("expected 1 failed job, got %v", qd["failed_jobs"])
	}

	// Retry river job via colon path (verify conn/river_job_id param clean).
	st, m, _ := req(t, h, "POST", "/api/v1/admin/queues/12:retry", "{}", false)
	if st != 200 || fr.retry != 12 {
		t.Fatalf("river retry failed: %d %v retry=%d", st, m, fr.retry)
	}

	// Registry job ownership + query + cancel + numeric river query.
	ji := svc.Jobs().Create("job_u1", "fork", "u1", "s1", func(ctx context.Context) error { return nil }, nil)
	_ = ji
	// Query as admin includes both registry and river IDs.
	_, m, _ = req(t, h, "POST", "/api/v1/jobs:query", `{"job_ids":["job_u1","11","missing-1"]}`, false)
	jd := m["data"].(map[string]any)
	if len(jd["jobs"].([]any)) != 2 || len(jd["missing_job_ids"].([]any)) != 1 {
		t.Fatalf("unexpected jobs query: %v", jd)
	}
	// Non-owner non-admin cannot see u1's job.
	reqMember := httptest.NewRequest("POST", "/api/v1/jobs:query", bytes.NewBufferString(`{"job_ids":["job_u1"]}`))
	reqMember.Header.Set("X-User", "u2")
	reqMember.Header.Set("X-Member", "1")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, reqMember)
	_ = json.Unmarshal(rec.Body.Bytes(), &m)
	jd = m["data"].(map[string]any)
	if len(jd["jobs"].([]any)) != 0 || len(jd["missing_job_ids"].([]any)) != 1 {
		t.Fatalf("job ownership filter failed: %v", jd)
	}
	// Outbox prompt insert & permission checks.
	ctx := context.Background()
	_, err := svc.cfg.DB.NewRaw(`INSERT INTO outbox_prompts
		(prompt_id, upstream_prompt_id, session_id, agent_id, user_id, delivery_seq, delivery_state, attachments_ready, body_json, body_rev, attempt_count, intent_ttl_ms, created_at_ms, updated_at_ms)
		VALUES (?, ?, ?, 'main', ?, 1, 'pending', 1, '{}', 1, 0, 60000, 1000, 1000)`,
		"p-out-1", "up-1", "sess-1", "u1").Exec(ctx)
	if err != nil {
		t.Fatalf("insert outbox row: %v", err)
	}
	st, m, _ = req(t, h, "GET", "/api/v1/outbox/p-out-1", "", false)
	if st != 200 || m["data"].(map[string]any)["prompt_id"] != "p-out-1" || m["data"].(map[string]any)["origin_user_id"] != "u1" {
		t.Fatalf("outbox get failed: %d %v", st, m)
	}
	// Overview admin vs non-admin fields.
	_, mAdm, _ := req(t, h, "GET", "/api/v1/admin/overview", "", false)
	_, mMem, _ := req(t, h, "GET", "/api/v1/admin/overview", "", true)
	if mAdm["data"].(map[string]any)["process"] == nil {
		t.Fatalf("admin overview missing process")
	}
	if mMem["data"].(map[string]any)["process"] != nil {
		t.Fatalf("member overview should be trimmed of process internals")
	}
}

func TestRealRiverClientQueries(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := store.Open(ctx, store.Config{Driver: "sqlite", DataDir: dir, DSN: "file:" + dir + "/r.sqlite"})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer db.Close()
	if err := store.RunMigrations(ctx, db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	rc, err := jobs.NewRiverClient("sqlite", db.SQLDB(), jobs.DefaultRiverConfig(river.NewWorkers()))
	if err != nil {
		t.Fatalf("new river client: %v", err)
	}
	svc := NewService(Config{DB: db.Bun(), River: rc})
	q, err := svc.ListQueuesRaw(ctx)
	if err != nil {
		t.Fatalf("ListQueuesRaw on real river: %v", err)
	}
	if _, ok := q["queues"]; !ok {
		t.Fatalf("missing queues key: %v", q)
	}
}
