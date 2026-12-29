package sessions

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/simiooo/kimimi-gateway/internal/locks"
	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/internal/upstream"
)

type recordedCall struct {
	Method string
	Path   string
	Body   []byte
	RawMap map[string]any
}

type fakeDoer struct {
	mu      sync.Mutex
	calls   []recordedCall
	handler func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error)
}

func (f *fakeDoer) Do(ctx context.Context, method, path string, body []byte, extraHeaders map[string]string) (*upstream.UpstreamResponse, error) {
	cp := append([]byte(nil), body...)
	var m map[string]any
	if len(cp) > 0 {
		_ = json.Unmarshal(cp, &m)
	}
	f.mu.Lock()
	f.calls = append(f.calls, recordedCall{Method: method, Path: path, Body: cp, RawMap: m})
	h := f.handler
	f.mu.Unlock()
	if h == nil {
		return okResp(map[string]any{}), nil
	}
	return h(ctx, method, path, body)
}

func (f *fakeDoer) setHandler(h func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error)) {
	f.mu.Lock()
	f.handler = h
	f.mu.Unlock()
}

func (f *fakeDoer) snapshot() []recordedCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]recordedCall, len(f.calls))
	copy(out, f.calls)
	return out
}

func (f *fakeDoer) count(method, path string) int {
	n := 0
	for _, c := range f.snapshot() {
		if c.Method == method && c.Path == path {
			n++
		}
	}
	return n
}

func (f *fakeDoer) find(method, path string) *recordedCall {
	for _, c := range f.snapshot() {
		if c.Method == method && c.Path == path {
			cc := c
			return &cc
		}
	}
	return nil
}

func okResp(data any) *upstream.UpstreamResponse {
	raw, _ := json.Marshal(data)
	return &upstream.UpstreamResponse{HTTPStatus: 200, Code: 0, Data: raw}
}

func okRawResp(raw []byte, header http.Header) *upstream.UpstreamResponse {
	return &upstream.UpstreamResponse{HTTPStatus: 200, Code: 0, Data: raw, RawBody: raw, Header: header}
}

func errResp(code int, msg string) *upstream.UpstreamResponse {
	return &upstream.UpstreamResponse{HTTPStatus: 200, Code: code, Msg: msg}
}

func errRespData(code int, msg string, data any) *upstream.UpstreamResponse {
	raw, _ := json.Marshal(data)
	return &upstream.UpstreamResponse{HTTPStatus: 200, Code: code, Msg: msg, Data: raw}
}

type testEnv struct {
	t        *testing.T
	st       *store.Store
	acl      *store.SQLACLStore
	resolver *tenancy.Resolver
	locks    *locks.Manager
	fake     *fakeDoer
	svc      *Service
	handler  http.Handler
	hooks    Hooks
	seedFn   SeedDraftFunc
	cfg      Config
	users    map[string]tenancy.Principal
}

func newTestEnv(t *testing.T, override func(cfg *Config)) *testEnv {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{Driver: "sqlite", DataDir: t.TempDir()})
	require.NoError(t, err)
	require.NoError(t, store.RunMigrations(ctx, st))
	acl := store.NewSQLACLStore(st.Bun())
	resolver, err := tenancy.NewResolver(acl, tenancy.PolicyConfig{UnclaimedPolicy: "admin_only"})
	require.NoError(t, err)
	lm := locks.NewManager()
	fake := &fakeDoer{}
	env := &testEnv{
		t: t, st: st, acl: acl, resolver: resolver, locks: lm, fake: fake,
		users: map[string]tenancy.Principal{
			"admin": {UserID: "admin", SystemRole: tenancy.SystemRoleAdmin},
		},
	}
	cfg := Config{
		Upstream:        fake,
		Resolver:        resolver,
		DB:              st.Bun(),
		ACLStore:        acl,
		Locks:           lm,
		PollInterval:    10 * time.Millisecond,
		CreateSyncWait:  2 * time.Second,
		ForkSyncWait:    2 * time.Second,
		IdempotencyWait: 2 * time.Second,
		DriverLease:     5 * time.Second,
		Hooks:           env.hooks,
		SeedDraft:       env.seedFn,
	}
	if override != nil {
		override(&cfg)
	}
	svc, err := NewService(cfg)
	require.NoError(t, err)
	env.svc = svc
	env.cfg = cfg
	env.hooks = cfg.Hooks
	env.seedFn = cfg.SeedDraft
	env.handler = NewHandler(svc, WithUserFromRequest(func(r *http.Request) (tenancy.Principal, bool) {
		u := r.Header.Get("X-Test-User")
		if u == "" {
			return tenancy.Principal{}, false
		}
		if p, ok := env.users[u]; ok {
			return p, true
		}
		return tenancy.Principal{UserID: u, SystemRole: tenancy.SystemRoleMember}, true
	}))
	t.Cleanup(func() {
		svc.Close()
		lm.Close()
		_ = st.Close()
	})
	return env
}

func (e *testEnv) principal(name string) tenancy.Principal {
	if p, ok := e.users[name]; ok {
		return p
	}
	return tenancy.Principal{UserID: name, SystemRole: tenancy.SystemRoleMember}
}

func (e *testEnv) grant(ws, user string, role tenancy.Role) {
	e.t.Helper()
	require.NoError(e.t, e.acl.SetProjectMember(context.Background(), ws, user, role, e.svc.nowMs()))
}

func (e *testEnv) sessionACL(sid, ws, mode string, members map[string]tenancy.Role) {
	e.t.Helper()
	ctx := context.Background()
	require.NoError(e.t, e.acl.UpsertSessionACL(ctx, sid, ws, mode, e.svc.nowMs()))
	for uid, role := range members {
		require.NoError(e.t, e.acl.SetSessionMember(ctx, sid, uid, role))
	}
}

type envelopeBody struct {
	Code      int             `json:"code"`
	Msg       string          `json:"msg"`
	Data      json.RawMessage `json:"data"`
	RequestID string          `json:"request_id"`
	Details   map[string]any  `json:"details"`
}

func (e *testEnv) request(method, path, user string, body any, headerSets ...map[string]string) (*httptest.ResponseRecorder, envelopeBody) {
	e.t.Helper()
	var reader io.Reader
	if body != nil {
		switch v := body.(type) {
		case []byte:
			reader = bytes.NewReader(v)
		case string:
			reader = bytes.NewReader([]byte(v))
		default:
			raw, err := json.Marshal(body)
			require.NoError(e.t, err)
			reader = bytes.NewReader(raw)
		}
	}
	req := httptest.NewRequest(method, path, reader)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if user != "" {
		req.Header.Set("X-Test-User", user)
	}
	for _, headers := range headerSets {
		for k, v := range headers {
			req.Header.Set(k, v)
		}
	}
	rec := httptest.NewRecorder()
	e.handler.ServeHTTP(rec, req)
	var env envelopeBody
	if rec.Body.Len() > 0 && bytes.HasPrefix(bytes.TrimSpace(rec.Body.Bytes()), []byte("{")) {
		_ = json.Unmarshal(rec.Body.Bytes(), &env)
	}
	return rec, env
}

func mustDecode[T any](t *testing.T, raw json.RawMessage) T {
	t.Helper()
	var out T
	require.NoError(t, json.Unmarshal(raw, &out), "decode %s", string(raw))
	return out
}

func waitFor(t *testing.T, timeout time.Duration, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	require.True(t, fn(), "condition not met within %s", timeout)
}
