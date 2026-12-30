package projects

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/internal/upstream"
)

type staticToken string

func (s staticToken) Token() (string, error) { return string(s), nil }

type fakeWorkspace struct {
	ID             string   `json:"id"`
	Root           string   `json:"root"`
	Name           string   `json:"name"`
	Kind           string   `json:"kind"`
	AdditionalDirs []string `json:"additional_dirs"`
	CreatedAt      string   `json:"created_at"`
	LastOpenedAt   string   `json:"last_opened_at"`
	SessionCount   int      `json:"session_count"`
}

type recordedCall struct {
	Method  string
	Path    string
	Query   string
	RawBody []byte
	Body    map[string]any
}

type fakeKapServer struct {
	mu sync.Mutex

	server *httptest.Server

	workspaces map[string]*fakeWorkspace
	order      []string
	nextID     int

	calls               []recordedCall
	createRequests      int
	createCalls         int
	patchCalls          int
	primaryCalls        int
	patchEvents         []string
	idempotency         map[string]string
	trust               map[string]bool
	failWorkspaceList   bool
	failTrust           bool
	browseByPath        map[string]BrowseResult
	browseCalls         []string
	home                HomeResult
	mkdirCalls          int
	suggestCalls        int
	suggestBodies       []map[string]any
	fsLegacyDoubleColon bool
	prefsRevision       int
	prefsValues         map[string]any
	prefsPatchBodies    []map[string]any
	prefsPatchCallCount int
}

func newFakeKapServer(t *testing.T) *fakeKapServer {
	t.Helper()
	f := &fakeKapServer{
		workspaces:   make(map[string]*fakeWorkspace),
		idempotency:  make(map[string]string),
		trust:        make(map[string]bool),
		browseByPath: make(map[string]BrowseResult),
		prefsValues:  make(map[string]any),
	}
	f.server = httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.server.Close)
	return f
}

func (f *fakeKapServer) URL() string { return f.server.URL }

func (f *fakeKapServer) addWorkspace(ws fakeWorkspace) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if ws.Kind == "" {
		ws.Kind = "managed"
	}
	if ws.Name == "" {
		ws.Name = filepath.Base(ws.Root)
	}
	if ws.CreatedAt == "" {
		ws.CreatedAt = "2026-01-01T00:00:00Z"
	}
	if ws.LastOpenedAt == "" {
		ws.LastOpenedAt = "2026-01-01T00:00:00Z"
	}
	if ws.AdditionalDirs == nil {
		ws.AdditionalDirs = []string{}
	}
	cp := ws
	f.workspaces[ws.ID] = &cp
	f.order = append(f.order, ws.ID)
}

func (f *fakeKapServer) workspace(id string) *fakeWorkspace {
	f.mu.Lock()
	defer f.mu.Unlock()
	ws := f.workspaces[id]
	if ws == nil {
		return nil
	}
	cp := *ws
	cp.AdditionalDirs = append([]string{}, ws.AdditionalDirs...)
	return &cp
}

func (f *fakeKapServer) callsFor(method, path string) []recordedCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []recordedCall
	for _, c := range f.calls {
		if c.Method == method && c.Path == path {
			out = append(out, c)
		}
	}
	return out
}

func (f *fakeKapServer) allCalls() []recordedCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]recordedCall{}, f.calls...)
}

func (f *fakeKapServer) countCalls(method, pathPrefix string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.calls {
		if c.Method == method && strings.HasPrefix(c.Path, pathPrefix) {
			n++
		}
	}
	return n
}

func writeFakeOK(w http.ResponseWriter, data any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"code":       0,
		"msg":        "ok",
		"data":       data,
		"request_id": "fake-req",
	})
}

func writeFakeErr(w http.ResponseWriter, status, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"code":       code,
		"msg":        msg,
		"data":       nil,
		"request_id": "fake-req",
	})
}

func decodeMap(raw []byte) map[string]any {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil
	}
	return m
}

func floatToInt(v any) int {
	if f, ok := v.(float64); ok {
		return int(f)
	}
	return 0
}

func (f *fakeKapServer) handle(w http.ResponseWriter, r *http.Request) {
	raw, _ := io.ReadAll(r.Body)
	bodyMap := decodeMap(raw)
	f.mu.Lock()
	f.calls = append(f.calls, recordedCall{Method: r.Method, Path: r.URL.Path, Query: r.URL.RawQuery, RawBody: raw, Body: bodyMap})
	f.mu.Unlock()

	if r.Header.Get("Authorization") == "" {
		writeFakeErr(w, http.StatusUnauthorized, 40111, "missing token")
		return
	}

	path := r.URL.Path
	switch {
	case r.Method == http.MethodGet && path == "/api/v1/workspaces":
		f.mu.Lock()
		fail := f.failWorkspaceList
		items := make([]fakeWorkspace, 0, len(f.workspaces))
		for _, id := range f.order {
			if ws := f.workspaces[id]; ws != nil {
				cp := *ws
				cp.AdditionalDirs = append([]string{}, ws.AdditionalDirs...)
				items = append(items, cp)
			}
		}
		f.mu.Unlock()
		if fail {
			writeFakeErr(w, http.StatusInternalServerError, 50001, "list failed")
			return
		}
		writeFakeOK(w, map[string]any{"items": items})
		return

	case r.Method == http.MethodPost && path == "/api/v1/workspaces":
		f.handleCreate(w, bodyMap)
		return

	case strings.HasPrefix(path, "/api/v1/workspaces/"):
		rest := strings.TrimPrefix(path, "/api/v1/workspaces/")
		parts := strings.Split(rest, "/")
		id := parts[0]
		switch {
		case r.Method == http.MethodPatch && len(parts) == 1:
			f.handlePatch(w, id, bodyMap)
			return
		case r.Method == http.MethodPost && len(parts) == 2 && parts[1] == "primary":
			f.handlePrimary(w, id, bodyMap)
			return
		case r.Method == http.MethodGet && len(parts) == 2 && parts[1] == "trust":
			f.mu.Lock()
			fail := f.failTrust
			ws := f.workspaces[id]
			trusted := f.trust[id]
			f.mu.Unlock()
			if ws == nil {
				writeFakeErr(w, http.StatusNotFound, 40410, "workspace not found")
				return
			}
			if fail {
				writeFakeErr(w, http.StatusInternalServerError, 50001, "trust failed")
				return
			}
			writeFakeOK(w, map[string]any{"trusted": trusted})
			return
		case r.Method == http.MethodGet && len(parts) == 1:
			ws := f.workspace(id)
			if ws == nil {
				writeFakeErr(w, http.StatusNotFound, 40410, "workspace not found")
				return
			}
			writeFakeOK(w, ws)
			return
		}

	case (r.Method == http.MethodGet && path == "/api/v1/fs:browse") ||
		(f.fsLegacyDoubleColon && r.Method == http.MethodGet && path == "/api/v1/fs::browse"):
		if f.fsLegacyDoubleColon && strings.Contains(path, "fs:browse") {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"message":"Route not found","error":"Not Found","statusCode":404}`))
			return
		}
		p := r.URL.Query().Get("path")
		f.mu.Lock()
		f.browseCalls = append(f.browseCalls, p)
		res, ok := f.browseByPath[p]
		f.mu.Unlock()
		if !ok {
			res = BrowseResult{Path: p, Parent: nil, Entries: []BrowseEntry{}}
		}
		writeFakeOK(w, res)
		return

	case (r.Method == http.MethodGet && path == "/api/v1/fs:home") ||
		(f.fsLegacyDoubleColon && r.Method == http.MethodGet && path == "/api/v1/fs::home"):
		f.mu.Lock()
		home := f.home
		f.mu.Unlock()
		writeFakeOK(w, home)
		return

	case (r.Method == http.MethodPost && path == "/api/v1/fs:mkdir") ||
		(f.fsLegacyDoubleColon && r.Method == http.MethodPost && path == "/api/v1/fs::mkdir"):
		if f.fsLegacyDoubleColon && strings.Contains(path, "fs:mkdir") {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"message":"Route not found","error":"Not Found","statusCode":404}`))
			return
		}
		f.mu.Lock()
		f.mkdirCalls++
		f.mu.Unlock()
		p, _ := bodyMap["path"].(string)
		if p == "" || !filepath.IsAbs(p) {
			writeFakeErr(w, http.StatusBadRequest, 40001, "path must be absolute")
			return
		}
		writeFakeOK(w, map[string]any{"path": p})
		return

	case (r.Method == http.MethodPost && path == "/api/v1/fs:suggest") ||
		(f.fsLegacyDoubleColon && r.Method == http.MethodPost && path == "/api/v1/fs::suggest"):
		if f.fsLegacyDoubleColon && strings.Contains(path, "fs:suggest") {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"message":"Route not found","error":"Not Found","statusCode":404}`))
			return
		}
		f.mu.Lock()
		f.suggestCalls++
		f.suggestBodies = append(f.suggestBodies, bodyMap)
		f.mu.Unlock()
		writeFakeOK(w, map[string]any{"items": []SuggestItem{}, "truncated": false})
		return

	case r.Method == http.MethodGet && path == "/api/v1/ui-preferences":
		f.mu.Lock()
		rev := f.prefsRevision
		values := make(map[string]any, len(f.prefsValues))
		for k, v := range f.prefsValues {
			values[k] = v
		}
		f.mu.Unlock()
		writeFakeOK(w, map[string]any{"revision": rev, "values": values})
		return

	case r.Method == http.MethodPatch && path == "/api/v1/ui-preferences":
		f.handlePrefsPatch(w, bodyMap)
		return
	}
	writeFakeErr(w, http.StatusNotFound, 40400, "not found: "+r.Method+" "+path)
}

func (f *fakeKapServer) handleCreate(w http.ResponseWriter, body map[string]any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.createRequests++
	root, _ := body["root"].(string)
	if root == "" || !filepath.IsAbs(root) {
		writeFakeErr(w, http.StatusBadRequest, 40001, "root must be an absolute path")
		return
	}
	info, err := os.Stat(root)
	if err != nil {
		writeFakeErr(w, http.StatusNotFound, 40409, "root does not exist")
		return
	}
	if !info.IsDir() {
		writeFakeErr(w, http.StatusNotFound, 40409, "root is not a directory")
		return
	}
	if key, _ := body["idempotency_key"].(string); key != "" {
		if existingID, ok := f.idempotency[key]; ok {
			if ws := f.workspaces[existingID]; ws != nil {
				cp := *ws
				writeFakeOK(w, cp)
				return
			}
		}
	}
	var dirs []string
	if rawDirs, ok := body["additional_dirs"].([]any); ok {
		seen := map[string]bool{filepath.Clean(root): true}
		for i, item := range rawDirs {
			dir, _ := item.(string)
			st, serr := os.Stat(dir)
			if serr != nil || !st.IsDir() {
				writeFakeErr(w, http.StatusNotFound, 40409, "additional dir does not exist")
				return
			}
			key := filepath.Clean(dir)
			if seen[key] {
				writeFakeErr(w, http.StatusBadRequest, 40006, "Duplicate source folder: "+dir)
				_ = i
				return
			}
			seen[key] = true
			dirs = append(dirs, dir)
		}
	}
	f.nextID++
	id := "wd_test_" + pad4(f.nextID)
	name, _ := body["name"].(string)
	if name == "" {
		name = filepath.Base(root)
	}
	ws := &fakeWorkspace{
		ID:             id,
		Root:           root,
		Name:           name,
		Kind:           "managed",
		AdditionalDirs: dirs,
		CreatedAt:      "2026-01-01T00:00:00Z",
		LastOpenedAt:   "2026-01-01T00:00:00Z",
	}
	f.workspaces[id] = ws
	f.order = append(f.order, id)
	if key, _ := body["idempotency_key"].(string); key != "" {
		f.idempotency[key] = id
	}
	f.createCalls++
	cp := *ws
	writeFakeOK(w, cp)
}

func pad4(n int) string {
	s := "0000"
	digits := []byte(s)
	for i := len(digits) - 1; i >= 0 && n > 0; i-- {
		digits[i] = byte('0' + n%10)
		n /= 10
	}
	return string(digits)
}

func (f *fakeKapServer) handlePatch(w http.ResponseWriter, id string, body map[string]any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.patchCalls++
	f.patchEvents = append(f.patchEvents, "patch")
	ws := f.workspaces[id]
	if ws == nil {
		writeFakeErr(w, http.StatusNotFound, 40410, "workspace not found")
		return
	}
	_, hasName := body["name"]
	rawDirs, hasDirs := body["additional_dirs"]
	if !hasName && !hasDirs {
		writeFakeErr(w, http.StatusBadRequest, 40001, "at least one of name or additional_dirs is required")
		return
	}
	var newDirs []string
	if hasDirs {
		arr, ok := rawDirs.([]any)
		if !ok {
			writeFakeErr(w, http.StatusBadRequest, 40001, "additional_dirs must be an array")
			return
		}
		seen := map[string]bool{filepath.Clean(ws.Root): true}
		newDirs = make([]string, 0, len(arr))
		for _, item := range arr {
			dir, _ := item.(string)
			st, serr := os.Stat(dir)
			if serr != nil || !st.IsDir() {
				writeFakeErr(w, http.StatusNotFound, 40409, "additional dir does not exist")
				return
			}
			key := filepath.Clean(dir)
			if seen[key] {
				writeFakeErr(w, http.StatusBadRequest, 40006, "Duplicate source folder: "+dir)
				return
			}
			seen[key] = true
			newDirs = append(newDirs, dir)
		}
	}
	if hasName {
		name, _ := body["name"].(string)
		if name == "" {
			writeFakeErr(w, http.StatusBadRequest, 40001, "name must not be empty")
			return
		}
		ws.Name = name
	}
	if hasDirs {
		ws.AdditionalDirs = newDirs
	}
	cp := *ws
	cp.AdditionalDirs = append([]string{}, ws.AdditionalDirs...)
	writeFakeOK(w, cp)
}

func (f *fakeKapServer) handlePrimary(w http.ResponseWriter, id string, body map[string]any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.primaryCalls++
	f.patchEvents = append(f.patchEvents, "primary")
	ws := f.workspaces[id]
	if ws == nil {
		writeFakeErr(w, http.StatusNotFound, 40410, "workspace not found")
		return
	}
	if ws.Kind == "implicit" {
		writeFakeErr(w, http.StatusConflict, 40941, "workspace primary is immutable")
		return
	}
	p, _ := body["path"].(string)
	if p == "" {
		writeFakeErr(w, http.StatusBadRequest, 40001, "path is required")
		return
	}
	inSet := filepath.Clean(p) == filepath.Clean(ws.Root)
	if !inSet {
		for _, d := range ws.AdditionalDirs {
			if filepath.Clean(d) == filepath.Clean(p) {
				inSet = true
				break
			}
		}
	}
	if !inSet {
		writeFakeErr(w, http.StatusBadRequest, 40001, "path: path is not in the workspace dir set")
		return
	}
	info, err := os.Stat(p)
	if err != nil || !info.IsDir() {
		writeFakeErr(w, http.StatusNotFound, 40409, "path is not a directory")
		return
	}
	oldRoot := ws.Root
	if filepath.Clean(p) != filepath.Clean(oldRoot) {
		newAdd := []string{oldRoot}
		for _, d := range ws.AdditionalDirs {
			if filepath.Clean(d) != filepath.Clean(p) {
				newAdd = append(newAdd, d)
			}
		}
		ws.Root = p
		ws.AdditionalDirs = newAdd
	}
	cp := *ws
	cp.AdditionalDirs = append([]string{}, ws.AdditionalDirs...)
	writeFakeOK(w, cp)
}

func (f *fakeKapServer) handlePrefsPatch(w http.ResponseWriter, body map[string]any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.prefsPatchCallCount++
	f.prefsPatchBodies = append(f.prefsPatchBodies, body)
	opsRaw, _ := body["ops"].([]any)
	values := make(map[string]any, len(f.prefsValues))
	for k, v := range f.prefsValues {
		values[k] = v
	}
	before := make(map[string]any, len(values))
	for k, v := range values {
		before[k] = v
	}
	for _, opAny := range opsRaw {
		op, _ := opAny.(map[string]any)
		name, _ := op["op"].(string)
		key, _ := op["key"].(string)
		val := op["value"]
		switch name {
		case "set":
			values[key] = val
		case "unset":
			delete(values, key)
		case "add":
			cur, _ := values[key].([]any)
			found := false
			for _, it := range cur {
				if jsonEqual(it, val) {
					found = true
				}
			}
			if !found {
				values[key] = append(append([]any{}, cur...), val)
			}
		case "remove":
			cur, _ := values[key].([]any)
			out := make([]any, 0, len(cur))
			for _, it := range cur {
				if !jsonEqual(it, val) {
					out = append(out, it)
				}
			}
			values[key] = out
		case "set_field":
			field, _ := op["field"].(string)
			m, _ := values[key].(map[string]any)
			cp := map[string]any{}
			for k, v := range m {
				cp[k] = v
			}
			cp[field] = val
			values[key] = cp
		case "unset_field":
			field, _ := op["field"].(string)
			if m, ok := values[key].(map[string]any); ok {
				cp := map[string]any{}
				for k, v := range m {
					cp[k] = v
				}
				delete(cp, field)
				values[key] = cp
			}
		}
	}
	f.prefsValues = values
	f.prefsRevision++
	changed := map[string]any{}
	for k, v := range values {
		if !jsonEqual(before[k], v) {
			changed[k] = v
		}
	}
	writeFakeOK(w, map[string]any{"revision": f.prefsRevision, "changed": changed})
}

func jsonEqual(a, b any) bool {
	ab, _ := json.Marshal(a)
	bb, _ := json.Marshal(b)
	return bytes.Equal(ab, bb)
}

type testEnv struct {
	t      *testing.T
	svc    *Service
	st     *store.Store
	acl    *store.SQLACLStore
	fake   *fakeKapServer
	policy *tenancy.PathPolicy

	base       string
	allowedDir string
	outsideDir string

	now atomic.Int64

	mu           sync.Mutex
	revokedCalls []string
	addedCalls   []string
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{Driver: "sqlite", DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	require.NoError(t, store.RunMigrations(ctx, st))

	base := t.TempDir()
	allowed := filepath.Join(base, "allowed")
	outside := filepath.Join(base, "outside")
	for _, dir := range []string{
		allowed,
		filepath.Join(allowed, "proj1"),
		filepath.Join(allowed, "proj2"),
		filepath.Join(allowed, "proj3"),
		filepath.Join(allowed, "extra1"),
		filepath.Join(allowed, "extra2"),
		filepath.Join(allowed, "sub"),
		outside,
		filepath.Join(outside, "secret"),
	} {
		require.NoError(t, os.MkdirAll(dir, 0o755))
	}
	realBase, err := filepath.EvalSymlinks(base)
	require.NoError(t, err)
	realAllowed, err := filepath.EvalSymlinks(allowed)
	require.NoError(t, err)
	realOutside, err := filepath.EvalSymlinks(outside)
	require.NoError(t, err)

	policy, err := tenancy.NewPathPolicy([]string{realAllowed})
	require.NoError(t, err)
	acl := store.NewSQLACLStore(st.Bun())
	resolver, err := tenancy.NewResolver(acl, tenancy.PolicyConfig{UnclaimedPolicy: "admin_only"})
	require.NoError(t, err)
	fake := newFakeKapServer(t)
	client, err := upstream.NewClient(fake.URL(), staticToken("test-token"))
	require.NoError(t, err)
	t.Cleanup(client.Close)

	env := &testEnv{
		t:          t,
		st:         st,
		acl:        acl,
		fake:       fake,
		policy:     policy,
		base:       realBase,
		allowedDir: realAllowed,
		outsideDir: realOutside,
	}
	env.now.Store(1_700_000_000_000)

	svc, err := NewService(Config{
		DB:          st.Bun(),
		ACL:         acl,
		ACLResolver: resolver,
		PathPolicy:  policy,
		Upstream:    client,
		Clock:       env.clockNow,
		OnAccessRevoked: func(userID, workspaceID string) {
			env.mu.Lock()
			env.revokedCalls = append(env.revokedCalls, userID+"@"+workspaceID)
			env.mu.Unlock()
		},
		OnMemberAdded: func(userID, workspaceID string, role tenancy.Role) {
			env.mu.Lock()
			env.addedCalls = append(env.addedCalls, userID+"@"+workspaceID+"="+string(role))
			env.mu.Unlock()
		},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	env.svc = svc
	return env
}

func (e *testEnv) clockNow() time.Time {
	return time.UnixMilli(e.now.Load())
}

func (e *testEnv) advance(ms int64) {
	e.now.Add(ms)
}

func (e *testEnv) grant(workspaceID, userID string, role tenancy.Role) {
	e.t.Helper()
	require.NoError(e.t, e.acl.SetProjectMember(context.Background(), workspaceID, userID, role, e.now.Load()))
}

func (e *testEnv) usedRevoked() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string{}, e.revokedCalls...)
}

func (e *testEnv) usedAdded() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string{}, e.addedCalls...)
}

func (e *testEnv) addUser(userID, username string) {
	e.t.Helper()
	_, err := e.st.SQLDB().Exec(
		`INSERT INTO users (user_id, username, password_hash, system_role, disabled, created_at_ms, updated_at_ms)
		 VALUES (?, ?, 'x', 'member', 0, ?, ?)`,
		userID, username, e.now.Load(), e.now.Load())
	require.NoError(e.t, err)
}

func adminPrincipal(userID string) tenancy.Principal {
	return tenancy.Principal{UserID: userID, SystemRole: tenancy.SystemRoleAdmin}
}

func memberPrincipal(userID string) tenancy.Principal {
	return tenancy.Principal{UserID: userID, SystemRole: tenancy.SystemRoleMember}
}

func (e *testEnv) handler() http.Handler {
	return NewHandler(e.svc, func(r *http.Request) (tenancy.Principal, bool) {
		user := strings.TrimSpace(r.Header.Get("X-Test-User"))
		if user == "" {
			return tenancy.Principal{}, false
		}
		role := tenancy.SystemRole(r.Header.Get("X-Test-System-Role"))
		if role == "" {
			role = tenancy.SystemRoleMember
		}
		return tenancy.Principal{UserID: user, SystemRole: role}, true
	})
}

type testEnvelope struct {
	Code      int             `json:"code"`
	Msg       string          `json:"msg"`
	Data      json.RawMessage `json:"data"`
	RequestID string          `json:"request_id"`
	Details   map[string]any  `json:"details"`
}

type testRequest struct {
	method     string
	path       string
	body       any
	user       string
	systemRole string
	headers    map[string]string
}

func doRequest(t *testing.T, h http.Handler, tr testRequest) (*httptest.ResponseRecorder, testEnvelope) {
	t.Helper()
	var body io.Reader
	if tr.body != nil {
		switch v := tr.body.(type) {
		case string:
			body = strings.NewReader(v)
		case []byte:
			body = bytes.NewReader(v)
		default:
			b, err := json.Marshal(v)
			require.NoError(t, err)
			body = bytes.NewReader(b)
		}
	}
	req := httptest.NewRequest(tr.method, tr.path, body)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if tr.user != "" {
		req.Header.Set("X-Test-User", tr.user)
	}
	if tr.systemRole != "" {
		req.Header.Set("X-Test-System-Role", tr.systemRole)
	}
	for k, v := range tr.headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var env testEnvelope
	_ = json.Unmarshal(rec.Body.Bytes(), &env)
	return rec, env
}

func mustJoin(t *testing.T, parts ...string) string {
	t.Helper()
	return filepath.Join(parts...)
}
