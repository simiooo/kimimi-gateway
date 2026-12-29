package autorecover

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func newRealHookServer(t *testing.T, notes *NoteService, dataDir string) *httptest.Server {
	t.Helper()
	secret, err := LoadOrCreateHookSecret(dataDir)
	require.NoError(t, err)
	handler := NewInternalHookHandler(InternalHookConfig{DataDir: dataDir, Notes: notes, Secret: secret})
	mux := http.NewServeMux()
	mux.Handle(InternalHookPath, handler)
	srv := httptest.NewServer(mux)
	t.Cleanup(func() {
		handler.Close()
		srv.Close()
	})
	require.NoError(t, WriteInternalEndpointFile(dataDir, srv.URL))
	return srv
}

func TestRelayCLIEndToEnd(t *testing.T) {
	st := openTestStore(t)
	clock := newFakeClock()
	notes := &NoteService{DB: st.Bun(), Clock: clock.Now}
	dataDir := t.TempDir()
	_, err := notes.EnqueueNote(context.Background(), InputNote{
		NoteID:    "01RELAYNOTE0000000000000000",
		SessionID: "s1",
		AgentID:   "main",
		Body:      "bridge attachment expired, please re-ask user",
	})
	require.NoError(t, err)
	_ = newRealHookServer(t, notes, dataDir)

	stdin := strings.NewReader(`{"hook_event_name":"PostToolBatch","session_id":"s1","agent_id":"main"}`)
	var out, errOut bytes.Buffer
	code := RunHookRelayCLI([]string{"--data-dir", dataDir}, stdin, &out, &errOut)
	require.Equal(t, 0, code)
	require.Equal(t, "", errOut.String())
	require.True(t, json.Valid(out.Bytes()), "stdout must be valid JSON: %q", out.String())

	var parsed struct {
		HookSpecificOutput struct {
			AdditionalContext string `json:"additionalContext"`
		} `json:"hookSpecificOutput"`
	}
	require.NoError(t, json.Unmarshal(out.Bytes(), &parsed))
	require.Contains(t, parsed.HookSpecificOutput.AdditionalContext, "bridge attachment expired")
	require.Contains(t, parsed.HookSpecificOutput.AdditionalContext, "[relay_note_id:01RELAYNOT]")

	// The handler claimed the note.
	note, err := notes.GetNote(context.Background(), "01RELAYNOTE0000000000000000")
	require.NoError(t, err)
	require.Equal(t, NoteStatusDelivered, note.Status)
	require.Equal(t, 1, note.DeliveryCount)

	// Second invocation with no pending notes returns valid JSON {} with exit 0.
	var out2, errOut2 bytes.Buffer
	code = RunHookRelayCLI([]string{"--data-dir", dataDir}, strings.NewReader(`{"hook_event_name":"PostToolBatch","session_id":"s1","agent_id":"main"}`), &out2, &errOut2)
	require.Equal(t, 0, code)
	require.Equal(t, "", errOut2.String())
	require.True(t, json.Valid(out2.Bytes()))
	var empty map[string]any
	require.NoError(t, json.Unmarshal(out2.Bytes(), &empty))
	require.Empty(t, empty)
}

func TestRelayCLIURLFlagAndAddrFlagOverrides(t *testing.T) {
	st := openTestStore(t)
	clock := newFakeClock()
	notes := &NoteService{DB: st.Bun(), Clock: clock.Now}
	dataDir := t.TempDir()
	_, err := notes.EnqueueNote(context.Background(), InputNote{SessionID: "s1", AgentID: "main", Body: "url override note"})
	require.NoError(t, err)
	srv := newRealHookServer(t, notes, dataDir)

	// Corrupt the endpoint file so only --url can succeed.
	_, err = os.Create(filepath.Join(dataDir, InternalEndpointFileName))
	require.NoError(t, err)
	require.NoError(t, WriteInternalEndpointFile(dataDir, "http://127.0.0.1:1"))

	var out, errOut bytes.Buffer
	code := RunHookRelayCLI([]string{"--data-dir", dataDir, "--url", srv.URL},
		strings.NewReader(`{"hook_event_name":"PostToolBatch","session_id":"s1","agent_id":"main"}`), &out, &errOut)
	require.Equal(t, 0, code)
	require.Equal(t, "", errOut.String())
	require.Contains(t, out.String(), "url override note")

	// --addr host:port works too.
	_, err = notes.EnqueueNote(context.Background(), InputNote{SessionID: "s1", AgentID: "main", Body: "addr override note"})
	require.NoError(t, err)
	addr := strings.TrimPrefix(srv.URL, "http://")
	var out2, errOut2 bytes.Buffer
	code = RunHookRelayCLI([]string{"--data-dir", dataDir, "--addr", addr},
		strings.NewReader(`{"hook_event_name":"PostToolBatch","session_id":"s1","agent_id":"main"}`), &out2, &errOut2)
	require.Equal(t, 0, code)
	require.Equal(t, "", errOut2.String())
	require.Contains(t, out2.String(), "addr override note")
}

func TestRelayCLIFailOpenGatewayDown(t *testing.T) {
	dataDir := t.TempDir()
	_, err := LoadOrCreateHookSecret(dataDir)
	require.NoError(t, err)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())

	var out, errOut bytes.Buffer
	start := time.Now()
	code := RunHookRelayCLI([]string{"--data-dir", dataDir, "--url", "http://" + addr},
		strings.NewReader(`{"hook_event_name":"PostToolBatch","session_id":"s1"}`), &out, &errOut)
	require.Equal(t, 0, code)
	require.Less(t, time.Since(start), 2*time.Second)
	require.Equal(t, "", out.String())
	require.Equal(t, "", errOut.String())
}

func TestRelayCLIFailOpenSlowServerTimeout(t *testing.T) {
	dataDir := t.TempDir()
	_, err := LoadOrCreateHookSecret(dataDir)
	require.NoError(t, err)
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(2 * time.Second):
		case <-release:
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"hookSpecificOutput":{"additionalContext":"too late"}}`))
	}))
	t.Cleanup(func() {
		close(release)
		srv.Close()
	})

	var out, errOut bytes.Buffer
	start := time.Now()
	code := RunHookRelayCLI([]string{"--data-dir", dataDir, "--url", srv.URL},
		strings.NewReader(`{"hook_event_name":"PostToolBatch","session_id":"s1"}`), &out, &errOut)
	elapsed := time.Since(start)
	require.Equal(t, 0, code)
	require.Less(t, elapsed, 1200*time.Millisecond, "800ms timeout must bound hook-relay even if server sleeps 2s")
	require.Equal(t, "", out.String())
	require.Equal(t, "", errOut.String())
}

func TestRelayCLIFailOpenWrongSecret(t *testing.T) {
	st := openTestStore(t)
	clock := newFakeClock()
	notes := &NoteService{DB: st.Bun(), Clock: clock.Now}
	dataDir := t.TempDir()
	srvDir := t.TempDir()
	_, err := notes.EnqueueNote(context.Background(), InputNote{SessionID: "s1", AgentID: "main", Body: "secret protected note"})
	require.NoError(t, err)
	srv := newRealHookServer(t, notes, srvDir)

	// CLI data dir has a different secret than the server.
	require.NoError(t, os.WriteFile(filepath.Join(dataDir, HookSecretFileName), []byte("wrongsecretvalue"), 0o600))

	var out, errOut bytes.Buffer
	code := RunHookRelayCLI([]string{"--data-dir", dataDir, "--url", srv.URL},
		strings.NewReader(`{"hook_event_name":"PostToolBatch","session_id":"s1","agent_id":"main"}`), &out, &errOut)
	require.Equal(t, 0, code)
	require.Equal(t, "", out.String())
	require.Equal(t, "", errOut.String())
}

func TestRelayCLIFailOpenNonJSONStdin(t *testing.T) {
	st := openTestStore(t)
	clock := newFakeClock()
	notes := &NoteService{DB: st.Bun(), Clock: clock.Now}
	dataDir := t.TempDir()
	note, err := notes.EnqueueNote(context.Background(), InputNote{SessionID: "s1", AgentID: "main", Body: "must not be claimed"})
	require.NoError(t, err)
	srv := newRealHookServer(t, notes, dataDir)

	var out, errOut bytes.Buffer
	code := RunHookRelayCLI([]string{"--data-dir", dataDir, "--url", srv.URL},
		strings.NewReader("not-json {{{"), &out, &errOut)
	require.Equal(t, 0, code)
	require.Equal(t, "", out.String())
	require.Equal(t, "", errOut.String())
	got, err := notes.GetNote(context.Background(), note.NoteID)
	require.NoError(t, err)
	require.Equal(t, NoteStatusPending, got.Status)
}

func TestRelayCLIFailOpenServer500HTML(t *testing.T) {
	dataDir := t.TempDir()
	_, err := LoadOrCreateHookSecret(dataDir)
	require.NoError(t, err)
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("<html>bad gateway</html>"))
	}))
	t.Cleanup(srv.Close)

	var out, errOut bytes.Buffer
	code := RunHookRelayCLI([]string{"--data-dir", dataDir, "--url", srv.URL},
		strings.NewReader(`{"hook_event_name":"PostToolBatch","session_id":"s1"}`), &out, &errOut)
	require.Equal(t, 0, code)
	require.Equal(t, "", out.String())
	require.Equal(t, "", errOut.String())
	require.Equal(t, int32(1), requests.Load())
}

func TestRelayCLIFailOpenNonJSON200Response(t *testing.T) {
	dataDir := t.TempDir()
	_, err := LoadOrCreateHookSecret(dataDir)
	require.NoError(t, err)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("this is not json"))
	}))
	t.Cleanup(srv.Close)

	var out, errOut bytes.Buffer
	code := RunHookRelayCLI([]string{"--data-dir", dataDir, "--url", srv.URL},
		strings.NewReader(`{"hook_event_name":"PostToolBatch","session_id":"s1"}`), &out, &errOut)
	require.Equal(t, 0, code)
	require.Equal(t, "", out.String())
	require.Equal(t, "", errOut.String())
}

func TestRelayCLIFailOpenMissingDataDir(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "does-not-exist")
	var out, errOut bytes.Buffer
	code := RunHookRelayCLI([]string{"--data-dir", missing, "--url", "http://127.0.0.1:1"},
		strings.NewReader(`{"hook_event_name":"PostToolBatch","session_id":"s1"}`), &out, &errOut)
	require.Equal(t, 0, code)
	require.Equal(t, "", out.String())
	require.Equal(t, "", errOut.String())
}

func TestRelayCLIFailOpenMissingEndpointFile(t *testing.T) {
	dataDir := t.TempDir()
	_, err := LoadOrCreateHookSecret(dataDir)
	require.NoError(t, err)
	var out, errOut bytes.Buffer
	code := RunHookRelayCLI([]string{"--data-dir", dataDir},
		strings.NewReader(`{"hook_event_name":"PostToolBatch","session_id":"s1"}`), &out, &errOut)
	require.Equal(t, 0, code)
	require.Equal(t, "", out.String())
	require.Equal(t, "", errOut.String())
}

func TestRelayCLIFailOpenOversizedStdin(t *testing.T) {
	dataDir := t.TempDir()
	_, err := LoadOrCreateHookSecret(dataDir)
	require.NoError(t, err)
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(srv.Close)
	require.NoError(t, WriteInternalEndpointFile(dataDir, srv.URL))

	huge := `{"hook_event_name":"PostToolBatch","session_id":"s1","pad":"` + strings.Repeat("a", (1<<20)+10) + `"}`
	var out, errOut bytes.Buffer
	code := RunHookRelayCLI([]string{"--data-dir", dataDir}, strings.NewReader(huge), &out, &errOut)
	require.Equal(t, 0, code)
	require.Equal(t, "", out.String())
	require.Equal(t, "", errOut.String())
	require.Equal(t, int32(0), requests.Load())
}

func TestRelayCLIFailOpenEmptyStdinAndInvalidFlags(t *testing.T) {
	dataDir := t.TempDir()
	_, err := LoadOrCreateHookSecret(dataDir)
	require.NoError(t, err)
	var out, errOut bytes.Buffer
	code := RunHookRelayCLI([]string{"--data-dir", dataDir}, strings.NewReader(""), &out, &errOut)
	require.Equal(t, 0, code)
	require.Equal(t, "", out.String())
	require.Equal(t, "", errOut.String())

	var out2, errOut2 bytes.Buffer
	code = RunHookRelayCLI([]string{"--unknown-flag"}, strings.NewReader(`{}`), &out2, &errOut2)
	require.Equal(t, 0, code)
	require.Equal(t, "", out2.String())
	require.Equal(t, "", errOut2.String())
}

func TestRelayCLIEmptyJSONObjectResponse(t *testing.T) {
	dataDir := t.TempDir()
	_, err := LoadOrCreateHookSecret(dataDir)
	require.NoError(t, err)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(srv.Close)

	var out, errOut bytes.Buffer
	code := RunHookRelayCLI([]string{"--data-dir", dataDir, "--url", srv.URL},
		strings.NewReader(`{"hook_event_name":"PostToolBatch","session_id":"s1"}`), &out, &errOut)
	require.Equal(t, 0, code)
	require.Equal(t, "", errOut.String())
	require.True(t, len(out.Bytes()) == 0 || json.Valid(out.Bytes()))
}

func TestRelayCLIProxyDisabledTransport(t *testing.T) {
	// Sanity check: env proxy vars must not redirect loopback traffic because
	// Transport.Proxy is nil.
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	t.Setenv("HTTPS_PROXY", "http://127.0.0.1:1")
	st := openTestStore(t)
	clock := newFakeClock()
	notes := &NoteService{DB: st.Bun(), Clock: clock.Now}
	dataDir := t.TempDir()
	_, err := notes.EnqueueNote(context.Background(), InputNote{SessionID: "s1", AgentID: "main", Body: "proxy bypass note"})
	require.NoError(t, err)
	_ = newRealHookServer(t, notes, dataDir)
	var out, errOut bytes.Buffer
	code := RunHookRelayCLI([]string{"--data-dir", dataDir},
		strings.NewReader(`{"hook_event_name":"PostToolBatch","session_id":"s1","agent_id":"main"}`), &out, &errOut)
	require.Equal(t, 0, code)
	require.Equal(t, "", errOut.String())
	require.Contains(t, out.String(), "proxy bypass note")
}

func TestLoadOrCreateHookSecretStableAndMode(t *testing.T) {
	dir := t.TempDir()
	secret, err := LoadOrCreateHookSecret(dir)
	require.NoError(t, err)
	require.Len(t, secret, 64)
	info, err := os.Stat(filepath.Join(dir, HookSecretFileName))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())

	secret2, err := LoadOrCreateHookSecret(dir)
	require.NoError(t, err)
	require.Equal(t, secret, secret2)

	loaded, err := LoadHookSecret(dir)
	require.NoError(t, err)
	require.Equal(t, secret, loaded)

	_, err = LoadHookSecret(filepath.Join(dir, "missing"))
	require.Error(t, err)
	_, err = LoadOrCreateHookSecret("")
	require.Error(t, err)
}

func TestWriteInternalEndpointFileModeAndContent(t *testing.T) {
	dir := t.TempDir()
	url := "http://127.0.0.1:54321"
	require.NoError(t, WriteInternalEndpointFile(dir, url))
	info, err := os.Stat(filepath.Join(dir, InternalEndpointFileName))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
	got, err := ReadInternalEndpointFile(dir)
	require.NoError(t, err)
	require.Equal(t, url, got)
	require.Error(t, WriteInternalEndpointFile(dir, ""))
	require.Error(t, WriteInternalEndpointFile("", url))
}

func newLoopbackHookRequest(t *testing.T, method, body, secret string) *http.Request {
	t.Helper()
	req := httptest.NewRequest(method, InternalHookPath, strings.NewReader(body))
	req.RemoteAddr = "127.0.0.1:45678"
	if secret != "" {
		req.Header.Set(HookSecretHeader, secret)
	}
	return req
}

func TestInternalHookHandlerRejectsNonLoopback(t *testing.T) {
	st := openTestStore(t)
	clock := newFakeClock()
	notes := &NoteService{DB: st.Bun(), Clock: clock.Now}
	note, err := notes.EnqueueNote(context.Background(), InputNote{SessionID: "s1", AgentID: "main", Body: "secret note"})
	require.NoError(t, err)
	secret, err := LoadOrCreateHookSecret(t.TempDir())
	require.NoError(t, err)
	handler := NewInternalHookHandler(InternalHookConfig{Notes: notes, Secret: secret})

	req := httptest.NewRequest(http.MethodPost, InternalHookPath,
		strings.NewReader(`{"hook_event_name":"PostToolBatch","session_id":"s1","agent_id":"main"}`))
	req.RemoteAddr = "203.0.113.5:4444"
	req.Header.Set(HookSecretHeader, string(secret))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	require.Equal(t, http.StatusForbidden, rec.Code)
	require.NotContains(t, rec.Body.String(), "additionalContext")
	require.NotContains(t, rec.Body.String(), "secret note")
	got, err := notes.GetNote(context.Background(), note.NoteID)
	require.NoError(t, err)
	require.Equal(t, NoteStatusPending, got.Status)

	// Also reject arbitary non-loopback variants.
	for _, addr := range []string{"8.8.8.8:1234", "192.168.1.10:9999", "[2001:db8::1]:443", ""} {
		req2 := httptest.NewRequest(http.MethodPost, InternalHookPath, strings.NewReader(`{}`))
		req2.RemoteAddr = addr
		req2.Header.Set(HookSecretHeader, string(secret))
		rec2 := httptest.NewRecorder()
		handler.ServeHTTP(rec2, req2)
		require.Equal(t, http.StatusForbidden, rec2.Code, "addr %q", addr)
	}
}

func TestInternalHookHandlerAuthMethodAndInvalidJSON(t *testing.T) {
	st := openTestStore(t)
	clock := newFakeClock()
	notes := &NoteService{DB: st.Bun(), Clock: clock.Now}
	secret := []byte("unit-test-secret-value")
	handler := NewInternalHookHandler(InternalHookConfig{Notes: notes, Secret: secret})

	// Wrong secret.
	req := newLoopbackHookRequest(t, http.MethodPost, `{"session_id":"s1"}`, "wrong")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	require.Equal(t, http.StatusForbidden, rec.Code)

	// Missing secret.
	req = newLoopbackHookRequest(t, http.MethodPost, `{"session_id":"s1"}`, "")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	require.Equal(t, http.StatusForbidden, rec.Code)

	// Non-POST.
	req = newLoopbackHookRequest(t, http.MethodGet, "", string(secret))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	require.Equal(t, http.StatusMethodNotAllowed, rec.Code)

	// Invalid JSON.
	req = newLoopbackHookRequest(t, http.MethodPost, "not json", string(secret))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	require.Equal(t, http.StatusBadRequest, rec.Code)

	// Handler without any secret rejects everything (fail closed).
	noSecretHandler := NewInternalHookHandler(InternalHookConfig{Notes: notes})
	req = newLoopbackHookRequest(t, http.MethodPost, `{"session_id":"s1"}`, "anything")
	rec = httptest.NewRecorder()
	noSecretHandler.ServeHTTP(rec, req)
	require.Equal(t, http.StatusForbidden, rec.Code)

	// Handler with DataDir creates and uses the secret file.
	dir := t.TempDir()
	dataDirHandler := NewInternalHookHandler(InternalHookConfig{Notes: notes, DataDir: dir})
	fileSecret, err := LoadHookSecret(dir)
	require.NoError(t, err)
	req = newLoopbackHookRequest(t, http.MethodPost, `{"hook_event_name":"PostToolBatch","session_id":"nobody"}`, string(fileSecret))
	rec = httptest.NewRecorder()
	dataDirHandler.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code)
	require.JSONEq(t, `{}`, rec.Body.String())
}

func TestInternalHookHandlerRejectsOversizedBody(t *testing.T) {
	notes := &NoteService{}
	secret := []byte("s")
	handler := NewInternalHookHandler(InternalHookConfig{Notes: notes, Secret: secret})
	big := strings.Repeat("a", HookRelayMaxStdinBytes+10)
	req := newLoopbackHookRequest(t, http.MethodPost, big, string(secret))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	require.Equal(t, http.StatusBadRequest, rec.Code)
}

func TestInternalHookHandlerPostToolBatchConsumedOrder(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	notes := &NoteService{DB: st.Bun(), Clock: clock.Now}
	secret := []byte("order-secret")
	handler := NewInternalHookHandler(InternalHookConfig{Notes: notes, Secret: secret})

	noteA, err := notes.EnqueueNote(ctx, InputNote{NoteID: "01NOTEAAAA00000000000000000", SessionID: "s1", AgentID: "main", Body: "note A"})
	require.NoError(t, err)
	clock.Advance(time.Millisecond)

	// First PostToolBatch claims A.
	req := newLoopbackHookRequest(t, http.MethodPost,
		`{"hook_event_name":"PostToolBatch","session_id":"s1","agent_id":"main"}`, string(secret))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, rec.Body.String(), "note A")
	require.NotContains(t, rec.Body.String(), "note B")
	gotA, err := notes.GetNote(ctx, noteA.NoteID)
	require.NoError(t, err)
	require.Equal(t, NoteStatusDelivered, gotA.Status)
	require.Equal(t, 1, gotA.DeliveryCount)

	// Enqueue B while A is still delivered.
	noteB, err := notes.EnqueueNote(ctx, InputNote{NoteID: "01NOTEBBBB00000000000000000", SessionID: "s1", AgentID: "main", Body: "note B"})
	require.NoError(t, err)
	clock.Advance(time.Millisecond)

	// Second PostToolBatch must first confirm A consumed, then claim B.
	req2 := newLoopbackHookRequest(t, http.MethodPost,
		`{"hook_event_name":"PostToolBatch","session_id":"s1","agent_id":"main"}`, string(secret))
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, req2)
	require.Equal(t, http.StatusOK, rec2.Code)
	require.Contains(t, rec2.Body.String(), "note B")
	require.NotContains(t, rec2.Body.String(), "note A")

	gotA, err = notes.GetNote(ctx, noteA.NoteID)
	require.NoError(t, err)
	require.Equal(t, NoteStatusConsumed, gotA.Status, "A must be consumed before claiming B")
	gotB, err := notes.GetNote(ctx, noteB.NoteID)
	require.NoError(t, err)
	require.Equal(t, NoteStatusDelivered, gotB.Status)
	require.Equal(t, 1, gotB.DeliveryCount)

	// Advance past the stale window: only B is requeued; A stays consumed and
	// is never re-delivered.
	clock.Advance(130 * time.Second)
	requeued, err := notes.RequeueStaleNotes(ctx, 120_000, clock.Now().UnixMilli())
	require.NoError(t, err)
	require.Equal(t, 1, requeued)
	gotA, err = notes.GetNote(ctx, noteA.NoteID)
	require.NoError(t, err)
	require.Equal(t, NoteStatusConsumed, gotA.Status)
	gotB, err = notes.GetNote(ctx, noteB.NoteID)
	require.NoError(t, err)
	require.Equal(t, NoteStatusPending, gotB.Status)

	req3 := newLoopbackHookRequest(t, http.MethodPost,
		`{"hook_event_name":"SessionStart","session_id":"s1","agent_id":"main"}`, string(secret))
	rec3 := httptest.NewRecorder()
	handler.ServeHTTP(rec3, req3)
	require.Contains(t, rec3.Body.String(), "note B")
	require.NotContains(t, rec3.Body.String(), "note A")
}

func TestInternalHookHandlerEventsUserPromptSubmitAndSessionStart(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	notes := &NoteService{DB: st.Bun(), Clock: clock.Now}
	secret := []byte("events-secret")
	handler := NewInternalHookHandler(InternalHookConfig{Notes: notes, Secret: secret})

	_, err := notes.EnqueueNote(ctx, InputNote{SessionID: "s1", AgentID: "*", Body: "submit note"})
	require.NoError(t, err)

	req := newLoopbackHookRequest(t, http.MethodPost,
		`{"hook_event_name":"UserPromptSubmit","session_id":"s1","agent_id":"main"}`, string(secret))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, rec.Body.String(), "submit note")
	var parsed struct {
		HookSpecificOutput struct {
			AdditionalContext string `json:"additionalContext"`
		} `json:"hookSpecificOutput"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &parsed))
	require.NotEmpty(t, parsed.HookSpecificOutput.AdditionalContext)

	clock.Advance(time.Millisecond)
	_, err = notes.EnqueueNote(ctx, InputNote{SessionID: "s1", AgentID: "*", Body: "session start note"})
	require.NoError(t, err)
	req2 := newLoopbackHookRequest(t, http.MethodPost,
		`{"event":"SessionStart","session_id":"s1","agent_id":"main"}`, string(secret))
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, req2)
	require.Contains(t, rec2.Body.String(), "session start note")

	// No pending notes left -> {}.
	req3 := newLoopbackHookRequest(t, http.MethodPost,
		`{"hook_event_name":"SessionStart","session_id":"s1","agent_id":"main"}`, string(secret))
	rec3 := httptest.NewRecorder()
	handler.ServeHTTP(rec3, req3)
	require.Equal(t, http.StatusOK, rec3.Code)
	require.JSONEq(t, `{}`, rec3.Body.String())

	// Missing session_id -> {} and unknown event -> {}.
	for _, body := range []string{
		`{"hook_event_name":"PostToolBatch"}`,
		`{"hook_event_name":"UnknownEvent","session_id":"s1"}`,
		`{"session_id":"s1"}`,
	} {
		r := newLoopbackHookRequest(t, http.MethodPost, body, string(secret))
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		require.Equal(t, http.StatusOK, w.Code)
		require.JSONEq(t, `{}`, w.Body.String())
	}
}

func TestInternalHookHandlerStopFailureImmediateAndAsync(t *testing.T) {
	received := make(chan BridgeError, 1)
	secret := []byte("stop-secret")
	handler := NewInternalHookHandler(InternalHookConfig{
		Secret: secret,
		StopFailureHandler: func(be BridgeError) {
			received <- be
		},
	})
	t.Cleanup(func() { handler.Close() })

	body := `{"hook_event_name":"StopFailure","session_id":"s1","agent_id":"main","errorType":"APIConnectionTimeoutError","errorMessage":"request timed out","failed_turn_id":"turn-9"}`
	req := newLoopbackHookRequest(t, http.MethodPost, body, string(secret))
	rec := httptest.NewRecorder()
	start := time.Now()
	handler.ServeHTTP(rec, req)
	elapsed := time.Since(start)
	require.Equal(t, http.StatusOK, rec.Code)
	require.JSONEq(t, `{}`, rec.Body.String())
	require.Less(t, elapsed, 200*time.Millisecond, "StopFailure response must be immediate")

	select {
	case be := <-received:
		require.Equal(t, CategoryTransientNetwork, be.Category)
		require.Equal(t, "APIConnectionTimeoutError", be.ErrorType)
		require.Contains(t, be.Message, "request timed out")
		require.Equal(t, SideEffectNone, be.SideEffect)
		require.Equal(t, "main", be.AgentID)
		require.Equal(t, "turn-9", be.FailedTurnID)
	case <-time.After(2 * time.Second):
		t.Fatal("async StopFailure handler was not invoked")
	}
	handler.Close()
}

func TestInternalHookHandlerStopFailureAsyncHealer(t *testing.T) {
	st := openTestStore(t)
	clock := newFakeClock()
	bridge := newFakeBridge()
	h, _ := newTestHealer(t, st, bridge, clock, nil)
	secret := []byte("stop-healer-secret")
	handler := NewInternalHookHandler(InternalHookConfig{
		Secret:            secret,
		Healer:            h,
		AutoOnStopFailure: true,
	})
	t.Cleanup(func() { handler.Close() })

	body := `{"hook_event_name":"StopFailure","session_id":"s-stop","agent_id":"main","errorType":"APIConnectionTimeoutError","errorMessage":"request timed out"}`
	req := newLoopbackHookRequest(t, http.MethodPost, body, string(secret))
	rec := httptest.NewRecorder()
	start := time.Now()
	handler.ServeHTTP(rec, req)
	require.Less(t, time.Since(start), 200*time.Millisecond)
	require.JSONEq(t, `{}`, rec.Body.String())

	eventually(t, 3*time.Second, func() bool {
		return bridge.activeCalls() == 1
	}, "StopFailure should asynchronously trigger the healer through the gates")
	calls, _, _, _ := bridge.counts()
	require.Equal(t, 1, calls)
	require.Equal(t, 1, h.Status("s-stop").ConsecutiveAutoRecoveries)
	h.Close()
}

func TestInternalHookHandlerStopFailureDisabled(t *testing.T) {
	st := openTestStore(t)
	clock := newFakeClock()
	bridge := newFakeBridge()
	h, _ := newTestHealer(t, st, bridge, clock, nil)
	secret := []byte("stop-disabled-secret")
	handler := NewInternalHookHandler(InternalHookConfig{
		Secret:               secret,
		Healer:               h,
		DisableOnStopFailure: true,
	})
	t.Cleanup(func() {
		h.Close()
		handler.Close()
	})

	body := `{"hook_event_name":"StopFailure","session_id":"s-disable","errorType":"APIConnectionTimeoutError","errorMessage":"request timed out"}`
	req := newLoopbackHookRequest(t, http.MethodPost, body, string(secret))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code)
	handler.Close()
	require.Equal(t, 0, bridge.activeCalls())
	require.Equal(t, 0, h.Status("s-disable").ConsecutiveAutoRecoveries)
}

func TestInternalHookHandlerStopFailureNestedErrorAndAuth(t *testing.T) {
	received := make(chan BridgeError, 1)
	handler := NewInternalHookHandler(InternalHookConfig{
		Secret: []byte("nested-secret"),
		StopFailureHandler: func(be BridgeError) {
			received <- be
		},
	})
	t.Cleanup(func() { handler.Close() })

	body := `{"hook_event_name":"StopFailure","session_id":"s1","error":{"name":"AuthenticationError","message":"401 unauthorized"}}`
	req := newLoopbackHookRequest(t, http.MethodPost, body, "nested-secret")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code)
	select {
	case be := <-received:
		require.Equal(t, CategoryAuthForbidden, be.Category)
		require.Contains(t, be.Message, "unauthorized")
	case <-time.After(2 * time.Second):
		t.Fatal("nested error callback not invoked")
	}
}
