package upstream

import (
	"context"
	"encoding/json"
	"errors"
	"io"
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
)

type recordedHTTPRequest struct {
	Method  string
	Path    string
	Query   string
	Headers http.Header
	Body    []byte
}

type fakeHTTPServer struct {
	srv     *httptest.Server
	mu      sync.Mutex
	reqs    []recordedHTTPRequest
	handler func(w http.ResponseWriter, r *http.Request, body []byte)
}

func newFakeHTTPServer(t *testing.T, handler func(w http.ResponseWriter, r *http.Request, body []byte)) *fakeHTTPServer {
	t.Helper()
	f := &fakeHTTPServer{handler: handler}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		rec := recordedHTTPRequest{
			Method:  r.Method,
			Path:    r.URL.Path,
			Query:   r.URL.RawQuery,
			Headers: r.Header.Clone(),
			Body:    append([]byte(nil), body...),
		}
		f.mu.Lock()
		f.reqs = append(f.reqs, rec)
		f.mu.Unlock()
		if f.handler != nil {
			f.handler(w, r, body)
		}
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeHTTPServer) requests() []recordedHTTPRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]recordedHTTPRequest(nil), f.reqs...)
}

func (f *fakeHTTPServer) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.reqs)
}

func TestResolveURLRules(t *testing.T) {
	cases := []struct {
		base string
		path string
		want string
	}{
		{"http://127.0.0.1:58627/", "/api/v1/meta", "http://127.0.0.1:58627/api/v1/meta"},
		{"http://127.0.0.1:58627", "/api/v1/meta", "http://127.0.0.1:58627/api/v1/meta"},
		{"http://127.0.0.1:58627", "/sessions", "http://127.0.0.1:58627/api/v1/sessions"},
		{"http://127.0.0.1:58627/api/v1", "/sessions/s1/prompts", "http://127.0.0.1:58627/api/v1/sessions/s1/prompts"},
		{"http://127.0.0.1:58627/api/v1/", "/api/v1/meta", "http://127.0.0.1:58627/api/v1/meta"},
		{"http://127.0.0.1:58627/api/v1", "/api/v1/ws", "http://127.0.0.1:58627/api/v1/ws"},
		{"http://127.0.0.1:58627", "/sessions?x=1", "http://127.0.0.1:58627/api/v1/sessions?x=1"},
		{"http://127.0.0.1:58627/api/v1", "/sessions/s1/prompts/p1:abort", "http://127.0.0.1:58627/api/v1/sessions/s1/prompts/p1:abort"},
	}
	for _, tc := range cases {
		require.Equal(t, tc.want, resolveURL(tc.base, tc.path), "base=%s path=%s", tc.base, tc.path)
	}
}

func TestWSURLFromBase(t *testing.T) {
	u, err := wsURLFromBase("http://127.0.0.1:58627")
	require.NoError(t, err)
	require.Equal(t, "ws://127.0.0.1:58627/api/v1/ws", u)

	u, err = wsURLFromBase("https://host.example/")
	require.NoError(t, err)
	require.Equal(t, "wss://host.example/api/v1/ws", u)

	u, err = wsURLFromBase("http://host:1234/api/v1")
	require.NoError(t, err)
	require.Equal(t, "ws://host:1234/api/v1/ws", u)
}

func TestClient_DoEnvelopeHeadersAndVerbatimBody(t *testing.T) {
	fake := newFakeHTTPServer(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		switch r.URL.Path {
		case "/api/v1/meta":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"code":0,"msg":"success","data":{"server_version":"1.0.0"},"request_id":"req-1"}`))
		case "/api/v1/echo":
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"code":0,"msg":"created","data":{"len":` + jsonNumber(len(body)) + `},"request_id":"req-2"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"code":40401,"msg":"session not found","data":null,"request_id":"req-404"}`))
		}
	})

	client, err := NewClient(fake.srv.URL+"/", staticToken("test-token"), WithClientLogger(discardLogger()))
	require.NoError(t, err)
	t.Cleanup(client.Close)

	// GET /meta with path without /api/v1 prefix.
	resp, err := client.Do(context.Background(), http.MethodGet, "/meta", nil, nil)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.HTTPStatus)
	require.Equal(t, 0, resp.Code)
	require.Equal(t, "req-1", resp.RequestID)
	require.JSONEq(t, `{"server_version":"1.0.0"}`, string(resp.Data))

	// Verbatim body bytes, including unusual whitespace and key order.
	body := []byte(`{  "b" : 2, "a":1 }`)
	resp, err = client.Do(context.Background(), http.MethodPost, "/api/v1/echo", body, map[string]string{"X-Extra": "yes"})
	require.NoError(t, err)
	require.Equal(t, http.StatusCreated, resp.HTTPStatus)
	require.Equal(t, 0, resp.Code)

	reqs := fake.requests()
	require.Len(t, reqs, 2)
	require.Equal(t, "/api/v1/meta", reqs[0].Path)
	require.Equal(t, "Bearer test-token", reqs[0].Headers.Get("Authorization"))
	require.Empty(t, reqs[0].Headers.Get("Origin"))
	require.Empty(t, reqs[0].Headers.Get("Content-Type"))
	require.Equal(t, "/api/v1/echo", reqs[1].Path)
	require.Equal(t, body, reqs[1].Body)
	require.Equal(t, "application/json", reqs[1].Headers.Get("Content-Type"))
	require.Equal(t, "yes", reqs[1].Headers.Get("X-Extra"))

	// Non-2xx still parses envelope code.
	resp, err = client.Do(context.Background(), http.MethodGet, "/sessions/missing", nil, nil)
	require.NoError(t, err)
	require.Equal(t, http.StatusNotFound, resp.HTTPStatus)
	require.Equal(t, 40401, resp.Code)
	require.Equal(t, "req-404", resp.RequestID)
}

func jsonNumber(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}

func TestClient_GETCancellationPropagates(t *testing.T) {
	started := make(chan struct{})
	canceled := make(chan struct{})
	fake := newFakeHTTPServer(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		close(started)
		<-r.Context().Done()
		close(canceled)
	})
	client, err := NewClient(fake.srv.URL, staticToken("tok"), WithClientLogger(discardLogger()))
	require.NoError(t, err)
	t.Cleanup(client.Close)

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		_, err := client.Do(ctx, http.MethodGet, "/fs:grep", nil, nil)
		errCh <- err
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("server handler did not start")
	}
	cancel()
	select {
	case err := <-errCh:
		require.Error(t, err)
		require.True(t, errors.Is(err, context.Canceled) || strings.Contains(err.Error(), "context canceled"), "got %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("client request did not cancel")
	}
	eventually(t, 2*time.Second, func() bool {
		select {
		case <-canceled:
			return true
		default:
			return false
		}
	}, "upstream request context should be canceled")
}

func TestClient_401TokenReloadSelfHeal(t *testing.T) {
	dir := t.TempDir()
	tokenPath := filepath.Join(dir, "server.token")
	require.NoError(t, os.WriteFile(tokenPath, []byte("old-token"), 0o600))
	tokens := NewFileTokenSource(tokenPath, WithTokenCacheTTL(time.Minute), WithTokenLogger(discardLogger()), WithTokenPermWarn(func(string) {}))

	var mu sync.Mutex
	rotate := false
	var seenAuth []string
	fake := newFakeHTTPServer(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		mu.Lock()
		doRotate := rotate
		seenAuth = append(seenAuth, r.Header.Get("Authorization"))
		mu.Unlock()
		if doRotate {
			_ = os.WriteFile(tokenPath, []byte("new-token"), 0o600)
			rotate = false
		}
		if r.Header.Get("Authorization") == "Bearer new-token" {
			_, _ = w.Write([]byte(`{"code":0,"msg":"ok","data":{"ok":true},"request_id":"r"}`))
			return
		}
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"code":40101,"msg":"Unauthorized","data":null,"request_id":"r"}`))
	})

	client, err := NewClient(fake.srv.URL, tokens, WithClientLogger(discardLogger()))
	require.NoError(t, err)
	t.Cleanup(client.Close)

	// GET: token rotates, GET auto-replays once with new token.
	mu.Lock()
	rotate = true
	mu.Unlock()
	resp, err := client.Do(context.Background(), http.MethodGet, "/meta", nil, nil)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.HTTPStatus)
	require.Equal(t, 0, resp.Code)
	require.Equal(t, 2, fake.count())

	// POST without RetrySafe: must NOT auto-replay after 401.
	require.NoError(t, os.WriteFile(tokenPath, []byte("rotating-token"), 0o600))
	_, _ = tokens.Reload()
	require.NoError(t, os.WriteFile(tokenPath, []byte("new-token"), 0o600))
	before := fake.count()
	resp, err = client.Do(context.Background(), http.MethodPost, "/sessions", []byte(`{}`), nil)
	require.NoError(t, err)
	require.Equal(t, http.StatusUnauthorized, resp.HTTPStatus)
	require.Equal(t, before+1, fake.count())

	// POST with explicit RetrySafe: auto-replays once.
	require.NoError(t, os.WriteFile(tokenPath, []byte("rotating-token-2"), 0o600))
	_, _ = tokens.Reload()
	require.NoError(t, os.WriteFile(tokenPath, []byte("new-token"), 0o600))
	mu.Lock()
	rotate = true
	mu.Unlock()
	before = fake.count()
	resp, err = client.DoWithOptions(context.Background(), http.MethodPost, "/sessions", []byte(`{}`), nil, RequestOptions{RetrySafe: true})
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.HTTPStatus)
	require.Equal(t, before+2, fake.count())

	// Same token after 401: no replay.
	require.NoError(t, os.WriteFile(tokenPath, []byte("unchanged-bad"), 0o600))
	_, _ = tokens.Reload()
	// avoid rotation overwriting; make server not write old/new? rotate false currently;
	// handler writes new-token only when rotate true; it's false, so unchanged-bad stays 401.
	before = fake.count()
	resp, err = client.Do(context.Background(), http.MethodGet, "/meta", nil, nil)
	require.NoError(t, err)
	require.Equal(t, http.StatusUnauthorized, resp.HTTPStatus)
	require.Equal(t, before+1, fake.count())
}

func TestClient_42901BanCooldownBlocksNetwork(t *testing.T) {
	var calls atomic.Int32
	fake := newFakeHTTPServer(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		n := calls.Add(1)
		if n == 1 {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"code":42901,"msg":"Too many failed auth attempts","data":null,"request_id":"r"}`))
			return
		}
		_, _ = w.Write([]byte(`{"code":0,"msg":"ok","data":{"ok":true},"request_id":"r"}`))
	})

	cooldown := 120 * time.Millisecond
	client, err := NewClient(fake.srv.URL, staticToken("tok"),
		WithBanCooldown(cooldown),
		WithClientLogger(discardLogger()),
	)
	require.NoError(t, err)
	t.Cleanup(client.Close)

	resp, err := client.Do(context.Background(), http.MethodGet, "/meta", nil, nil)
	require.NoError(t, err)
	require.Equal(t, http.StatusTooManyRequests, resp.HTTPStatus)
	require.Equal(t, 42901, resp.Code)
	require.Equal(t, int32(1), calls.Load())

	// While cooling down no network request is sent.
	_, err = client.Do(context.Background(), http.MethodGet, "/meta", nil, nil)
	require.ErrorIs(t, err, ErrUpstreamBanned)
	var banned *BannedError
	require.True(t, errors.As(err, &banned))
	require.Greater(t, banned.RetryAfterMs, int64(0))
	require.Equal(t, int32(1), calls.Load())

	// After cooldown expires a probe is allowed and succeeds.
	eventually(t, 2*time.Second, func() bool {
		ok, _ := client.BanGuard().Banned()
		return !ok
	}, "cooldown should expire")
	resp, err = client.Do(context.Background(), http.MethodGet, "/meta", nil, nil)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.HTTPStatus)
	require.Equal(t, int32(2), calls.Load())
}

func TestClient_PromptHelpers(t *testing.T) {
	var mu sync.Mutex
	var seen []recordedHTTPRequest
	fake := newFakeHTTPServer(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		mu.Lock()
		seen = append(seen, recordedHTTPRequest{Method: r.Method, Path: r.URL.Path, Query: r.URL.RawQuery, Body: append([]byte(nil), body...)})
		mu.Unlock()
		switch {
		case r.URL.Path == "/api/v1/sessions/s1/prompts/p1":
			_, _ = w.Write([]byte(`{"code":0,"msg":"ok","data":{"prompt_id":"p1","submitted":true},"request_id":"r"}`))
		case r.URL.Path == "/api/v1/sessions/s1/prompts/p1:abort":
			_, _ = w.Write([]byte(`{"code":0,"msg":"ok","data":{"aborted":true},"request_id":"r"}`))
		case r.URL.Path == "/api/v1/sessions/s1/prompts":
			_, _ = w.Write([]byte(`{"code":0,"msg":"ok","data":{"active":null,"queued":[{"prompt_id":"p1"}]},"request_id":"r"}`))
		case r.URL.Path == "/api/v1/sessions/s2/prompts":
			_, _ = w.Write([]byte(`{"code":0,"msg":"ok","data":{"active":{"prompt_id":"x"},"queued":[]},"request_id":"r"}`))
		case r.URL.Path == "/api/v1/sessions/s3/prompts":
			_, _ = w.Write([]byte(`{"code":0,"msg":"ok","data":{"active":null,"queued":[]},"request_id":"r"}`))
		case r.URL.Path == "/api/v1/sessions/s3/agents/main/turns":
			_, _ = w.Write([]byte(`{"code":0,"msg":"ok","data":{"turns":[{"turn_id":"t9","prompt_ids":["p1"]}],"has_more":false},"request_id":"r"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"code":40401,"msg":"not found","data":null,"request_id":"r"}`))
		}
	})
	client, err := NewClient(fake.srv.URL, staticToken("tok"), WithClientLogger(discardLogger()))
	require.NoError(t, err)
	t.Cleanup(client.Close)

	fixed := []byte(`{"content":[{"type":"text","text":"hi"}],  "delivery":"queue"}`)
	resp, err := client.PutPrompt(context.Background(), "s1", "p1", fixed)
	require.NoError(t, err)
	require.Equal(t, 0, resp.Code)

	resp, err = client.AbortPrompt(context.Background(), "s1", "p1")
	require.NoError(t, err)
	require.Equal(t, 0, resp.Code)

	// Reconcile: queued
	res, err := client.ReconcilePrompt(context.Background(), "s1", "", "p1")
	require.NoError(t, err)
	require.True(t, res.Found)
	require.Equal(t, PromptLocationQueued, res.Location)

	// Reconcile: active
	res, err = client.ReconcilePrompt(context.Background(), "s2", "main", "x")
	require.NoError(t, err)
	require.True(t, res.Found)
	require.Equal(t, PromptLocationActive, res.Location)

	// Reconcile: turn
	res, err = client.ReconcilePrompt(context.Background(), "s3", "main", "p1")
	require.NoError(t, err)
	require.True(t, res.Found)
	require.Equal(t, PromptLocationTurn, res.Location)
	require.Equal(t, "t9", res.TurnID)

	mu.Lock()
	reqs := append([]recordedHTTPRequest(nil), seen...)
	mu.Unlock()
	var putReq, abortReq, turnsReq *recordedHTTPRequest
	for i := range reqs {
		switch {
		case reqs[i].Path == "/api/v1/sessions/s1/prompts/p1" && reqs[i].Method == http.MethodPut:
			putReq = &reqs[i]
		case reqs[i].Path == "/api/v1/sessions/s1/prompts/p1:abort" && reqs[i].Method == http.MethodPost:
			abortReq = &reqs[i]
		case reqs[i].Path == "/api/v1/sessions/s3/agents/main/turns":
			turnsReq = &reqs[i]
		}
	}
	require.NotNil(t, putReq)
	require.Equal(t, fixed, putReq.Body, "PutPrompt must send exact body bytes")
	require.NotNil(t, abortReq)
	require.NotNil(t, turnsReq)
	require.Equal(t, "page_size=20", turnsReq.Query)
}
