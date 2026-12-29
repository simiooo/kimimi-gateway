package delivery

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/simiooo/kimimi-gateway/internal/upstream"
	"github.com/stretchr/testify/require"
)

type staticTestToken string

func (s staticTestToken) Token() (string, error) { return string(s), nil }

type recordedRequest struct {
	Method     string
	Path       string
	RawQuery   string
	AuthHeader string
	Body       []byte
}

func newAdapterTestServer(t *testing.T) (*httptest.Server, *[]recordedRequest, *sync.Mutex) {
	t.Helper()
	var mu sync.Mutex
	var reqs []recordedRequest
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		reqs = append(reqs, recordedRequest{
			Method:     r.Method,
			Path:       r.URL.Path,
			RawQuery:   r.URL.RawQuery,
			AuthHeader: r.Header.Get("Authorization"),
			Body:       body,
		})
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPut && r.URL.Path == "/api/v1/sessions/sess-1/prompts/pid-1":
			_, _ = w.Write([]byte(`{"code":0,"msg":"ok","data":{"submitted":true,"accepted_as":"turn"}}`))
		case r.Method == http.MethodPut && r.URL.Path == "/api/v1/sessions/sess-1/prompts/expired-1":
			w.WriteHeader(http.StatusGone)
			_, _ = w.Write([]byte(`{"code":41003,"msg":"file expired"}`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/sessions/sess-1/prompts":
			_, _ = w.Write([]byte(`{"code":0,"msg":"ok","data":{"active":null,"queued":[{"prompt_id":"pid-1"}]}}`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/sessions/sess-1/agents/main/turns":
			_, _ = w.Write([]byte(`{"code":0,"msg":"ok","data":{"turns":[{"turn_id":"t1","prompt_ids":["pid-1"]}]}}`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/sessions/sess-1/prompts/pid-1:abort":
			_, _ = w.Write([]byte(`{"code":0,"msg":"ok","data":{"aborted":true}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"code":40401,"msg":"not found"}`))
		}
	})
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return srv, &reqs, &mu
}

func TestUpstreamAdapterPutPromptRawBytesAndEnvelope(t *testing.T) {
	srv, reqs, mu := newAdapterTestServer(t)
	client, err := upstream.NewClient(srv.URL, staticTestToken("test-token"))
	require.NoError(t, err)
	defer client.Close()
	adapter := NewUpstreamAdapter(client)
	body := []byte(`{"b": 2,   "a": 1}`)
	res, err := adapter.PutPrompt(context.Background(), "sess-1", "pid-1", body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, res.HTTPStatus)
	require.Equal(t, 0, res.Code)
	require.NotNil(t, res.Data)
	require.Equal(t, true, res.Data["submitted"])
	require.Equal(t, "turn", res.Data["accepted_as"])
	require.NotEmpty(t, res.RawBody)

	mu.Lock()
	require.Len(t, *reqs, 1)
	got := (*reqs)[0]
	mu.Unlock()
	require.Equal(t, http.MethodPut, got.Method)
	require.Equal(t, "/api/v1/sessions/sess-1/prompts/pid-1", got.Path)
	require.Equal(t, "Bearer test-token", got.AuthHeader)
	require.Equal(t, body, got.Body)
}

func TestUpstreamAdapterGetPromptsAndTurns(t *testing.T) {
	srv, reqs, mu := newAdapterTestServer(t)
	client, err := upstream.NewClient(srv.URL, staticTestToken("tok"))
	require.NoError(t, err)
	defer client.Close()
	adapter := NewUpstreamAdapter(client)

	res, err := adapter.GetPrompts(context.Background(), "sess-1")
	require.NoError(t, err)
	require.Equal(t, 0, res.Code)
	queued, ok := res.Data["queued"].([]any)
	require.True(t, ok)
	require.Len(t, queued, 1)
	require.Equal(t, "pid-1", queued[0].(map[string]any)["prompt_id"])

	turns, err := adapter.GetRecentTurns(context.Background(), "sess-1", "main", 20)
	require.NoError(t, err)
	require.Equal(t, 0, turns.Code)
	tlist, ok := turns.Data["turns"].([]any)
	require.True(t, ok)
	require.Len(t, tlist, 1)
	require.Equal(t, "t1", tlist[0].(map[string]any)["turn_id"])

	// Default page size when zero.
	_, err = adapter.GetRecentTurns(context.Background(), "sess-1", "main", 0)
	require.NoError(t, err)

	mu.Lock()
	require.Len(t, *reqs, 3)
	require.Equal(t, "/api/v1/sessions/sess-1/prompts", (*reqs)[0].Path)
	require.Equal(t, http.MethodGet, (*reqs)[0].Method)
	require.Equal(t, "/api/v1/sessions/sess-1/agents/main/turns", (*reqs)[1].Path)
	require.Equal(t, "page_size=20", (*reqs)[1].RawQuery)
	require.Equal(t, "page_size=20", (*reqs)[2].RawQuery)
	mu.Unlock()
}

func TestUpstreamAdapterAbortPrompt(t *testing.T) {
	srv, reqs, mu := newAdapterTestServer(t)
	client, err := upstream.NewClient(srv.URL, staticTestToken("tok"))
	require.NoError(t, err)
	defer client.Close()
	adapter := NewUpstreamAdapter(client)
	res, err := adapter.AbortPrompt(context.Background(), "sess-1", "pid-1")
	require.NoError(t, err)
	require.Equal(t, 0, res.Code)
	require.Equal(t, true, res.Data["aborted"])
	mu.Lock()
	require.Len(t, *reqs, 1)
	require.Equal(t, http.MethodPost, (*reqs)[0].Method)
	require.Equal(t, "/api/v1/sessions/sess-1/prompts/pid-1:abort", (*reqs)[0].Path)
	mu.Unlock()
}

func TestUpstreamAdapterParsesErrorEnvelopeAndStatus(t *testing.T) {
	srv, _, _ := newAdapterTestServer(t)
	client, err := upstream.NewClient(srv.URL, staticTestToken("tok"))
	require.NoError(t, err)
	defer client.Close()
	adapter := NewUpstreamAdapter(client)
	res, err := adapter.PutPrompt(context.Background(), "sess-1", "expired-1", []byte(`{"prompt_id":"expired-1"}`))
	require.NoError(t, err)
	require.Equal(t, http.StatusGone, res.HTTPStatus)
	require.Equal(t, 41003, res.Code)
	require.Equal(t, "file expired", res.Msg)
	// Envelope code/status must survive raw decoding for classification.
	var raw map[string]any
	require.NoError(t, json.Unmarshal(res.RawBody, &raw))
	require.Equal(t, float64(41003), raw["code"])
	d := classifyPutResult(res, nil)
	require.Equal(t, putKindFileExpired, d.kind)
}

func TestUpstreamAdapterPathEscapingAndNilClient(t *testing.T) {
	srv, reqs, mu := newAdapterTestServer(t)
	client, err := upstream.NewClient(srv.URL, staticTestToken("tok"))
	require.NoError(t, err)
	defer client.Close()
	adapter := NewUpstreamAdapter(client)
	_, err = adapter.PutPrompt(context.Background(), "sess 1", "pid/1", []byte(`{}`))
	require.NoError(t, err) // server 404s but envelope parses fine
	mu.Lock()
	require.Len(t, *reqs, 1)
	gotPath := (*reqs)[0].Path
	mu.Unlock()
	require.Contains(t, gotPath, "sess 1")
	require.Contains(t, gotPath, "pid/1")

	nilAdapter := NewUpstreamAdapter(nil)
	_, err = nilAdapter.PutPrompt(context.Background(), "s", "p", []byte(`{}`))
	require.Error(t, err)
}
