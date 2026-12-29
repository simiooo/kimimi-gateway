package interactions

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/simiooo/kimimi-gateway/internal/locks"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/protocol"
)

type stubACL struct {
	dec tenancy.Decision
}

func (s stubACL) Resolve(ctx context.Context, p tenancy.Principal, ref tenancy.ResourceRef) (tenancy.Decision, error) {
	if p.IsAdmin() {
		return tenancy.Decision{CanRead: true, CanWrite: true, CanManageACL: true}, nil
	}
	return s.dec, nil
}

type fakeUpstream struct {
	mu          sync.Mutex
	postCalls   int
	lastBody    []byte
	lastPath    string
	lastMethod  string
	mode        string // "ok", "neterr_once", "40902", "expired"
	pendingList []map[string]any
}

func (f *fakeUpstream) do(ctx context.Context, method, path string, body []byte, extra map[string]string) (*HTTPUpstreamResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastMethod = method
	f.lastPath = path
	if method == http.MethodGet {
		b, _ := json.Marshal(map[string]any{"items": f.pendingList})
		return &HTTPUpstreamResult{HTTPStatus: 200, Code: 0, Data: b}, nil
	}
	f.postCalls++
	f.lastBody = append([]byte(nil), body...)
	switch f.mode {
	case "neterr_once":
		f.mode = "ok"
		return nil, errors.New("simulated connection reset")
	case "40902":
		return &HTTPUpstreamResult{HTTPStatus: 409, Code: 40902, Msg: "interaction already ended"}, nil
	case "expired":
		return &HTTPUpstreamResult{HTTPStatus: 410, Code: 41001, Msg: "approval expired"}, nil
	default:
		var req map[string]any
		_ = json.Unmarshal(body, &req)
		out := "approved"
		if req["kind"] == "question" {
			if req["dismissed"] == true {
				out = "dismissed"
			} else {
				out = "answered"
			}
		} else if d, ok := req["decision"].(string); ok {
			out = d
		}
		f.pendingList = nil
		data, _ := json.Marshal(map[string]any{"outcome": out, "ended_at": time.Now().UTC().Format(time.RFC3339)})
		return &HTTPUpstreamResult{HTTPStatus: 200, Code: 0, Data: data}, nil
	}
}

func setup(t *testing.T, up *fakeUpstream, dec tenancy.Decision) (http.Handler, *locks.Manager) {
	t.Helper()
	lm := locks.NewManager()
	t.Cleanup(lm.Close)
	svc, err := NewService(Config{
		Locks:    lm,
		Doer:     up.do,
		Resolver: stubACL{dec: dec},
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	h := NewHandler(svc, func(r *http.Request) (tenancy.Principal, bool) {
		if r.Header.Get("X-No-Auth") == "1" {
			return tenancy.Principal{}, false
		}
		uid := r.Header.Get("X-User")
		if uid == "" {
			uid = "u1"
		}
		role := tenancy.SystemRoleMember
		if r.Header.Get("X-Admin") == "1" {
			role = tenancy.SystemRoleAdmin
		}
		return tenancy.Principal{UserID: uid, SystemRole: role}, true
	})
	return h, lm
}

func doReq(h http.Handler, method, path string, body string, hdr map[string]string) (*httptest.ResponseRecorder, map[string]any) {
	req := httptest.NewRequest(method, path, bytes.NewBufferString(body))
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var m map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &m)
	return rec, m
}

func TestApprovalConcurrentSameDecisionSingleUpstreamCall(t *testing.T) {
	up := &fakeUpstream{mode: "ok"}
	h, _ := setup(t, up, tenancy.Decision{CanRead: true, CanWrite: true})

	const n = 12
	var wg sync.WaitGroup
	codes := make([]int, n)
	envCodes := make([]int, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			rec, m := doReq(h, "POST", "/api/v1/sessions/s1/interactions/ia-1",
				`{"kind":"approval","decision":"approved","scope":"session","gateway_internal":"should_strip"}`, nil)
			codes[i] = rec.Code
			envCodes[i] = int(m["code"].(float64))
		}(i)
	}
	wg.Wait()
	if up.postCalls != 1 {
		t.Fatalf("expected exactly 1 upstream POST, got %d", up.postCalls)
	}
	for i := 0; i < n; i++ {
		if codes[i] != 200 || envCodes[i] != 0 {
			t.Fatalf("req %d got http=%d code=%d", i, codes[i], envCodes[i])
		}
	}
	var bodyMap map[string]any
	_ = json.Unmarshal(up.lastBody, &bodyMap)
	if _, ok := bodyMap["gateway_internal"]; ok {
		t.Fatalf("private field leaked upstream: %s", string(up.lastBody))
	}
	up.mu.Lock()
	if up.lastPath != "/sessions/s1/interactions/ia-1" || up.lastMethod != http.MethodPost {
		t.Fatalf("unexpected upstream target %s %s", up.lastMethod, up.lastPath)
	}
	up.mu.Unlock()

	// Same decision replay after success -> 200 without upstream call.
	rec, m := doReq(h, "POST", "/api/v1/sessions/s1/interactions/ia-1", `{"kind":"approval","decision":"approved"}`, nil)
	if rec.Code != 200 || int(m["code"].(float64)) != 0 {
		t.Fatalf("idempotent same decision failed: %d %v", rec.Code, m)
	}
	if up.postCalls != 1 {
		t.Fatalf("idempotent replay hit upstream: calls=%d", up.postCalls)
	}

	// Different decision -> 409 42006 with decided_by/outcome.
	rec, m = doReq(h, "POST", "/api/v1/sessions/s1/interactions/ia-1", `{"kind":"approval","decision":"rejected"}`, map[string]string{"X-User": "u2"})
	if rec.Code != 409 || int(m["code"].(float64)) != protocol.CodeInteractionAlreadyDecided {
		t.Fatalf("expected 409 42006, got %d %v", rec.Code, m)
	}
	det, _ := m["details"].(map[string]any)
	if det["outcome"] != "approved" {
		t.Fatalf("expected details.outcome=approved, got %v", det)
	}
	if up.postCalls != 1 {
		t.Fatalf("conflicting decision called upstream")
	}
}

func TestQuestionValidationAndDismissed(t *testing.T) {
	up := &fakeUpstream{mode: "ok"}
	h, _ := setup(t, up, tenancy.Decision{CanRead: true, CanWrite: true})
	base := "/api/v1/sessions/s1/interactions/iq-1"
	for _, bad := range []string{
		`{"kind":"question"}`,
		`{"kind":"question","dismissed":true,"answers":{"q1":"a"}}`,
		`{"kind":"bogus","decision":"approved"}`,
		`{"kind":"approval","decision":"maybe"}`,
	} {
		rec, m := doReq(h, "POST", base, bad, nil)
		if rec.Code != 400 || int(m["code"].(float64)) != protocol.CodeValidationFailed {
			t.Fatalf("bad body %s -> %d %v", bad, rec.Code, m)
		}
	}
	rec, m := doReq(h, "POST", base, `{"kind":"question","dismissed":true}`, nil)
	if rec.Code != 200 || m["data"].(map[string]any)["outcome"] != "dismissed" {
		t.Fatalf("dismiss failed: %d %v", rec.Code, m)
	}
}

func TestAmbiguousFailureVerifiesBeforeRetry(t *testing.T) {
	t.Run("still_pending_allows_retry", func(t *testing.T) {
		up := &fakeUpstream{mode: "neterr_once", pendingList: []map[string]any{{"interaction_id": "i1"}}}
		h, _ := setup(t, up, tenancy.Decision{CanRead: true, CanWrite: true})
		p := "/api/v1/sessions/s1/interactions/i1"
		rec, _ := doReq(h, "POST", p, `{"kind":"approval","decision":"approved"}`, nil)
		if rec.Code == 200 {
			t.Fatalf("expected non-200 on ambiguous network failure")
		}
		// VerifyFn runs during retry: interaction still pending -> retry allowed -> succeeds.
		deadline := time.Now().Add(3 * time.Second)
		for {
			rec, m := doReq(h, "POST", p, `{"kind":"approval","decision":"approved"}`, nil)
			if rec.Code == 200 {
				if m["data"].(map[string]any)["outcome"] != "approved" {
					t.Fatalf("unexpected outcome: %v", m)
				}
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("retry never converged: last=%d body=%v", rec.Code, m)
			}
			time.Sleep(25 * time.Millisecond)
		}
		up.mu.Lock()
		calls := up.postCalls
		up.mu.Unlock()
		if calls != 2 {
			t.Fatalf("expected 2 upstream POSTs (1 failed + 1 retry), got %d", calls)
		}
	})

	t.Run("already_consumed_converges_without_repost", func(t *testing.T) {
		up := &fakeUpstream{mode: "neterr_once", pendingList: nil} // already absent upstream
		h, _ := setup(t, up, tenancy.Decision{CanRead: true, CanWrite: true})
		p := "/api/v1/sessions/s1/interactions/i2"
		rec, _ := doReq(h, "POST", p, `{"kind":"approval","decision":"approved"}`, nil)
		if rec.Code == 200 {
			t.Fatalf("expected first attempt non-200")
		}
		rec, m := doReq(h, "POST", p, `{"kind":"approval","decision":"approved"}`, nil)
		if rec.Code != 200 {
			t.Fatalf("expected convergence 200, got %d %v", rec.Code, m)
		}
		up.mu.Lock()
		calls := up.postCalls
		up.mu.Unlock()
		if calls != 1 {
			t.Fatalf("blind replay occurred: post calls=%d", calls)
		}
	})
}

func TestTerminalUpstreamCodesAndPermissions(t *testing.T) {
	up := &fakeUpstream{mode: "40902"}
	h, _ := setup(t, up, tenancy.Decision{CanRead: true, CanWrite: true})
	rec, m := doReq(h, "POST", "/api/v1/sessions/s1/interactions/ia-9", `{"kind":"approval","decision":"approved"}`, nil)
	if rec.Code != 409 || int(m["code"].(float64)) != 40902 {
		t.Fatalf("expected upstream 40902 pass-through, got %d %v", rec.Code, m)
	}

	up2 := &fakeUpstream{mode: "expired"}
	h2, _ := setup(t, up2, tenancy.Decision{CanRead: true, CanWrite: true})
	rec, m = doReq(h2, "POST", "/api/v1/sessions/s1/interactions/ia-10", `{"kind":"approval","decision":"approved"}`, nil)
	if rec.Code != http.StatusGone || int(m["code"].(float64)) != 41001 {
		t.Fatalf("expected expired 41001, got %d %v", rec.Code, m)
	}

	// Viewer: GET allowed, POST forbidden 42010.
	up3 := &fakeUpstream{mode: "ok", pendingList: []map[string]any{{"interaction_id": "x"}}}
	hv, _ := setup(t, up3, tenancy.Decision{CanRead: true, CanWrite: false})
	rec, _ = doReq(hv, "GET", "/api/v1/sessions/s1/interactions", "", nil)
	if rec.Code != 200 {
		t.Fatalf("viewer list failed: %d", rec.Code)
	}
	rec, m = doReq(hv, "POST", "/api/v1/sessions/s1/interactions/x", `{"kind":"approval","decision":"approved"}`, nil)
	if rec.Code != 403 || int(m["code"].(float64)) != protocol.CodeTenantForbidden {
		t.Fatalf("viewer post should be 403 42010, got %d %v", rec.Code, m)
	}
	// Unauthenticated.
	rec, m = doReq(hv, "POST", "/api/v1/sessions/s1/interactions/x", `{"kind":"approval","decision":"approved"}`, map[string]string{"X-No-Auth": "1"})
	if rec.Code != 401 || int(m["code"].(float64)) != 40101 {
		t.Fatalf("expected 40101, got %d %v", rec.Code, m)
	}
}

func TestTimeoutNeverAutoApproves(t *testing.T) {
	// Doer blocks until ctx deadline (simulating upstream hang).
	lm := locks.NewManager()
	defer lm.Close()
	var calls atomic.Int32
	upDoer := HTTPDoerFunc(func(ctx context.Context, method, path string, body []byte, extra map[string]string) (*HTTPUpstreamResult, error) {
		if method == http.MethodGet {
			b, _ := json.Marshal(map[string]any{"items": []map[string]any{{"interaction_id": "slow1"}}})
			return &HTTPUpstreamResult{HTTPStatus: 200, Code: 0, Data: b}, nil
		}
		calls.Add(1)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	svc, err := NewService(Config{Locks: lm, Doer: upDoer, Resolver: stubACL{dec: tenancy.Decision{CanWrite: true, CanRead: true}}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	_, err = svc.Respond(ctx, tenancy.Principal{UserID: "u1"}, "s1", "slow1", []byte(`{"kind":"approval","decision":"approved"}`))
	if err == nil {
		t.Fatalf("expected timeout error, never auto-approved")
	}
	if calls.Load() != 1 {
		t.Fatalf("expected 1 upstream attempt, got %d", calls.Load())
	}
}
