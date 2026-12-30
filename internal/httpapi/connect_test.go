package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestConnectLandingPagePublicSelfContainedNoAuth(t *testing.T) {
	fake := fakeUpstreamServer(t)
	cfg := newTestConfig(t, fake.URL)
	app, err := NewApp(context.Background(), cfg)
	if err != nil {
		t.Fatalf("NewApp: %v", err)
	}
	t.Cleanup(func() { _ = app.Close() })

	req := httptest.NewRequest(http.MethodGet, "/connect?b=SECRET1234&i=SECRET9999", nil)
	rec := httptest.NewRecorder()
	app.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("GET /connect status = %d, want 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "text/html; charset=utf-8" {
		t.Fatalf("Content-Type = %q", ct)
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", cc)
	}
	body := rec.Body.String()
	if strings.Contains(body, "SECRET1234") || strings.Contains(body, "SECRET9999") {
		t.Fatal("/connect must not echo or depend on query parameters")
	}
	for _, want := range []string{
		"location.hash",
		"URLSearchParams",
		"hp.get('b')",
		"hp.get('i')",
		"location.search",
		"location.origin",
		"encodeURIComponent",
		"kimiapp://bootstrap",
		"kimiapp://invite",
		"navigator.language",
		"navigator.clipboard",
		"execCommand('copy')",
		"createElement('textarea')",
		"textContent",
		"prefers-color-scheme: dark",
		"初始化这台电脑",
		"Set up this device",
		"接受配对邀请",
		"Accept pairing invite",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("/connect body missing %q", want)
		}
	}
	lower := strings.ToLower(body)
	for _, forbidden := range []string{
		"innerhtml",
		"https://",
		"http://",
		"<script src",
		"<link",
		"<img",
		"@import",
	} {
		if strings.Contains(lower, forbidden) {
			t.Fatalf("/connect body must not contain %q", forbidden)
		}
	}
}
