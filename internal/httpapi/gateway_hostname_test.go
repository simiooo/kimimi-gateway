package httpapi

import (
	"context"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

func TestGatewayInfoAndMetaExposeHostname(t *testing.T) {
	fake := fakeUpstreamServer(t)
	cfg := newTestConfig(t, fake.URL)
	app, err := NewApp(context.Background(), cfg)
	if err != nil {
		t.Fatalf("NewApp: %v", err)
	}
	t.Cleanup(func() { _ = app.Close() })
	srv := httptest.NewServer(app.Handler())
	t.Cleanup(srv.Close)
	expected := strings.TrimSpace(os.Getenv("COMPUTERNAME"))
	if host, err := os.Hostname(); err == nil && strings.TrimSpace(host) != "" {
		expected = strings.TrimSpace(host)
	}

	st, _, env := doRequest(t, "GET", srv.URL+"/api/v1/gateway/info", "", nil, nil)
	if st != 200 {
		t.Fatalf("gateway/info status=%d", st)
	}
	got, _ := env.Data["hostname"].(string)
	if got != expected {
		t.Fatalf("gateway/info hostname=%q, want %q", got, expected)
	}
	if got == "" {
		t.Fatalf("hostname should be non-empty on test host")
	}
}
