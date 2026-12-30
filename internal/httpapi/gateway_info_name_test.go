package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/simiooo/kimimi-gateway/internal/instancename"
)

func TestGatewayInfoInstanceName(t *testing.T) {
	fake := fakeUpstreamServer(t)
	cfg := newTestConfig(t, fake.URL)
	app, err := NewApp(context.Background(), cfg)
	if err != nil {
		t.Fatalf("NewApp: %v", err)
	}
	t.Cleanup(func() { _ = app.Close() })
	srv := httptest.NewServer(app.Handler())
	t.Cleanup(srv.Close)

	st, body, env := doRequest(t, http.MethodGet, srv.URL+"/api/v1/gateway/info", "", nil, nil)
	if st != http.StatusOK {
		t.Fatalf("gateway/info status=%d body=%s", st, string(body))
	}
	got, _ := env.Data["instance_name"].(string)
	want := instancename.DisplayName(app.InstanceID())
	if got == "" || got != want {
		t.Fatalf("instance_name=%q, want %q (body=%s)", got, want, string(body))
	}

	adminToken := bootstrapAdmin(t, srv.URL, cfg.Server.DataDir)
	st, body, env = doRequest(t, http.MethodGet, srv.URL+"/api/v1/meta", adminToken, nil, nil)
	if st != http.StatusOK {
		t.Fatalf("meta status=%d body=%s", st, string(body))
	}
	var raw struct {
		Data map[string]any `json:"data"`
	}
	if err := json.Unmarshal(body, &raw); err != nil {
		t.Fatalf("meta decode: %v body=%s", err, string(body))
	}
	if got, _ := raw.Data["instance_name"].(string); got != want {
		t.Fatalf("meta instance_name=%q, want %q (body=%s)", got, want, string(body))
	}
}
