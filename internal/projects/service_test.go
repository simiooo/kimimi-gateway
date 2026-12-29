package projects

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/internal/upstream"
)

type fakeGateway struct {
	calls []string
	resp  func(method, path string, body []byte) *upstream.UpstreamResponse
	err   error
}

func (f *fakeGateway) Do(_ context.Context, method, path string, body []byte, _ map[string]string) (*upstream.UpstreamResponse, error) {
	f.calls = append(f.calls, method+" "+path)
	if f.err != nil {
		return nil, f.err
	}
	return f.resp(method, path, body), nil
}

func TestNewServiceConfigValidation(t *testing.T) {
	_, err := NewService(Config{})
	require.Error(t, err)

	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{Driver: "sqlite", DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	require.NoError(t, store.RunMigrations(ctx, st))
	acl := store.NewSQLACLStore(st.Bun())
	resolver, err := tenancy.NewResolver(acl, tenancy.PolicyConfig{})
	require.NoError(t, err)

	_, err = NewService(Config{DB: st.Bun()})
	require.Error(t, err)
	_, err = NewService(Config{DB: st.Bun(), ACLResolver: resolver})
	require.Error(t, err)

	gw := &fakeGateway{resp: func(method, path string, body []byte) *upstream.UpstreamResponse {
		return &upstream.UpstreamResponse{HTTPStatus: 200, Code: 0, Data: json.RawMessage(`{"items":[]}`)}
	}}
	svc, err := NewService(Config{
		DB:          st.Bun(),
		ACL:         acl,
		ACLResolver: resolver,
		Upstream:    gw,
	})
	require.NoError(t, err)
	require.NotNil(t, svc.logger)
	require.NotNil(t, svc.clock)
	require.NotNil(t, svc.idem)
	require.NotNil(t, svc.metadata)

	list, err := svc.ListProjects(ctx, adminPrincipal("admin"), ListOptions{})
	require.NoError(t, err)
	require.Empty(t, list)
	require.Equal(t, []string{"GET /api/v1/workspaces"}, gw.calls)
}

func TestClientGatewayAdapterImplementsInterface(t *testing.T) {
	var _ UpstreamGateway = (*ClientGateway)(nil)
	var _ UpstreamGateway = (*upstream.Client)(nil)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/api/v1/workspaces", r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"code":0,"msg":"ok","data":{"items":[]},"request_id":"r1"}`))
	}))
	defer srv.Close()
	client, err := upstream.NewClient(srv.URL, staticToken("tok"))
	require.NoError(t, err)
	defer client.Close()

	adapter := &ClientGateway{Client: client}
	resp, err := adapter.Do(context.Background(), http.MethodGet, "/api/v1/workspaces", nil, nil)
	require.NoError(t, err)
	require.Equal(t, 200, resp.HTTPStatus)
	require.Equal(t, 0, resp.Code)
}
