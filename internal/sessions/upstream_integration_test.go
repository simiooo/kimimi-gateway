package sessions

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/simiooo/kimimi-gateway/internal/locks"
	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/internal/upstream"
)

type integrationToken string

func (t integrationToken) Token() (string, error) { return string(t), nil }

func TestRealUpstreamClientIntegration(t *testing.T) {
	var gotAuth, gotMethod, gotPath string
	var gotBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotMethod = r.Method
		gotPath = r.URL.Path
		if strings.HasSuffix(r.URL.Path, ":compact") {
			var m map[string]any
			_ = json.NewDecoder(r.Body).Decode(&m)
			gotBody = m
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"code":0,"msg":"ok","data":{"accepted_as":"compact","prompt_id":"p1"},"request_id":"up-1"}`))
			return
		}
		if r.URL.Path == "/api/v1/sessions/src" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"code":0,"msg":"ok","data":{"id":"src","workspace_id":"ws1","title":"Src"},"request_id":"up-2"}`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"code":40401,"msg":"not found","request_id":"up-3"}`))
	}))
	defer srv.Close()

	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{Driver: "sqlite", DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	require.NoError(t, store.RunMigrations(ctx, st))
	acl := store.NewSQLACLStore(st.Bun())
	resolver, err := tenancy.NewResolver(acl, tenancy.PolicyConfig{UnclaimedPolicy: "admin_only"})
	require.NoError(t, err)
	require.NoError(t, acl.SetProjectMember(ctx, "ws1", "alice", tenancy.RoleEditor, 1))
	require.NoError(t, acl.UpsertSessionACL(ctx, "s1", "ws1", "inherited", 1))

	client, err := upstream.NewClient(srv.URL, integrationToken("tok-real"))
	require.NoError(t, err)
	lm := locks.NewManager()
	t.Cleanup(lm.Close)
	svc, err := NewService(Config{
		Upstream: client,
		Resolver: resolver,
		DB:       st.Bun(),
		ACLStore: acl,
		Locks:    lm,
	})
	require.NoError(t, err)
	t.Cleanup(svc.Close)
	handler := NewHandler(svc, WithUserFromRequest(func(r *http.Request) (tenancy.Principal, bool) {
		return tenancy.Principal{UserID: r.Header.Get("X-Test-User"), SystemRole: tenancy.SystemRoleMember}, true
	}))

	// Compact through real upstream.Client.
	req := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/s1:compact", strings.NewReader(`{"prompt_id":"p1"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Test-User", "alice")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	require.Equal(t, "Bearer tok-real", gotAuth)
	require.Equal(t, http.MethodPost, gotMethod)
	require.Equal(t, "/api/v1/sessions/s1:compact", gotPath)
	require.Equal(t, "p1", gotBody["prompt_id"])
	var env envelopeBody
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &env))
	require.Equal(t, 0, env.Code)
	cd := mustDecode[CompactData](t, env.Data)
	require.Equal(t, "compact", cd.AcceptedAs)
	require.Equal(t, "p1", cd.PromptID)

	// GET session through real upstream.Client (token header and path resolution).
	req = httptest.NewRequest(http.MethodGet, "/api/v1/sessions/src", nil)
	req.Header.Set("X-Test-User", "alice")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	require.Equalf(t, 200, rec.Code, rec.Body.String())
	require.Equal(t, "/api/v1/sessions/src", gotPath)
	require.Equal(t, "Bearer tok-real", gotAuth)
	var env2 envelopeBody
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &env2))
	require.Equal(t, 0, env2.Code)
}
