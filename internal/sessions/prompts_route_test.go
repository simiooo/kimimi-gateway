package sessions

import (
	"context"
	"net/http"
	"testing"

	"github.com/simiooo/kimimi-gateway/internal/upstream"
	"github.com/stretchr/testify/require"
)

func TestListPromptsRouteProxiesUpstream(t *testing.T) {
	env := newTestEnv(t, nil)
	env.fake.setHandler(func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error) {
		require.Equal(t, http.MethodGet, method)
		require.Equal(t, "/sessions/s1/prompts", path)
		return okResp(map[string]any{
			"active": nil,
			"queued": []map[string]any{{"prompt_id": "p1"}},
		}), nil
	})
	rec, body := env.request(http.MethodGet, "/api/v1/sessions/s1/prompts", "admin", nil)
	require.Equalf(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, 0, body.Code)
	require.NotNil(t, env.fake.find(http.MethodGet, "/sessions/s1/prompts"))
}
