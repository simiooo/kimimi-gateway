package sessions

import (
	"context"
	"net/http"
	"testing"

	"github.com/simiooo/kimimi-gateway/internal/upstream"
	"github.com/stretchr/testify/require"
)

func TestSessionMediaRouteStreamsBytesAndForwardsRange(t *testing.T) {
	env := newTestEnv(t, nil)
	jpeg := []byte{0xff, 0xd8, 0xff, 0xe0, 1, 2, 3, 4}
	env.fake.setHandler(func(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error) {
		require.Equal(t, http.MethodGet, method)
		require.Equal(t, "/sessions/s1/media/f_abc", path)
		hdr := http.Header{}
		hdr.Set("Content-Type", "image/jpeg")
		hdr.Set("Content-Length", "8")
		hdr.Set("ETag", "\"etag-1\"")
		return &upstream.UpstreamResponse{
			HTTPStatus: http.StatusOK,
			RawBody:    jpeg,
			Header:     hdr,
		}, nil
	})

	rec, _ := env.request(http.MethodGet, "/api/v1/sessions/s1/media/f_abc", "admin", nil)
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, "image/jpeg", rec.Header().Get("Content-Type"))
	require.Equal(t, "\"etag-1\"", rec.Header().Get("ETag"))
	require.Equal(t, jpeg, rec.Body.Bytes())

	// HEAD 返回相同响应头且无响应体。
	recHead, _ := env.request(http.MethodHead, "/api/v1/sessions/s1/media/f_abc", "admin", nil)
	require.Equal(t, http.StatusOK, recHead.Code)
	require.Equal(t, "image/jpeg", recHead.Header().Get("Content-Type"))
	require.Equal(t, 0, recHead.Body.Len())

	// 未登录拒绝。
	recAnon, _ := env.request(http.MethodGet, "/api/v1/sessions/s1/media/f_abc", "", nil)
	require.Equal(t, http.StatusUnauthorized, recAnon.Code)
}
