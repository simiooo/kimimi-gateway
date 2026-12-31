package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/internal/upstream"
)

type fakeModelAdminUpstream struct {
	mu           sync.Mutex
	calls        []string
	bodyBytes    map[string][]byte
	providerRev  int
	putCount     int
	existingFlow map[string]any
}

func (f *fakeModelAdminUpstream) Do(ctx context.Context, method, path string, body []byte, _ map[string]string) (*upstream.UpstreamResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, method+" "+path)
	if body != nil {
		if f.bodyBytes == nil {
			f.bodyBytes = map[string][]byte{}
		}
		f.bodyBytes[method+" "+path] = append([]byte(nil), body...)
	}
	rawEnvelope := func(status int, data any) (*upstream.UpstreamResponse, error) {
		raw, _ := json.Marshal(map[string]any{"code": 0, "msg": "ok", "data": data, "request_id": "up-rid"})
		return &upstream.UpstreamResponse{HTTPStatus: status, Code: 0, RawBody: raw, Data: mustJSONRaw(data)}, nil
	}
	switch {
	case method == http.MethodGet && strings.HasPrefix(path, "/providers/"):
		id := strings.TrimPrefix(strings.SplitN(path, "?", 2)[0], "/providers/")
		if id == "missing" {
			errRaw, _ := json.Marshal(map[string]any{"code": 40412, "msg": "provider missing does not exist", "data": nil})
			return &upstream.UpstreamResponse{HTTPStatus: 200, Code: 40412, Msg: "provider missing does not exist", Data: json.RawMessage("null"), RawBody: errRaw}, nil
		}
		return rawEnvelope(200, map[string]any{
			"id": id, "type": "openai", "has_api_key": true, "status": "connected",
			"api_key": fmt.Sprintf("sk-secret-%d", f.providerRev), "base_url": "https://api.example.com/v1",
		})
	case method == http.MethodGet && strings.HasPrefix(path, "/config"):
		return rawEnvelope(200, map[string]any{
			"models": map[string]any{
				"deepseek/deepseek-chat": map[string]any{"provider": "deepseek", "model": "deepseek-chat", "max_context_size": 65536},
				"p1/m1":                  map[string]any{"provider": "p1", "model": "m1", "max_context_size": 128000},
			},
			"default_model": fmt.Sprintf("p1/m%d", f.providerRev),
		})
	case method == http.MethodPut && strings.HasPrefix(path, "/providers/"):
		f.providerRev++
		f.putCount++
		return rawEnvelope(200, map[string]any{"provider": map[string]any{"id": "p1"}})
	case method == http.MethodDelete && strings.HasPrefix(path, "/providers/"):
		return &upstream.UpstreamResponse{HTTPStatus: 204}, nil
	case method == http.MethodPost && path == "/providers":
		errRaw, _ := json.Marshal(map[string]any{"code": 40921, "msg": "provider exists", "details": map[string]any{"reason": "PROVIDER_ALREADY_EXISTS"}})
		return &upstream.UpstreamResponse{HTTPStatus: 409, Code: 40921, Msg: "provider exists", RawBody: errRaw}, nil
	case method == http.MethodGet && strings.HasPrefix(path, "/oauth/login"):
		return rawEnvelope(200, f.existingFlow)
	case method == http.MethodPost && path == "/oauth/login":
		return rawEnvelope(200, map[string]any{
			"flow_id": "flow-new", "provider": "managed:kimi-code", "status": "pending",
			"verification_uri": "https://kimi.com/device", "verification_uri_complete": "https://kimi.com/device?code=ABC",
			"user_code": "ABC", "expires_in": 300, "interval": 5,
			"expires_at": time.Now().Add(5 * time.Minute).UTC().Format(time.RFC3339),
		})
	default:
		return rawEnvelope(200, map[string]any{"ok": true})
	}
}

func mustJSONRaw(v any) json.RawMessage {
	b, _ := json.Marshal(v)
	return b
}

func newModelAdminTestRouter(up modelAdminUpstreamDoer, principal tenancy.Principal, authed bool) http.Handler {
	return newModelAdminProxyRouter(modelAdminProxyConfig{
		userFromReq: func(r *http.Request) (tenancy.Principal, bool) { return principal, authed },
		upstream:    up,
		now:         func() time.Time { return time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC) },
	})
}

func doModelAdminReq(router http.Handler, method, path, body string) *httptest.ResponseRecorder {
	var reader *strings.Reader
	if body == "" {
		reader = strings.NewReader("")
	} else {
		reader = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, path, reader)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	return rec
}

func decodeRecMap(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	m := map[string]any{}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &m))
	return m
}

func TestModelAdminProxyRequiresAdmin(t *testing.T) {
	up := &fakeModelAdminUpstream{}
	memberRouter := newModelAdminTestRouter(up, tenancy.Principal{UserID: "u1", SystemRole: tenancy.SystemRoleMember}, true)
	rec := doModelAdminReq(memberRouter, http.MethodGet, "/api/v1/providers", "")
	require.Equal(t, http.StatusForbidden, rec.Code)
	m := decodeRecMap(t, rec)
	require.EqualValues(t, 42010, m["code"])
	require.Equal(t, "ADMIN_REQUIRED", m["details"].(map[string]any)["reason"])
	require.Empty(t, up.calls)

	// 非管理员 OAuth 退出与 config 写也全部拒绝。
	for _, c := range [][2]string{
		{http.MethodPost, "/api/v1/oauth/logout"},
		{http.MethodGet, "/api/v1/oauth/usage"},
		{http.MethodGet, "/api/v1/oauth/userinfo"},
		{http.MethodPost, "/api/v1/config"},
		{http.MethodPut, "/api/v1/providers/p1"},
	} {
		rec := doModelAdminReq(memberRouter, c[0], c[1], `{}`)
		require.Equal(t, http.StatusForbidden, rec.Code, c[1])
	}
	require.Empty(t, up.calls)

	unauthRouter := newModelAdminTestRouter(up, tenancy.Principal{}, false)
	rec = doModelAdminReq(unauthRouter, http.MethodGet, "/api/v1/providers", "")
	require.Equal(t, http.StatusUnauthorized, rec.Code)
}

func TestModelAdminProxyWhitelistQueryAndActionSafety(t *testing.T) {
	up := &fakeModelAdminUpstream{}
	admin := tenancy.Principal{UserID: "admin", SystemRole: tenancy.SystemRoleAdmin}
	router := newModelAdminTestRouter(up, admin, true)

	// 未知集合 action 拒绝且不转发。
	rec := doModelAdminReq(router, http.MethodPost, "/api/v1/providers:evil_action", `{}`)
	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.Empty(t, up.calls)

	// 白名单内 action 原样转发 body。
	rec = doModelAdminReq(router, http.MethodPost, "/api/v1/providers:import_catalog", `{"catalog_id":"deepseek","api_key":"k"}`)
	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, up.calls, "POST /providers:import_catalog")
	require.JSONEq(t, `{"catalog_id":"deepseek","api_key":"k"}`, string(up.bodyBytes["POST /providers:import_catalog"]))

	// 单供应商 refresh 与非 refresh tail 拦截。
	rec = doModelAdminReq(router, http.MethodPost, "/api/v1/providers/deepseek:refresh", "")
	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, up.calls, "POST /providers/deepseek:refresh")
	up.calls = nil
	rec = doModelAdminReq(router, http.MethodPost, "/api/v1/providers/deepseek:delete", `{}`)
	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.Empty(t, up.calls)

	// 非 JSON 对象 body 与坏 JSON 拒绝且不转发。
	up.calls = nil
	rec = doModelAdminReq(router, http.MethodPut, "/api/v1/providers/p1", `[1,2]`)
	require.Equal(t, http.StatusBadRequest, rec.Code)
	rec = doModelAdminReq(router, http.MethodPost, "/api/v1/providers", `{broken`)
	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.Empty(t, up.calls)

	// set_default 通过 query 传 model alias，内部编码为上游路径并转义斜杠。
	rec = doModelAdminReq(router, http.MethodPost, "/api/v1/models:set_default?model=p1%2Fm1", `{}`)
	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, up.calls, "POST /models/p1%2Fm1:set_default")

	// 上游以 HTTP 200 包业务码 40412 时也应透传为 404 + 原业务码而非 502。
	rec = doModelAdminReq(router, http.MethodGet, "/api/v1/providers/missing", "")
	require.Equal(t, http.StatusNotFound, rec.Code)
	require.Contains(t, rec.Body.String(), `"code":40412`)

	// 上游业务错误包络原样透传（保留 code/msg/details）。
	rec = doModelAdminReq(router, http.MethodPost, "/api/v1/providers", `{"id":"dup"}`)
	require.Equal(t, http.StatusConflict, rec.Code)
	require.Contains(t, rec.Body.String(), `"code":40921`)
	require.Contains(t, rec.Body.String(), "PROVIDER_ALREADY_EXISTS")
}

func TestModelAdminProxyProviderDetailStripsKeyAndCasConcurrency(t *testing.T) {
	up := &fakeModelAdminUpstream{}
	admin := tenancy.Principal{UserID: "admin", SystemRole: tenancy.SystemRoleAdmin}
	router := newModelAdminTestRouter(up, admin, true)

	rec := doModelAdminReq(router, http.MethodGet, "/api/v1/providers/p1", "")
	require.Equal(t, http.StatusOK, rec.Code)
	body := decodeRecMap(t, rec)
	data := body["data"].(map[string]any)
	rev := data["rev"].(string)
	require.NotEmpty(t, rev)
	require.NotContains(t, rec.Body.String(), "sk-secret", "代理绝不向客户端回传 api_key 明文")
	require.Equal(t, `"`+rev+`"`, rec.Header().Get("ETag"))

	// 10 个管理员同时携带同一 base rev 提交 PUT，进程锁+revision 校验保证恰好 1 个成功、9 个 409。
	var wg sync.WaitGroup
	results := make([]int, 10)
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			req := httptest.NewRequest(http.MethodPut, "/api/v1/providers/p1", bytes.NewBufferString(`{"type":"openai","models":[{"model":"m1","max_context_size":1024}]}`))
			req.Header.Set("If-Match", rev)
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)
			results[idx] = rec.Code
		}(i)
	}
	wg.Wait()
	okCount, conflictCount := 0, 0
	for _, code := range results {
		if code == http.StatusOK {
			okCount++
		} else if code == http.StatusConflict {
			conflictCount++
		}
	}
	require.Equal(t, 1, okCount)
	require.Equal(t, 9, conflictCount)
	require.Equal(t, 1, up.putCount)
}

func TestModelAdminProxyOAuthLoginDeduplicatesPendingFlow(t *testing.T) {
	up := &fakeModelAdminUpstream{}
	admin := tenancy.Principal{UserID: "admin", SystemRole: tenancy.SystemRoleAdmin}
	// 未过期 pending 流程：并发第二个管理员 POST 直接拿到同一 flow_id，不顶掉浏览器授权页。
	up.existingFlow = map[string]any{
		"flow_id": "flow-existing", "provider": "managed:kimi-code", "status": "pending",
		"verification_uri": "https://kimi.com/device", "verification_uri_complete": "https://kimi.com/device?user_code=XYZ",
		"user_code": "XYZ", "expires_in": 300, "interval": 5,
		"expires_at": "2026-12-31T12:05:00Z",
	}
	router := newModelAdminTestRouter(up, admin, true)
	rec := doModelAdminReq(router, http.MethodPost, "/api/v1/oauth/login", `{"provider":"managed:kimi-code"}`)
	require.Equal(t, http.StatusOK, rec.Code)
	m := decodeRecMap(t, rec)
	require.Equal(t, "flow-existing", m["data"].(map[string]any)["flow_id"])
	require.NotContains(t, up.calls, "POST /oauth/login")

	// force:true 显式重启，且不把自定义 force 字段发给上游（Zod 虽剥离，这里显式保证）。
	rec = doModelAdminReq(router, http.MethodPost, "/api/v1/oauth/login", `{"provider":"managed:kimi-code","force":true}`)
	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, up.calls, "POST /oauth/login")
	require.NotContains(t, string(up.bodyBytes["POST /oauth/login"]), "force")

	// 已过期的 pending 流程不拦截，允许重新发起。
	up.existingFlow["expires_at"] = "2026-12-31T11:00:00Z"
	up.calls = nil
	rec = doModelAdminReq(router, http.MethodPost, "/api/v1/oauth/login", `{}`)
	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, up.calls, "POST /oauth/login")
}
