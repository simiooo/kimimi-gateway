package httpapi

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/simiooo/kimimi-gateway/internal/auth"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/internal/upstream"
	"github.com/simiooo/kimimi-gateway/protocol"
)

const maxModelAdminBodyBytes = 4 << 20

type modelAdminUpstreamDoer interface {
	Do(ctx context.Context, method, path string, body []byte, extraHeaders map[string]string) (*upstream.UpstreamResponse, error)
}

type modelAdminProxyConfig struct {
	userFromReq func(r *http.Request) (tenancy.Principal, bool)
	upstream    modelAdminUpstreamDoer
	now         func() time.Time
}

var modelAdminCollectionActions = map[string]bool{
	"import_catalog":  true,
	"import_registry": true,
	"refresh":         true,
	"refresh_oauth":   true,
	"fetch_models":    true,
}

type modelAdminProxyHandler struct {
	cfg modelAdminProxyConfig
	mu  sync.Mutex
}

func newModelAdminProxyRouter(cfg modelAdminProxyConfig) chi.Router {
	if cfg.now == nil {
		cfg.now = time.Now
	}
	h := &modelAdminProxyHandler{cfg: cfg}
	r := chi.NewRouter()
	r.Route("/api/v1", func(r chi.Router) {
		r.Group(func(r chi.Router) {
			r.Use(h.requireAdmin)
			r.Get("/providers", h.handleListProviders)
			r.Post("/providers", h.guardedMutate(h.handleProviderCreate))
			r.Get("/providers/{provider_id}", h.handleGetProvider)
			r.Put("/providers/{provider_id}", h.guardedMutate(h.handleProviderReplace))
			r.Delete("/providers/{provider_id}", h.guardedMutate(h.handleProviderDelete))
			r.Post("/providers:{action}", h.guardedMutate(h.handleCollectionAction))
			r.Post("/providers/{tail}", h.guardedMutate(h.handleProviderTailAction))
			r.Delete("/provider_registries/{registry_id}", h.guardedMutate(h.handleDeleteRegistry))
			r.Post("/models:set_default", h.guardedMutate(h.handleSetDefaultModel))

			r.Get("/config", h.handleGetConfig)
			r.Post("/config", h.guardedMutate(h.handlePostConfig))

			r.Get("/catalog/providers", h.handleGetCatalogList)
			r.Get("/catalog/providers/{catalog_id}", h.handleGetCatalogItem)

			r.Post("/oauth/login", h.guardedMutate(h.handleOAuthLoginStart))
			r.Get("/oauth/login", h.handleOAuthLoginGet)
			r.Delete("/oauth/login", h.guardedMutate(h.handleOAuthLoginCancel))
			r.Post("/oauth/logout", h.guardedMutate(h.handleOAuthLogout))
			r.Get("/oauth/usage", h.handleOAuthGet)
			r.Get("/oauth/userinfo", h.handleOAuthGet)
			r.Get("/oauth/workspaces", h.handleOAuthGet)
			r.Post("/oauth/workspaces/switch", h.guardedMutate(h.handleOAuthPost))
			r.Get("/oauth/region", h.handleOAuthGet)
			r.Get("/oauth/quota-reset-cards", h.handleOAuthGet)
			r.Get("/oauth/quota-reset-cards/{card_id}/eligibility", h.handleOAuthGet)
			r.Post("/oauth/quota-reset-cards/{card_id}/use", h.guardedMutate(h.handleOAuthPost))
		})
	})
	return r
}

func (h *modelAdminProxyHandler) requireAdmin(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var p tenancy.Principal
		ok := false
		if h.cfg.userFromReq != nil {
			p, ok = h.cfg.userFromReq(r)
		} else {
			p, ok = auth.UserFromContext(r.Context())
		}
		if !ok || strings.TrimSpace(p.UserID) == "" {
			writeEnvelope(w, r, http.StatusUnauthorized, 40100, "authentication required", nil,
				map[string]any{"reason": "UNAUTHORIZED"})
			return
		}
		if !p.IsAdmin() {
			writeEnvelope(w, r, http.StatusForbidden, protocol.CodeTenantForbidden, "admin role required", nil,
				map[string]any{"reason": "ADMIN_REQUIRED"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (h *modelAdminProxyHandler) guardedMutate(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		h.mu.Lock()
		defer h.mu.Unlock()
		next(w, r)
	}
}

func validModelAdminSegment(v string) bool {
	v = strings.TrimSpace(v)
	return v != "" && v != "." && v != ".." && len(v) <= 512 && !strings.ContainsAny(v, "/\\\x00") && !strings.Contains(v, "${")
}

func writeModelAdminInvalid(w http.ResponseWriter, r *http.Request, msg string) {
	if msg == "" {
		msg = "invalid request"
	}
	writeEnvelope(w, r, http.StatusBadRequest, protocol.CodeValidationFailed, msg, nil,
		map[string]any{"reason": "VALIDATION_FAILED"})
}

func readModelAdminJSONBody(w http.ResponseWriter, r *http.Request, allowEmpty bool) (map[string]any, []byte, bool) {
	if r.Body == nil {
		if allowEmpty {
			return map[string]any{}, nil, true
		}
		writeModelAdminInvalid(w, r, "JSON object body is required")
		return nil, nil, false
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxModelAdminBodyBytes))
	if err != nil {
		writeEnvelope(w, r, http.StatusRequestEntityTooLarge, protocol.CodeUploadTooLarge, "request body too large", nil,
			map[string]any{"reason": "UPLOAD_TOO_LARGE"})
		return nil, nil, false
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		if allowEmpty {
			return map[string]any{}, nil, true
		}
		writeModelAdminInvalid(w, r, "JSON object body is required")
		return nil, nil, false
	}
	if trimmed[0] != '{' || !json.Valid(trimmed) {
		writeModelAdminInvalid(w, r, "body must be a JSON object")
		return nil, nil, false
	}
	var m map[string]any
	if err := json.Unmarshal(trimmed, &m); err != nil || m == nil {
		writeModelAdminInvalid(w, r, "body must be a JSON object")
		return nil, nil, false
	}
	canonical, err := json.Marshal(m)
	if err != nil {
		writeModelAdminInvalid(w, r, "body cannot be encoded")
		return nil, nil, false
	}
	return m, canonical, true
}

func (h *modelAdminProxyHandler) do(ctx context.Context, method, path string, body []byte) (*upstream.UpstreamResponse, error) {
	if h.cfg.upstream == nil {
		return nil, errors.New("upstream client not configured")
	}
	return h.cfg.upstream.Do(ctx, method, path, body, nil)
}

func writeUpstreamEnvelope(w http.ResponseWriter, r *http.Request, resp *upstream.UpstreamResponse, err error) {
	if err != nil || resp == nil {
		writeEnvelope(w, r, http.StatusBadGateway, 50201, "upstream unreachable", nil,
			map[string]any{"reason": "UPSTREAM_UNREACHABLE"})
		return
	}
	if resp.HTTPStatus == http.StatusNoContent || (len(bytes.TrimSpace(resp.RawBody)) == 0 && resp.HTTPStatus == http.StatusNoContent) {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	status := resp.HTTPStatus
	if resp.Code != protocol.CodeSuccess && (status < 400 || status > 599) {
		if resp.Code >= 40000 && resp.Code < 60000 {
			status = resp.Code / 100
		} else {
			status = http.StatusBadGateway
		}
	}
	if status < 200 || status > 599 {
		status = http.StatusBadGateway
	}
	if len(resp.RawBody) > 0 && json.Valid(resp.RawBody) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(status)
		_, _ = w.Write(resp.RawBody)
		return
	}
	writeEnvelope(w, r, status, resp.Code, resp.Msg, json.RawMessage(resp.Data), nil)
}

func (h *modelAdminProxyHandler) forwardSimple(w http.ResponseWriter, r *http.Request, method, path string, allowEmptyBody bool) {
	var body []byte
	if method != http.MethodGet {
		_, raw, ok := readModelAdminJSONBody(w, r, allowEmptyBody)
		if !ok {
			return
		}
		body = raw
	}
	resp, err := h.do(r.Context(), method, path, body)
	writeUpstreamEnvelope(w, r, resp, err)
}

func appendAllowedQuery(path string, r *http.Request, keys ...string) string {
	in := r.URL.Query()
	q := url.Values{}
	for _, k := range keys {
		for _, v := range in[k] {
			q.Add(k, v)
		}
	}
	if enc := q.Encode(); enc != "" {
		return path + "?" + enc
	}
	return path
}

func (h *modelAdminProxyHandler) handleListProviders(w http.ResponseWriter, r *http.Request) {
	h.forwardSimple(w, r, http.MethodGet, "/providers", true)
}

func (h *modelAdminProxyHandler) handleGetConfig(w http.ResponseWriter, r *http.Request) {
	h.forwardSimple(w, r, http.MethodGet, "/config", true)
}

func (h *modelAdminProxyHandler) handlePostConfig(w http.ResponseWriter, r *http.Request) {
	h.forwardSimple(w, r, http.MethodPost, "/config", false)
}

func (h *modelAdminProxyHandler) handleGetCatalogList(w http.ResponseWriter, r *http.Request) {
	h.forwardSimple(w, r, http.MethodGet, "/catalog/providers", true)
}

func (h *modelAdminProxyHandler) handleGetCatalogItem(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "catalog_id")
	if !validModelAdminSegment(id) {
		writeModelAdminInvalid(w, r, "invalid catalog_id")
		return
	}
	h.forwardSimple(w, r, http.MethodGet, "/catalog/providers/"+url.PathEscape(strings.TrimSpace(id)), true)
}

func (h *modelAdminProxyHandler) handleProviderCreate(w http.ResponseWriter, r *http.Request) {
	h.forwardSimple(w, r, http.MethodPost, "/providers", false)
}

func (h *modelAdminProxyHandler) handleCollectionAction(w http.ResponseWriter, r *http.Request) {
	action := chi.URLParam(r, "action")
	if !modelAdminCollectionActions[action] {
		writeModelAdminInvalid(w, r, "unsupported provider action")
		return
	}
	h.forwardSimple(w, r, http.MethodPost, "/providers:"+action, true)
}

func (h *modelAdminProxyHandler) handleProviderTailAction(w http.ResponseWriter, r *http.Request) {
	tail := chi.URLParam(r, "tail")
	idx := strings.LastIndexByte(tail, ':')
	if idx <= 0 {
		writeModelAdminInvalid(w, r, "unsupported provider action")
		return
	}
	id := strings.TrimSpace(tail[:idx])
	action := tail[idx+1:]
	if !validModelAdminSegment(id) || action != "refresh" {
		writeModelAdminInvalid(w, r, "unsupported provider action")
		return
	}
	h.forwardSimple(w, r, http.MethodPost, "/providers/"+url.PathEscape(id)+":"+action, true)
}

func (h *modelAdminProxyHandler) handleDeleteRegistry(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "registry_id")
	if !validModelAdminSegment(id) {
		writeModelAdminInvalid(w, r, "invalid registry_id")
		return
	}
	h.forwardSimple(w, r, http.MethodDelete, "/provider_registries/"+url.PathEscape(strings.TrimSpace(id)), true)
}

func (h *modelAdminProxyHandler) handleSetDefaultModel(w http.ResponseWriter, r *http.Request) {
	alias := strings.TrimSpace(r.URL.Query().Get("model"))
	if alias == "" || len(alias) > 512 || strings.ContainsAny(alias, "\x00\n\r") {
		writeModelAdminInvalid(w, r, "invalid model alias")
		return
	}
	h.forwardSimple(w, r, http.MethodPost, "/models/"+url.PathEscape(alias)+":set_default", true)
}

// providerRevisionForDetail computes an optimistic-concurrency fingerprint over
// the already-fetched provider detail, its model aliases and default pointers.
func (h *modelAdminProxyHandler) providerRevisionForDetail(ctx context.Context, detail map[string]any) string {
	var detailID string
	if v, ok := detail["id"].(string); ok {
		detailID = v
	}
	modelsOut := map[string]any{}
	var defaultModel, defaultProvider any
	if cfgResp, err := h.do(ctx, http.MethodGet, "/config", nil); err == nil && cfgResp != nil && cfgResp.HTTPStatus < 400 {
		var cfg map[string]any
		if json.Unmarshal(cfgResp.Data, &cfg) == nil && cfg != nil {
			if models, ok := cfg["models"].(map[string]any); ok {
				prefix := detailID + "/"
				for key, val := range models {
					belongs := strings.HasPrefix(key, prefix)
					if m, ok := val.(map[string]any); ok {
						if p, ok := m["provider"].(string); ok && p == detailID {
							belongs = true
						}
					}
					if belongs {
						modelsOut[key] = val
					}
				}
			}
			defaultModel = cfg["default_model"]
			defaultProvider = cfg["default_provider"]
		}
	}
	fingerprint := map[string]any{
		"provider":         detail,
		"models":           modelsOut,
		"default_model":    defaultModel,
		"default_provider": defaultProvider,
	}
	raw, err := json.Marshal(fingerprint)
	if err != nil {
		sum := sha256.Sum256(detailRespFallback(detail))
		return hex.EncodeToString(sum[:8])
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:8])
}

func detailRespFallback(detail map[string]any) []byte {
	raw, _ := json.Marshal(detail)
	return raw
}

func fetchProviderDetailLocked(ctx context.Context, doer modelAdminUpstreamDoer, id string) (map[string]any, *upstream.UpstreamResponse, error) {
	resp, err := doer.Do(ctx, http.MethodGet, "/providers/"+url.PathEscape(id), nil, nil)
	if err != nil || resp == nil {
		return nil, resp, errors.New("provider detail unavailable")
	}
	// KAP upstream returns HTTP 200 with business code (e.g. 40412) and data:null.
	if resp.HTTPStatus >= 400 || resp.Code != protocol.CodeSuccess {
		return nil, resp, nil
	}
	var data map[string]any
	if err := json.Unmarshal(resp.Data, &data); err != nil || data == nil {
		return nil, resp, errors.New("provider detail malformed")
	}
	return data, resp, nil
}

func (h *modelAdminProxyHandler) handleGetProvider(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(chi.URLParam(r, "provider_id"))
	if !validModelAdminSegment(id) {
		writeModelAdminInvalid(w, r, "invalid provider_id")
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	data, resp, err := fetchProviderDetailLocked(r.Context(), h.cfg.upstream, id)
	if err != nil {
		writeUpstreamEnvelope(w, r, nil, err)
		return
	}
	if resp.HTTPStatus >= 400 || resp.Code != protocol.CodeSuccess {
		writeUpstreamEnvelope(w, r, resp, nil)
		return
	}
	rev := h.providerRevisionForDetail(r.Context(), data)
	delete(data, "api_key")
	data["rev"] = rev
	w.Header().Set("ETag", `"`+rev+`"`)
	writeEnvelope(w, r, http.StatusOK, protocol.CodeSuccess, "ok", data, nil)
}

func (h *modelAdminProxyHandler) checkProviderIfMatch(w http.ResponseWriter, r *http.Request, id string) bool {
	ifMatch := strings.TrimSpace(r.Header.Get("If-Match"))
	if ifMatch == "" {
		return true
	}
	ifMatch = strings.Trim(ifMatch, `"`)
	data, resp, err := fetchProviderDetailLocked(r.Context(), h.cfg.upstream, id)
	if err != nil || resp == nil {
		writeUpstreamEnvelope(w, r, nil, errors.New("provider revision unavailable"))
		return false
	}
	if resp.HTTPStatus >= 400 || resp.Code != protocol.CodeSuccess {
		writeUpstreamEnvelope(w, r, resp, nil)
		return false
	}
	current := h.providerRevisionForDetail(r.Context(), data)
	if current != ifMatch {
		writeEnvelope(w, r, http.StatusConflict, protocol.CodeFieldConflict, "provider configuration changed by another admin", nil,
			map[string]any{"reason": "PROVIDER_CONFLICT", "current_rev": current})
		return false
	}
	return true
}

func (h *modelAdminProxyHandler) handleProviderReplace(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(chi.URLParam(r, "provider_id"))
	if !validModelAdminSegment(id) {
		writeModelAdminInvalid(w, r, "invalid provider_id")
		return
	}
	if !h.checkProviderIfMatch(w, r, id) {
		return
	}
	h.forwardSimple(w, r, http.MethodPut, "/providers/"+url.PathEscape(id), false)
}

func (h *modelAdminProxyHandler) handleProviderDelete(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(chi.URLParam(r, "provider_id"))
	if !validModelAdminSegment(id) {
		writeModelAdminInvalid(w, r, "invalid provider_id")
		return
	}
	if !h.checkProviderIfMatch(w, r, id) {
		return
	}
	h.forwardSimple(w, r, http.MethodDelete, "/providers/"+url.PathEscape(id), true)
}

func (h *modelAdminProxyHandler) handleOAuthLoginGet(w http.ResponseWriter, r *http.Request) {
	h.forwardSimple(w, r, http.MethodGet, appendAllowedQuery("/oauth/login", r, "provider"), true)
}

func (h *modelAdminProxyHandler) handleOAuthLoginCancel(w http.ResponseWriter, r *http.Request) {
	h.forwardSimple(w, r, http.MethodDelete, appendAllowedQuery("/oauth/login", r, "provider"), true)
}

func (h *modelAdminProxyHandler) handleOAuthLoginStart(w http.ResponseWriter, r *http.Request) {
	m, body, ok := readModelAdminJSONBody(w, r, true)
	if !ok {
		return
	}
	force, _ := m["force"].(bool)
	provider := strings.TrimSpace(r.URL.Query().Get("provider"))
	if p, ok := m["provider"].(string); ok && provider == "" {
		provider = strings.TrimSpace(p)
	}
	if _, has := m["force"]; has {
		delete(m, "force")
		cleanBody, err := json.Marshal(m)
		if err == nil {
			body = cleanBody
		}
	}

	if !force {
		pollPath := "/oauth/login"
		if provider != "" {
			pollPath += "?provider=" + url.QueryEscape(provider)
		}
		existing, err := h.do(r.Context(), http.MethodGet, pollPath, nil)
		if err == nil && existing != nil && existing.HTTPStatus < 400 && len(existing.Data) > 0 {
			var snap map[string]any
			if json.Unmarshal(existing.Data, &snap) == nil && snap != nil {
				if status, _ := snap["status"].(string); status == "pending" && h.flowNotExpiredLocked(snap) {
					flowID, _ := snap["flow_id"].(string)
					snap["flow_id"] = flowID
					writeEnvelope(w, r, http.StatusOK, protocol.CodeSuccess, "ok", snap, nil)
					return
				}
			}
		}
	}
	resp, err := h.do(r.Context(), http.MethodPost, "/oauth/login", body)
	writeUpstreamEnvelope(w, r, resp, err)
}

func (h *modelAdminProxyHandler) flowNotExpiredLocked(snap map[string]any) bool {
	rawExp, ok := snap["expires_at"].(string)
	if !ok || strings.TrimSpace(rawExp) == "" {
		return true
	}
	exp, err := time.Parse(time.RFC3339, rawExp)
	if err != nil {
		return true
	}
	return exp.After(h.cfg.now().Add(5 * time.Second))
}

func (h *modelAdminProxyHandler) handleOAuthLogout(w http.ResponseWriter, r *http.Request) {
	h.forwardSimple(w, r, http.MethodPost, "/oauth/logout", true)
}

func (h *modelAdminProxyHandler) handleOAuthGet(w http.ResponseWriter, r *http.Request) {
	pattern := strings.TrimPrefix(chi.RouteContext(r.Context()).RoutePattern(), "/api/v1")
	keys := []string{"provider"}
	if strings.Contains(pattern, "quota-reset-cards") {
		keys = append(keys, "language")
		if pattern == "/oauth/quota-reset-cards" {
			keys = append(keys, "page_size", "page_token")
		}
	}
	path := strings.ReplaceAll(pattern, "{card_id}", url.PathEscape(chi.URLParam(r, "card_id")))
	h.forwardSimple(w, r, http.MethodGet, appendAllowedQuery(path, r, keys...), true)
}

func (h *modelAdminProxyHandler) handleOAuthPost(w http.ResponseWriter, r *http.Request) {
	pattern := strings.TrimPrefix(chi.RouteContext(r.Context()).RoutePattern(), "/api/v1")
	path := strings.ReplaceAll(pattern, "{card_id}", url.PathEscape(chi.URLParam(r, "card_id")))
	keys := []string{}
	if strings.Contains(pattern, "quota-reset-cards") {
		keys = append(keys, "provider", "language")
	}
	h.forwardSimple(w, r, http.MethodPost, appendAllowedQuery(path, r, keys...), true)
}
