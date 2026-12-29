package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"time"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/protocol"
)

type previewRootsCacheEntry struct {
	roots     []string
	expiresAt time.Time
}

// userPreviewRoots resolves the directory roots of workspaces visible to the
// given user so project members can preview referenced files out of the box
// without configuring static allowed_parent_roots. Cached for 30s per user.
func (a *App) userPreviewRoots(ctx context.Context, userID string) ([]string, error) {
	now := time.Now()
	a.previewRootsMu.Lock()
	if a.previewRootsCache != nil {
		if ent, ok := a.previewRootsCache[userID]; ok && now.Before(ent.expiresAt) {
			roots := append([]string(nil), ent.roots...)
			a.previewRootsMu.Unlock()
			return roots, nil
		}
	}
	a.previewRootsMu.Unlock()

	roots := []string{}
	u, err := a.authSvc.GetUser(ctx, userID)
	if err == nil && u != nil && !u.Disabled {
		p := tenancy.Principal{UserID: u.UserID, SystemRole: u.SystemRole}
		qctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		resp, derr := a.upClient.Do(qctx, http.MethodGet, "/workspaces", nil, nil)
		cancel()
		if derr == nil && resp != nil && resp.Code == 0 {
			for _, ws := range extractListMaps(resp.Data) {
				id, _ := ws["id"].(string)
				if id == "" {
					if v, ok := ws["workspace_id"].(string); ok {
						id = v
					}
				}
				if id == "" {
					continue
				}
				visible := p.IsAdmin()
				if !visible && a.resolver != nil {
					allowed, serr := a.resolver.ShouldQueryUpstream(ctx, p, id)
					if serr == nil && allowed {
						visible = true
					}
				}
				if !visible {
					continue
				}
				if root, ok := ws["root"].(string); ok && root != "" {
					roots = append(roots, root)
				}
				if dirs, ok := ws["additional_dirs"].([]any); ok {
					for _, d := range dirs {
						if s, ok := d.(string); ok && s != "" {
							roots = append(roots, s)
						}
					}
				}
			}
		}
	}

	a.previewRootsMu.Lock()
	if a.previewRootsCache == nil {
		a.previewRootsCache = make(map[string]previewRootsCacheEntry)
	}
	a.previewRootsCache[userID] = previewRootsCacheEntry{roots: append([]string(nil), roots...), expiresAt: now.Add(30 * time.Second)}
	a.previewRootsMu.Unlock()
	return roots, nil
}

// countBusyUpstreamSessions reports how many upstream sessions are currently
// running/busy for supervisor restart protection (BusyChecker).
func (a *App) countBusyUpstreamSessions(ctx context.Context) (int, error) {
	qctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	resp, err := a.upClient.Do(qctx, http.MethodGet, "/sessions?page_size=200", nil, nil)
	if err != nil {
		return 0, err
	}
	if resp == nil || resp.Code != 0 {
		return 0, nil
	}
	count := 0
	for _, s := range extractListMaps(resp.Data) {
		if b, ok := s["busy"].(bool); ok && b {
			count++
			continue
		}
		if act, ok := s["activity"].(string); ok && (act == "turn" || act == "background") {
			count++
		}
	}
	return count, nil
}

func extractListMaps(raw json.RawMessage) []map[string]any {
	if len(raw) == 0 {
		return nil
	}
	var direct []map[string]any
	if json.Unmarshal(raw, &direct) == nil {
		return direct
	}
	var obj map[string]any
	if json.Unmarshal(raw, &obj) != nil {
		return nil
	}
	for _, key := range []string{"items", "sessions", "workspaces", "data"} {
		if arr, ok := obj[key].([]any); ok {
			out := make([]map[string]any, 0, len(arr))
			for _, v := range arr {
				if m, ok := v.(map[string]any); ok {
					out = append(out, m)
				}
			}
			return out
		}
	}
	return nil
}

// draftBoundNotifyMiddleware wraps the root handler so successful Gateway session
// creation with a draft_ulid notifies the creator's online WS devices with a
// `draft.bound` frame (drives client composer draft -> session migration).
func (a *App) draftBoundNotifyMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/v1/sessions" {
			next.ServeHTTP(w, r)
			return
		}
		var reqDraftULID string
		var reqBody []byte
		if r.Body != nil {
			reqBody, _ = io.ReadAll(io.LimitReader(r.Body, 2<<20))
			r.Body = io.NopCloser(bytes.NewReader(reqBody))
			var reqMap map[string]any
			if json.Unmarshal(reqBody, &reqMap) == nil {
				if s, ok := reqMap["draft_ulid"].(string); ok {
					reqDraftULID = s
				}
			}
		}
		cw := &statusCaptureWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(cw, r)
		if cw.status != http.StatusOK {
			return
		}
		token := bearerTokenFromHeader(r.Header.Get("Authorization"))
		if token == "" || a.tokens == nil {
			return
		}
		claims, err := a.tokens.ParseAccessToken(token)
		if err != nil || claims.UserID == "" {
			return
		}
		var body struct {
			Code int            `json:"code"`
			Data map[string]any `json:"data"`
		}
		_ = json.Unmarshal(cw.body.Bytes(), &body)
		if body.Code != 0 || body.Data == nil {
			return
		}
		sessionID, _ := body.Data["session_id"].(string)
		if sessionID == "" {
			if sess, ok := body.Data["session"].(map[string]any); ok {
				sessionID, _ = sess["id"].(string)
			}
		}
		draftULID, _ := body.Data["draft_ulid"].(string)
		if draftULID == "" {
			draftULID = reqDraftULID
		}
		if sessionID == "" || draftULID == "" {
			return
		}
		hub := a.hubPtr.Load()
		if hub == nil {
			hub = a.hub
		}
		if hub == nil {
			return
		}
		payload, _ := json.Marshal(map[string]any{"draft_ulid": draftULID, "session_id": sessionID})
		hub.SendToUser(claims.UserID, protocol.Envelope{
			Type:    string(protocol.MsgDraftBound),
			Channel: protocol.ChannelSync,
			Payload: payload,
		})
	})
}

func bearerTokenFromHeader(h string) string {
	const prefix = "Bearer "
	if len(h) > len(prefix) && (h[:7] == prefix || h[:7] == "bearer ") {
		return h[len(prefix):]
	}
	return ""
}

type statusCaptureWriter struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
	body        bytes.Buffer
}

func (c *statusCaptureWriter) WriteHeader(code int) {
	if !c.wroteHeader {
		c.status = code
		c.wroteHeader = true
	}
	c.ResponseWriter.WriteHeader(code)
}

func (c *statusCaptureWriter) Write(p []byte) (int, error) {
	if !c.wroteHeader {
		c.wroteHeader = true
	}
	if c.body.Len() < 64*1024 {
		remain := 64*1024 - c.body.Len()
		if remain > len(p) {
			remain = len(p)
		}
		c.body.Write(p[:remain])
	}
	return c.ResponseWriter.Write(p)
}
