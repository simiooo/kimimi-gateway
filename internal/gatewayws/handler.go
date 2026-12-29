package gatewayws

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/coder/websocket"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/protocol"
)

const bearerSubprotocolPrefix = "kimi-code.bearer."

// NewHTTPHandler serves GET /api/v1/ws WebSocket upgrades with JWT auth via
// `Authorization: Bearer <jwt>` header or `kimi-code.bearer.<jwt>` subprotocol.
func NewHTTPHandler(h *Hub) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p, protoHeader, err := h.authenticateUpgrade(r)
		if err != nil {
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			w.Header().Set("WWW-Authenticate", `Bearer realm="kimimi-gateway"`)
			w.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": 40101, "msg": "unauthorized", "data": nil, "request_id": "ws_auth",
			})
			return
		}
		opts := &websocket.AcceptOptions{
			InsecureSkipVerify: true,
		}
		var offered []string
		for _, line := range r.Header.Values("Sec-WebSocket-Protocol") {
			for _, part := range strings.Split(line, ",") {
				part = strings.TrimSpace(part)
				if part != "" {
					offered = append(offered, part)
				}
			}
		}
		if protoHeader != "" {
			for _, o := range offered {
				if o == protoHeader {
					opts.Subprotocols = append(opts.Subprotocols, protoHeader)
				}
			}
		} else if len(offered) > 0 {
			// Echo a non-credential protocol like kimi-code.v1 if offered.
			for _, o := range offered {
				if o == "kimi-code.v1" {
					opts.Subprotocols = append(opts.Subprotocols, o)
					break
				}
			}
		}
		ws, err := websocket.Accept(w, r, opts)
		if err != nil {
			h.cfg.Logger.Warn("gatewayws: websocket accept failed", "err", err)
			return
		}
		c := h.newClientConn(ws, p, r)
		h.attach(c)
	})
}

func (h *Hub) authenticateUpgrade(r *http.Request) (tenancy.Principal, string, error) {
	token := ""
	if hdr := strings.TrimSpace(r.Header.Get("Authorization")); hdr != "" {
		parts := strings.SplitN(hdr, " ", 2)
		if len(parts) == 2 && strings.EqualFold(parts[0], "Bearer") {
			token = strings.TrimSpace(parts[1])
		}
	}
	protoToken := ""
	protoHeader := ""
	for _, line := range r.Header.Values("Sec-WebSocket-Protocol") {
		for _, part := range strings.Split(line, ",") {
			part = strings.TrimSpace(part)
			if strings.HasPrefix(part, bearerSubprotocolPrefix) {
				cand := strings.TrimSpace(strings.TrimPrefix(part, bearerSubprotocolPrefix))
				if cand != "" {
					protoToken = cand
					protoHeader = part
				}
			}
		}
	}
	if token == "" && protoToken != "" {
		token = protoToken
	}
	if token == "" {
		return tenancy.Principal{}, "", errInvalidAuth
	}
	if h.cfg.Tokens == nil {
		return tenancy.Principal{}, "", errInvalidAuth
	}
	claims, err := h.cfg.Tokens.ParseAccessToken(token)
	if err != nil || claims.UserID == "" {
		return tenancy.Principal{}, "", errInvalidAuth
	}
	return tenancy.Principal{UserID: claims.UserID, SystemRole: claims.SystemRole}, protoHeader, nil
}

var errInvalidAuth = &wsAuthError{}

type wsAuthError struct{}

func (e *wsAuthError) Error() string { return "unauthorized" }

var _ = protocol.ChannelSystem
