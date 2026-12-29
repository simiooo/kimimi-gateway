package sync

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/go-chi/chi/v5"
	"github.com/oklog/ulid/v2"

	"github.com/simiooo/kimimi-gateway/internal/auth"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/protocol"
)

const maxRequestIDLen = 128

type responseEnvelope struct {
	Code      int            `json:"code"`
	Msg       string         `json:"msg"`
	Data      any            `json:"data,omitempty"`
	RequestID string         `json:"request_id"`
	Details   map[string]any `json:"details,omitempty"`
}

// HTTPHandler serves GET /api/v1/sync/list. It implements http.Handler via its
// own chi router and also exposes RegisterRoutes/MountAPIv1 for composition.
type HTTPHandler struct {
	engine      *Engine
	userFromReq func(r *http.Request) (tenancy.Principal, bool)
	router      chi.Router
}

// NewHTTPHandler builds a HTTPHandler whose default router registers the sync
// HTTP routes under /api/v1. A nil userFromReq defaults to auth.UserFromContext.
func NewHTTPHandler(engine *Engine, userFromReq func(r *http.Request) (tenancy.Principal, bool)) http.Handler {
	h := &HTTPHandler{engine: engine}
	if userFromReq != nil {
		h.userFromReq = userFromReq
	} else {
		h.userFromReq = func(r *http.Request) (tenancy.Principal, bool) {
			return auth.UserFromContext(r.Context())
		}
	}
	r := chi.NewRouter()
	r.Use(requestIDMiddleware)
	r.NotFound(func(w http.ResponseWriter, req *http.Request) {
		writeEnvelope(w, req, http.StatusNotFound, 40400, "route not found", nil, map[string]any{"reason": "ROUTE_NOT_FOUND"})
	})
	r.MethodNotAllowed(func(w http.ResponseWriter, req *http.Request) {
		writeEnvelope(w, req, http.StatusMethodNotAllowed, 40500, "method not allowed", nil, map[string]any{"reason": "METHOD_NOT_ALLOWED"})
	})
	h.router = r
	h.RegisterRoutes(r)
	return h
}

// ServeHTTP makes HTTPHandler usable directly as an http.Handler.
func (h *HTTPHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h.router == nil {
		http.NotFound(w, r)
		return
	}
	h.router.ServeHTTP(w, r)
}

// RegisterRoutes mounts the /api/v1/sync routes onto r.
func (h *HTTPHandler) RegisterRoutes(r chi.Router) {
	r.Route("/api/v1", func(r chi.Router) {
		r.Get("/sync/list", h.HandleListHTTP)
	})
}

// MountAPIv1 registers /sync/list directly on an existing /api/v1 sub-router.
func (h *HTTPHandler) MountAPIv1(r chi.Router) {
	r.Get("/sync/list", h.HandleListHTTP)
}

type requestIDContextKey struct{}

func sanitizeRequestID(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" || len(raw) > maxRequestIDLen {
		return ""
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] < 0x21 || raw[i] > 0x7e {
			return ""
		}
	}
	return raw
}

func requestIDFor(r *http.Request) string {
	if r != nil {
		if id, ok := r.Context().Value(requestIDContextKey{}).(string); ok && id != "" {
			return id
		}
		if id := sanitizeRequestID(r.Header.Get("X-Request-ID")); id != "" {
			return id
		}
	}
	return ulid.Make().String()
}

func requestIDMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rid := sanitizeRequestID(r.Header.Get("X-Request-ID"))
		if rid == "" {
			rid = ulid.Make().String()
		}
		w.Header().Set("X-Request-ID", rid)
		ctx := context.WithValue(r.Context(), requestIDContextKey{}, rid)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func writeEnvelope(w http.ResponseWriter, r *http.Request, status, code int, msg string, data any, details map[string]any) {
	rid := requestIDFor(r)
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Request-ID", rid)
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(responseEnvelope{
		Code:      code,
		Msg:       msg,
		Data:      data,
		RequestID: rid,
		Details:   details,
	})
}

// HandleListHTTP serves GET /api/v1/sync/list?since_rev=N.
func (h *HTTPHandler) HandleListHTTP(w http.ResponseWriter, r *http.Request) {
	if h.engine == nil {
		writeEnvelope(w, r, http.StatusInternalServerError, protocol.CodeInternalError, "internal error", nil, nil)
		return
	}
	var principal tenancy.Principal
	ok := false
	if h.userFromReq != nil {
		principal, ok = h.userFromReq(r)
	}
	if !ok || strings.TrimSpace(principal.UserID) == "" {
		writeEnvelope(w, r, http.StatusUnauthorized, 40101, "unauthorized", nil, nil)
		return
	}
	sinceRev := int64(0)
	if raw := strings.TrimSpace(r.URL.Query().Get("since_rev")); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || n < 0 {
			writeEnvelope(w, r, http.StatusBadRequest, protocol.CodeValidationFailed, "invalid since_rev", nil, map[string]any{"reason": "VALIDATION_FAILED"})
			return
		}
		sinceRev = n
	}
	res, err := h.engine.SyncList(r.Context(), principal, sinceRev)
	if err != nil {
		var se *SyncError
		if errors.As(err, &se) {
			status := se.HTTPStatus
			if status == 0 {
				status = protocol.HTTPStatusForGatewayCode(se.Code)
			}
			details := map[string]any{}
			if se.Reason != "" {
				details["reason"] = se.Reason
			}
			writeEnvelope(w, r, status, se.Code, se.Msg, nil, details)
			return
		}
		writeEnvelope(w, r, http.StatusInternalServerError, protocol.CodeInternalError, "internal error", nil, nil)
		return
	}
	if res.Changes == nil {
		res.Changes = []ListChange{}
	}
	writeEnvelope(w, r, http.StatusOK, protocol.CodeSuccess, "ok", res, nil)
}
