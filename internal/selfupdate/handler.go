package selfupdate

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/protocol"
)

func NewAdminHandler(ctrl *Controller, userFromReq func(*http.Request) (tenancy.Principal, bool)) http.Handler {
	r := chi.NewRouter()
	r.Route("/api/v1", func(r chi.Router) {
		r.Get("/admin/update", wrapAdmin(ctrl, userFromReq, func(_ context.Context, _ *http.Request) (any, int, error) {
			return ctrl.Status(), http.StatusOK, nil
		}))
		r.Post("/admin/update:check", wrapAdmin(ctrl, userFromReq, func(ctx context.Context, _ *http.Request) (any, int, error) {
			cctx, cancel := context.WithTimeout(ctx, 25*time.Second)
			defer cancel()
			res, err := ctrl.Check(cctx)
			return res, http.StatusOK, err
		}))
		r.Post("/admin/update", wrapAdmin(ctrl, userFromReq, func(_ context.Context, req *http.Request) (any, int, error) {
			var body struct {
				Version       string `json:"version"`
				TargetVersion string `json:"target_version"`
			}
			b, _ := io.ReadAll(io.LimitReader(req.Body, 4096))
			if len(b) > 0 {
				_ = json.Unmarshal(b, &body)
			}
			target := body.Version
			if strings.TrimSpace(target) == "" {
				target = body.TargetVersion
			}
			res, err := ctrl.Apply(target)
			return res, http.StatusAccepted, err
		}))
	})
	return r
}

func wrapAdmin(
	_ *Controller,
	userFromReq func(*http.Request) (tenancy.Principal, bool),
	fn func(context.Context, *http.Request) (any, int, error),
) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if userFromReq == nil {
			writeEnvelope(w, r, 401, 40101, "authentication required", nil, nil)
			return
		}
		p, ok := userFromReq(r)
		if !ok || p.UserID == "" {
			writeEnvelope(w, r, 401, 40101, "authentication required", nil, nil)
			return
		}
		if !p.IsAdmin() {
			writeEnvelope(w, r, 403, 42010, "system administrator role required", nil, map[string]any{"reason": "ADMIN_REQUIRED"})
			return
		}
		data, status, err := fn(r.Context(), r)
		if err != nil {
			var se *Error
			if errors.As(err, &se) {
				writeEnvelope(w, r, se.HTTPStatus, se.Code, se.Msg, nil, se.Details)
				return
			}
			writeEnvelope(w, r, http.StatusInternalServerError, 50001, "self-update failed", nil, nil)
			return
		}
		if status == 0 {
			status = http.StatusOK
		}
		writeEnvelope(w, r, status, protocol.CodeSuccess, "ok", data, nil)
	}
}

func writeEnvelope(w http.ResponseWriter, r *http.Request, status, code int, msg string, data any, details map[string]any) {
	reqID := strings.TrimSpace(r.Header.Get("X-Request-ID"))
	if reqID == "" || len(reqID) > 128 {
		b := make([]byte, 6)
		_, _ = rand.Read(b)
		reqID = "gw_" + hex.EncodeToString(b)
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Request-ID", reqID)
	w.WriteHeader(status)
	body := map[string]any{"code": code, "msg": msg, "data": data, "request_id": reqID}
	if details != nil {
		body["details"] = details
	}
	_ = json.NewEncoder(w).Encode(body)
}
