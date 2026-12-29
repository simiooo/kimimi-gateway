package interactions

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/go-chi/chi/v5"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/protocol"
)

type UserFromRequest func(*http.Request) (tenancy.Principal, bool)

type Handler struct {
	svc         *Service
	userFromReq UserFromRequest
}

func NewHandler(svc *Service, userFromReq UserFromRequest) http.Handler {
	h := &Handler{svc: svc, userFromReq: userFromReq}
	r := chi.NewRouter()
	r.Route("/api/v1", func(r chi.Router) {
		r.Get("/sessions/{session_id}/interactions", h.handleList)
		r.Post("/sessions/{session_id}/interactions/{interaction_id}", h.handleRespond)
	})
	return r
}

func (h *Handler) principal(w http.ResponseWriter, r *http.Request) (tenancy.Principal, bool) {
	if h.userFromReq == nil {
		writeError(w, r, &ServiceError{HTTPStatus: http.StatusUnauthorized, Code: 40101, Msg: "authentication required"})
		return tenancy.Principal{}, false
	}
	p, ok := h.userFromReq(r)
	if !ok || p.UserID == "" {
		writeError(w, r, &ServiceError{HTTPStatus: http.StatusUnauthorized, Code: 40101, Msg: "authentication required"})
		return tenancy.Principal{}, false
	}
	return p, true
}

func (h *Handler) handleList(w http.ResponseWriter, r *http.Request) {
	p, ok := h.principal(w, r)
	if !ok {
		return
	}
	data, err := h.svc.ListPending(r.Context(), p, chi.URLParam(r, "session_id"))
	if err != nil {
		writeError(w, r, err)
		return
	}
	var v any
	_ = json.Unmarshal(data, &v)
	writeEnvelope(w, http.StatusOK, requestID(r), 0, "ok", v, nil)
}

func (h *Handler) handleRespond(w http.ResponseWriter, r *http.Request) {
	p, ok := h.principal(w, r)
	if !ok {
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		writeError(w, r, &ServiceError{HTTPStatus: http.StatusBadRequest, Code: protocol.CodeValidationFailed, Msg: "unable to read request body"})
		return
	}
	res, err := h.svc.Respond(r.Context(), p, chi.URLParam(r, "session_id"), chi.URLParam(r, "interaction_id"), raw)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeEnvelope(w, http.StatusOK, requestID(r), 0, "ok", res, nil)
}

func requestID(r *http.Request) string {
	if id := strings.TrimSpace(r.Header.Get("X-Request-ID")); id != "" && len(id) <= 128 {
		return id
	}
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "gw_" + hex.EncodeToString(b[:])
}

func writeEnvelope(w http.ResponseWriter, status int, reqID string, code int, msg string, data any, details map[string]any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Request-ID", reqID)
	w.WriteHeader(status)
	body := map[string]any{
		"code":       code,
		"msg":        msg,
		"data":       data,
		"request_id": reqID,
	}
	if details != nil {
		body["details"] = details
	}
	_ = json.NewEncoder(w).Encode(body)
}

func writeError(w http.ResponseWriter, r *http.Request, err error) {
	var se *ServiceError
	if !errors.As(err, &se) {
		se = &ServiceError{HTTPStatus: http.StatusInternalServerError, Code: 50001, Msg: "internal error"}
	}
	writeEnvelope(w, se.HTTPStatus, requestID(r), se.Code, se.Msg, nil, se.Details)
}
