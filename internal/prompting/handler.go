package prompting

import (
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

func NewHandler(svc *Service, userFromReq UserFromRequest) http.Handler {
	r := chi.NewRouter()
	r.Route("/api/v1", func(r chi.Router) {
		r.Post("/sessions/{sid}/prompts:commit", func(w http.ResponseWriter, r *http.Request) {
			p, ok := principal(w, r, userFromReq)
			if !ok {
				return
			}
			sid := cleanSID(r)
			raw, err := io.ReadAll(io.LimitReader(r.Body, collabMaxBody))
			if err != nil {
				writeEnvelope(w, r, http.StatusBadRequest, protocol.CodeValidationFailed, "cannot read body", nil, nil)
				return
			}
			st, data, err := svc.CommitPrompt(r.Context(), p, sid, raw)
			if err != nil {
				writeServiceErr(w, r, err)
				return
			}
			writeEnvelope(w, r, st, 0, "ok", data, nil)
		})
		r.Post("/sessions/{sid}:stop", func(w http.ResponseWriter, r *http.Request) {
			p, ok := principal(w, r, userFromReq)
			if !ok {
				return
			}
			raw, _ := io.ReadAll(io.LimitReader(r.Body, 64<<10))
			data, err := svc.StopSession(r.Context(), p, cleanSID(r), raw)
			if err != nil {
				writeServiceErr(w, r, err)
				return
			}
			writeEnvelope(w, r, http.StatusOK, 0, "ok", data, nil)
		})
		r.Post("/sessions/{sid}/outbox:withdraw", func(w http.ResponseWriter, r *http.Request) {
			p, ok := principal(w, r, userFromReq)
			if !ok {
				return
			}
			raw, _ := io.ReadAll(io.LimitReader(r.Body, 64<<10))
			data, err := svc.WithdrawOutbox(r.Context(), p, cleanSID(r), raw)
			if err != nil {
				writeServiceErr(w, r, err)
				return
			}
			writeEnvelope(w, r, http.StatusOK, 0, "ok", data, nil)
		})
		r.Get("/drafts", func(w http.ResponseWriter, r *http.Request) {
			p, ok := principal(w, r, userFromReq)
			if !ok {
				return
			}
			data, err := svc.ListDrafts(r.Context(), p, r.URL.Query().Get("scope_type"), r.URL.Query().Get("session_id"))
			if err != nil {
				writeServiceErr(w, r, err)
				return
			}
			writeEnvelope(w, r, http.StatusOK, 0, "ok", data, nil)
		})
	})
	return r
}

const collabMaxBody = 8 << 20 // 8MiB (client_yjs_update up to 2MiB base64 + content)

func cleanSID(r *http.Request) string {
	sid := chi.URLParam(r, "sid")
	if idx := strings.LastIndex(sid, ":"); idx >= 0 {
		suffix := sid[idx:]
		switch suffix {
		case ":stop":
			return sid[:idx]
		}
	}
	return sid
}

func principal(w http.ResponseWriter, r *http.Request, ufr UserFromRequest) (tenancy.Principal, bool) {
	if ufr == nil {
		writeEnvelope(w, r, 401, 40101, "authentication required", nil, nil)
		return tenancy.Principal{}, false
	}
	p, ok := ufr(r)
	if !ok || p.UserID == "" {
		writeEnvelope(w, r, 401, 40101, "authentication required", nil, nil)
		return tenancy.Principal{}, false
	}
	return p, true
}

func writeServiceErr(w http.ResponseWriter, r *http.Request, err error) {
	var se *ServiceError
	if !errors.As(err, &se) {
		se = &ServiceError{HTTPStatus: 500, Code: 50001, Msg: "internal error"}
	}
	// Include data payload on structured delivery state errors when present.
	writeEnvelope(w, r, se.HTTPStatus, se.Code, se.Msg, nil, se.Details)
}

func writeEnvelope(w http.ResponseWriter, r *http.Request, status, code int, msg string, data any, details map[string]any) {
	reqID := strings.TrimSpace(r.Header.Get("X-Request-ID"))
	if reqID == "" || len(reqID) > 128 {
		reqID = "gw_prompt"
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
