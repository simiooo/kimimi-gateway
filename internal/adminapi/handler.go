package adminapi

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/go-chi/chi/v5"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/protocol"
)

type UserFromRequest func(*http.Request) (tenancy.Principal, bool)

func NewHandler(svc *Service, userFromReq UserFromRequest) http.Handler {
	r := chi.NewRouter()
	r.Route("/api/v1", func(r chi.Router) {
		r.Get("/admin/overview", wrap(svc, userFromReq, handleOverview))
		r.Get("/admin/process", wrap(svc, userFromReq, handleProcessGet))
		r.Get("/admin/process/logs", wrap(svc, userFromReq, handleProcessLogs))
		r.Post("/admin/process:start", wrap(svc, userFromReq, handleProcessStart))
		r.Post("/admin/process:stop", wrap(svc, userFromReq, handleProcessStop))
		r.Post("/admin/process:restart", wrap(svc, userFromReq, handleProcessRestart))
		r.Get("/admin/connections", wrap(svc, userFromReq, handleConnections))
		r.Get("/admin/events", wrap(svc, userFromReq, handleEvents))
		r.Get("/admin/queues", wrap(svc, userFromReq, handleQueues))
		r.Get("/admin/connections/{conn_id}:disconnect", wrap(svc, userFromReq, handleDisconnect))
		r.Post("/admin/connections/{conn_id}:disconnect", wrap(svc, userFromReq, handleDisconnect))
		r.Post("/admin/diagnostics:export", wrap(svc, userFromReq, handleDiagExport))
		r.Get("/admin/diagnostics/{id}/download", handleDiagDownload(svc, userFromReq))
		r.Post("/admin/sessions/{session_id}:resubscribe", wrap(svc, userFromReq, handleResubscribe))
		r.Post("/admin/queues/{river_job_id}:retry", wrap(svc, userFromReq, handleRiverRetry))
		r.Post("/jobs:query", wrap(svc, userFromReq, handleJobsQuery))
		r.Post("/jobs/{job_id}:cancel", wrap(svc, userFromReq, handleJobCancel))
		r.Post("/jobs/{job_id}:retry", wrap(svc, userFromReq, handleJobRetry))
		r.Get("/outbox/{prompt_id}", wrap(svc, userFromReq, handleOutboxGet))
	})
	return r
}

// Chi matches colon-suffixed literals like `{conn_id}:disconnect` by capturing
// the whole `xxx:disconnect` segment into conn_id. Strip suffix defensively so
// both chi routing behaviors work.
func cleanParam(r *http.Request, key string) string {
	v := chi.URLParam(r, key)
	if idx := strings.LastIndex(v, ":"); idx > 0 {
		switch v[idx:] {
		case ":disconnect", ":resubscribe", ":retry", ":cancel":
			return v[:idx]
		}
	}
	return v
}

func principalOf(w http.ResponseWriter, r *http.Request, ufr UserFromRequest) (tenancy.Principal, bool) {
	if ufr == nil {
		writeErr(w, r, &ServiceError{HTTPStatus: 401, Code: 40101, Msg: "authentication required"})
		return tenancy.Principal{}, false
	}
	p, ok := ufr(r)
	if !ok || p.UserID == "" {
		writeErr(w, r, &ServiceError{HTTPStatus: 401, Code: 40101, Msg: "authentication required"})
		return tenancy.Principal{}, false
	}
	return p, true
}

type endpointResult struct {
	status  int
	data    any
	headers map[string]string
	raw     []byte
}

type svcFn func(r *http.Request, svc *Service, p tenancy.Principal) (*endpointResult, error)

func wrap(svc *Service, ufr UserFromRequest, fn svcFn) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		p, ok := principalOf(w, r, ufr)
		if !ok {
			return
		}
		res, err := fn(r, svc, p)
		if err != nil {
			writeErr(w, r, err)
			return
		}
		if res.status == 0 {
			res.status = http.StatusOK
		}
		for k, v := range res.headers {
			w.Header().Set(k, v)
		}
		if res.raw != nil {
			w.WriteHeader(res.status)
			_, _ = w.Write(res.raw)
			return
		}
		writeJSONEnvelope(w, r, res.status, protocol.CodeSuccess, "ok", res.data, nil)
	}
}

func handleOverview(r *http.Request, svc *Service, p tenancy.Principal) (*endpointResult, error) {
	d, err := svc.Overview(r.Context(), p)
	return &endpointResult{data: d}, err
}

func handleProcessGet(r *http.Request, svc *Service, p tenancy.Principal) (*endpointResult, error) {
	d, err := svc.ProcessInfo(p)
	return &endpointResult{data: d}, err
}

func handleProcessLogs(r *http.Request, svc *Service, p tenancy.Principal) (*endpointResult, error) {
	tail, _ := strconv.Atoi(r.URL.Query().Get("tail"))
	d, err := svc.ProcessLogs(p, tail)
	return &endpointResult{data: d}, err
}

func handleProcessStart(r *http.Request, svc *Service, p tenancy.Principal) (*endpointResult, error) {
	st, d200, d202, err := svc.StartProcess(r.Context(), p)
	if err != nil {
		return nil, err
	}
	if st == 202 {
		return &endpointResult{status: 202, data: d202}, nil
	}
	return &endpointResult{status: st, data: d200}, nil
}

func readGrace(r *http.Request) int {
	b, _ := io.ReadAll(io.LimitReader(r.Body, 4096))
	var m map[string]any
	_ = json.Unmarshal(b, &m)
	if v, ok := m["grace_period_sec"].(float64); ok {
		return int(v)
	}
	return 0
}

func handleProcessStop(r *http.Request, svc *Service, p tenancy.Principal) (*endpointResult, error) {
	st, d200, d202, err := svc.StopProcess(r.Context(), p, readGrace(r))
	if err != nil {
		return nil, err
	}
	if st == 202 {
		return &endpointResult{status: 202, data: d202}, nil
	}
	return &endpointResult{status: st, data: d200}, nil
}

func handleProcessRestart(r *http.Request, svc *Service, p tenancy.Principal) (*endpointResult, error) {
	b, _ := io.ReadAll(io.LimitReader(r.Body, 4096))
	var m map[string]any
	_ = json.Unmarshal(b, &m)
	grace := 0
	if v, ok := m["grace_period_sec"].(float64); ok {
		grace = int(v)
	}
	allow, _ := m["allow_interrupt_running"].(bool)
	st, d200, d202, err := svc.RestartProcess(r.Context(), p, grace, allow)
	if err != nil {
		return nil, err
	}
	if st == 202 {
		return &endpointResult{status: 202, data: d202}, nil
	}
	return &endpointResult{status: st, data: d200}, nil
}

func handleConnections(r *http.Request, svc *Service, p tenancy.Principal) (*endpointResult, error) {
	d, err := svc.Connections(r.Context(), p)
	return &endpointResult{data: d}, err
}

func handleDisconnect(r *http.Request, svc *Service, p tenancy.Principal) (*endpointResult, error) {
	b, _ := io.ReadAll(io.LimitReader(r.Body, 4096))
	var m map[string]any
	_ = json.Unmarshal(b, &m)
	revoke, _ := m["revoke_refresh_tokens"].(bool)
	d, err := svc.DisconnectConnection(r.Context(), p, cleanParam(r, "conn_id"), revoke)
	return &endpointResult{data: d}, err
}

func handleEvents(r *http.Request, svc *Service, p tenancy.Principal) (*endpointResult, error) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	before, _ := strconv.ParseInt(r.URL.Query().Get("before_id"), 10, 64)
	d, err := svc.ListEvents(p, limit, before)
	return &endpointResult{data: d}, err
}

func handleDiagExport(r *http.Request, svc *Service, p tenancy.Principal) (*endpointResult, error) {
	d, err := svc.ExportDiagnostics(r.Context(), p)
	return &endpointResult{data: d}, err
}

func handleDiagDownload(svc *Service, ufr UserFromRequest) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		p, ok := principalOf(w, r, ufr)
		if !ok {
			return
		}
		id := chi.URLParam(r, "id")
		b, err := svc.DownloadDiagnostics(p, id)
		if err != nil {
			writeErr(w, r, err)
			return
		}
		w.Header().Set("Content-Type", "application/zip")
		w.Header().Set("Content-Disposition", `attachment; filename="diagnostics-`+id+`.zip"`)
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(b)
	}
}

func handleResubscribe(r *http.Request, svc *Service, p tenancy.Principal) (*endpointResult, error) {
	d, err := svc.ResubscribeSession(r.Context(), p, cleanParam(r, "session_id"))
	return &endpointResult{data: d}, err
}

func handleQueues(r *http.Request, svc *Service, p tenancy.Principal) (*endpointResult, error) {
	d, err := svc.ListQueues(r.Context(), p)
	return &endpointResult{data: d}, err
}

func handleRiverRetry(r *http.Request, svc *Service, p tenancy.Principal) (*endpointResult, error) {
	id, err := strconv.ParseInt(cleanParam(r, "river_job_id"), 10, 64)
	if err != nil {
		return nil, &ServiceError{HTTPStatus: 400, Code: 40001, Msg: "river_job_id must be integer"}
	}
	d, e := svc.RetryRiverJob(r.Context(), p, id)
	return &endpointResult{data: d}, e
}

func handleJobsQuery(r *http.Request, svc *Service, p tenancy.Principal) (*endpointResult, error) {
	b, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	var req struct {
		JobIDs []string `json:"job_ids"`
	}
	if err := json.Unmarshal(b, &req); err != nil {
		return nil, &ServiceError{HTTPStatus: 400, Code: 40001, Msg: "invalid JSON body"}
	}
	d, err := svc.QueryJobs(r.Context(), p, req.JobIDs)
	return &endpointResult{data: d}, err
}

func handleJobCancel(r *http.Request, svc *Service, p tenancy.Principal) (*endpointResult, error) {
	d, err := svc.CancelJob(r.Context(), p, cleanParam(r, "job_id"))
	return &endpointResult{data: d}, err
}

func handleJobRetry(r *http.Request, svc *Service, p tenancy.Principal) (*endpointResult, error) {
	d, err := svc.RetryJob(r.Context(), p, cleanParam(r, "job_id"))
	return &endpointResult{data: d}, err
}

func handleOutboxGet(r *http.Request, svc *Service, p tenancy.Principal) (*endpointResult, error) {
	d, err := svc.GetOutboxPrompt(r.Context(), p, cleanParam(r, "prompt_id"))
	return &endpointResult{data: d}, err
}

func writeErr(w http.ResponseWriter, r *http.Request, err error) {
	var se *ServiceError
	if !errors.As(err, &se) {
		se = &ServiceError{HTTPStatus: http.StatusInternalServerError, Code: 50001, Msg: "internal error"}
	}
	writeJSONEnvelope(w, r, se.HTTPStatus, se.Code, se.Msg, nil, se.Details)
}

func writeJSONEnvelope(w http.ResponseWriter, r *http.Request, status, code int, msg string, data any, details map[string]any) {
	reqID := strings.TrimSpace(r.Header.Get("X-Request-ID"))
	if reqID == "" || len(reqID) > 128 {
		reqID = "gw_" + randHex(6)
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
