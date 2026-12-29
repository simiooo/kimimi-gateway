package adminapi

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/simiooo/kimimi-gateway/internal/supervisor"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/uptrace/bun"
)

type ServiceError struct {
	HTTPStatus int
	Code       int
	Msg        string
	Details    map[string]any
}

func (e *ServiceError) Error() string { return e.Msg }

type Service struct {
	cfg       Config
	events    *EventRing
	jobs      *JobRegistry
	startedAt time.Time

	diagMu      sync.Mutex
	diagTimes   []time.Time
	diagPacks   map[string]diagPack
	procOpMu    sync.Mutex
	upstreamCnt func() (int, int) // online clients, active session subscriptions (optional via Connections)
}

type diagPack struct {
	data      []byte
	expiresAt time.Time
}

func NewService(cfg Config) *Service {
	now := time.Now()
	if cfg.StartedAt.IsZero() {
		startedAt := now
		cfg.StartedAt = startedAt
	}
	capHint := cfg.EventBuffer
	if capHint <= 0 {
		capHint = 2000
	}
	return &Service{
		cfg:       cfg,
		events:    NewEventRing(capHint),
		jobs:      NewJobRegistry(),
		startedAt: cfg.StartedAt,
		diagPacks: make(map[string]diagPack),
	}
}

func (s *Service) Events() *EventRing { return s.events }
func (s *Service) Jobs() *JobRegistry { return s.jobs }
func (s *Service) Close()             { s.events.Close() }

func requireAdmin(p tenancy.Principal) error {
	if !p.IsAdmin() {
		return &ServiceError{HTTPStatus: 403, Code: 42010, Msg: "system administrator role required", Details: map[string]any{"reason": "ADMIN_REQUIRED"}}
	}
	return nil
}

func (s *Service) EventBus() *EventRing { return s.events }

// ProcessState mapping supervisor.State -> contract enum.
func mapProcessState(st supervisor.State) string {
	switch st {
	case supervisor.StateRunning, supervisor.StateExternal:
		return "active"
	case supervisor.StateStarting:
		return "starting"
	case supervisor.StateStopping:
		return "stopping"
	case supervisor.StateRestarting:
		return "restarting"
	case supervisor.StateFused:
		return "failed"
	default:
		return "inactive"
	}
}

func probeStatus(ok bool, checkedMs int64, msg string) map[string]any {
	state := "failing"
	if ok {
		state = "passing"
	}
	if checkedMs == 0 {
		state = "unknown"
	}
	return map[string]any{"state": state, "last_checked_at_ms": checkedMs, "message": msg}
}

func (s *Service) processInfo() map[string]any {
	if s.cfg.Supervisor == nil {
		return map[string]any{
			"state": "inactive", "mode": "external",
			"probes": map[string]any{"liveness": probeStatus(false, 0, "supervisor not configured")},
		}
	}
	st := s.cfg.Supervisor.Status()
	nowMs := time.Now().UnixMilli()
	var uptime int64
	startedStr := ""
	if !st.StartedAt.IsZero() {
		uptime = int64(time.Since(st.StartedAt).Seconds())
		if uptime < 0 {
			uptime = 0
		}
		startedStr = st.StartedAt.UTC().Format(time.RFC3339)
	}
	mode := string(st.Mode)
	if mode == "" {
		mode = "external"
	}
	pi := map[string]any{
		"state":         mapProcessState(st.State),
		"mode":          mode,
		"pid":           st.PID,
		"started_at":    startedStr,
		"uptime_sec":    uptime,
		"restart_total": st.RestartCountWindow,
		"probes": map[string]any{
			"startup":   probeStatus(st.ServerTokenLoaded, nowMs, ""),
			"liveness":  probeStatus(st.PID > 0 || st.Mode == supervisor.ModeExternal, nowMs, ""),
			"readiness": probeStatus(st.Ready, nowMs, st.LastError),
		},
	}
	if st.LastExitReason != "" {
		pi["last_exit"] = map[string]any{"stderr_tail": redact(st.LastExitReason)}
	}
	if s.cfg.UpstreamInfo != nil {
		pi["upstream"] = s.cfg.UpstreamInfo()
	}
	return pi
}

var (
	reTokenFrag = regexp.MustCompile(`(?i)(#token=)[^\s]+`)
	reBearer    = regexp.MustCompile(`(?i)(bearer\s+)[A-Za-z0-9._~+/=-]+`)
	reAPIKey    = regexp.MustCompile(`(?i)(api[_-]?key["'\s:=]+)[A-Za-z0-9._-]{8,}`)
)

func redact(s string) string {
	s = reTokenFrag.ReplaceAllString(s, "${1}***")
	s = reBearer.ReplaceAllString(s, "${1}***")
	s = reAPIKey.ReplaceAllString(s, "${1}***")
	return s
}

func (s *Service) Overview(ctx context.Context, p tenancy.Principal) (map[string]any, error) {
	admin := p.IsAdmin()
	var backlog, failed int
	if s.cfg.DB != nil {
		_ = s.cfg.DB.NewRaw(`SELECT COUNT(*) FROM outbox_prompts WHERE delivery_state IN ('pending','dispatching','withdraw_requested')`).Scan(ctx, &backlog)
		_ = s.cfg.DB.NewRaw(`SELECT COUNT(*) FROM outbox_prompts WHERE delivery_state = 'failed'`).Scan(ctx, &failed)
	}
	var onlineClients int
	if s.cfg.Connections != nil {
		onlineClients = len(s.cfg.Connections.ListConnections())
	}
	start := s.startedAt
	gw := map[string]any{
		"version":     s.cfg.GatewayVersion,
		"instance_id": s.cfg.InstanceID,
		"uptime_sec":  int64(time.Since(start).Seconds()),
	}
	out := map[string]any{
		"gateway":        gw,
		"online_clients": onlineClients,
	}
	if admin {
		pi := s.processInfo()
		out["process"] = pi
		out["outbox_backlog"] = backlog
		out["outbox_failed"] = failed
		if s.cfg.DataDir != "" {
			if fi, err := os.Stat(s.cfg.DataDir); err == nil {
				_ = fi
			}
			out["db_size_mb"] = dirSizeMB(s.cfg.DataDir)
		}
		if s.cfg.CacheDir != "" {
			out["cache_size_mb"] = dirSizeMB(s.cfg.CacheDir)
		}
		if s.cfg.DiskAvailMB != nil {
			out["disk_available_mb"] = s.cfg.DiskAvailMB()
		}
	}
	_ = ctx
	return out, nil
}

func dirSizeMB(dir string) float64 {
	var total int64
	_ = filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if strings.HasSuffix(path, ".sqlite") || strings.HasSuffix(path, ".sqlite-wal") || strings.HasSuffix(path, ".sqlite-shm") || strings.HasSuffix(path, ".db") {
			if info, err := d.Info(); err == nil {
				total += info.Size()
			}
		}
		return nil
	})
	return float64(total) / (1024.0 * 1024.0)
}

func (s *Service) ProcessInfo(p tenancy.Principal) (map[string]any, error) {
	if err := requireAdmin(p); err != nil {
		return nil, err
	}
	return s.processInfo(), nil
}

func (s *Service) ProcessLogs(p tenancy.Principal, tail int) (map[string]any, error) {
	if err := requireAdmin(p); err != nil {
		return nil, err
	}
	if tail <= 0 {
		tail = 200
	}
	if tail > 2000 {
		tail = 2000
	}
	raw := []string{}
	if s.cfg.Supervisor != nil {
		raw = s.cfg.Supervisor.Logs(tail)
	}
	nowMs := time.Now().UnixMilli()
	lines := make([]map[string]any, 0, len(raw))
	for _, l := range raw {
		lines = append(lines, map[string]any{"ts_ms": nowMs, "level": "info", "source": "process", "line": redact(l)})
	}
	return map[string]any{"lines": lines}, nil
}

// runProcessOp runs fn async tracked in JobRegistry and returns (done, info, jobID).
func (s *Service) runProcessOp(kind, userID string, timeout time.Duration, fn func(ctx context.Context) error) (bool, map[string]any, string, error) {
	jobID := "proc_" + kind + "_" + randHex(6)
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	s.jobs.Create(jobID, kind, userID, "", fn, cancel)

	s.procOpMu.Lock()
	// Serialize process lifecycle ops to avoid supervisor ErrOperationInProgress.
	go func() {
		defer cancel()
		defer s.procOpMu.Unlock()
		err := fn(ctx)
		if err != nil {
			code := 50001
			reason := "PROCESS_OPERATION_FAILED"
			var be *supervisor.BusyError
			if errors.As(err, &be) {
				code = 40901
				reason = "PROCESS_BUSY"
			} else if errors.Is(err, supervisor.ErrExternalManaged) {
				code = 40910
				reason = "EXTERNAL_PROCESS_NOT_MANAGED"
			}
			s.jobs.Update(jobID, "failed", nil, map[string]any{"code": code, "message": redact(err.Error()), "reason": reason})
			s.events.Add(GovernanceEvent{Type: "process." + kind + ".failed", UserID: userID, Summary: redact(err.Error())})
			return
		}
		s.jobs.Update(jobID, "succeeded", map[string]any{"state": string(s.cfg.Supervisor.Status().State)}, nil)
		s.events.Add(GovernanceEvent{Type: "process." + kind + ".succeeded", UserID: userID})
	}()

	// Fast path: wait up to 3s for completion.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		info, _ := s.jobs.Get(jobID)
		if info.State == "succeeded" {
			return true, nil, jobID, nil
		}
		if info.State == "failed" {
			details := map[string]any{}
			if info.Error != nil {
				if r, ok := info.Error["reason"].(string); ok {
					details["reason"] = r
				}
				if msg, ok := info.Error["message"].(string); ok {
					details["message"] = msg
				}
			}
			if details["reason"] == "PROCESS_BUSY" {
				if s.cfg.BusySessions != nil {
					details["busy_sessions"] = s.cfg.BusySessions(ctxBackgroundShort())
				}
			}
			return false, nil, jobID, &ServiceError{HTTPStatus: 409, Code: 40901, Msg: "process operation failed: see details", Details: details}
		}
		time.Sleep(25 * time.Millisecond)
	}
	return false, nil, jobID, nil
}

func ctxBackgroundShort() context.Context { return context.Background() }

func (s *Service) StartProcess(ctx context.Context, p tenancy.Principal) (int, map[string]any, map[string]any, error) {
	if err := requireAdmin(p); err != nil {
		return 0, nil, nil, err
	}
	if s.cfg.Supervisor == nil {
		return 0, nil, nil, &ServiceError{HTTPStatus: 503, Code: 50301, Msg: "supervisor not configured"}
	}
	done, _, jobID, err := s.runProcessOp("process.start", p.UserID, 60*time.Second, func(c context.Context) error {
		err := s.cfg.Supervisor.Start(c)
		if errors.Is(err, supervisor.ErrOperationInProgress) {
			return nil
		}
		return err
	})
	if err != nil {
		return 0, nil, nil, err
	}
	if done {
		return 200, s.processInfo(), nil, nil
	}
	return 202, nil, map[string]any{"state": "starting", "job_id": jobID, "process": s.processInfo()}, nil
}

func (s *Service) StopProcess(ctx context.Context, p tenancy.Principal, graceSec int) (int, map[string]any, map[string]any, error) {
	if err := requireAdmin(p); err != nil {
		return 0, nil, nil, err
	}
	if s.cfg.Supervisor == nil {
		return 0, nil, nil, &ServiceError{HTTPStatus: 503, Code: 50301, Msg: "supervisor not configured"}
	}
	timeout := 30 * time.Second
	if graceSec > 0 {
		timeout = time.Duration(graceSec)*time.Second + 5*time.Second
	}
	done, _, jobID, err := s.runProcessOp("process.stop", p.UserID, timeout, func(c context.Context) error {
		err := s.cfg.Supervisor.Stop(c, false)
		if errors.Is(err, supervisor.ErrOperationInProgress) {
			return nil
		}
		return err
	})
	if err != nil {
		return 0, nil, nil, err
	}
	if done {
		return 200, s.processInfo(), nil, nil
	}
	return 202, nil, map[string]any{"state": "stopping", "job_id": jobID, "process": s.processInfo()}, nil
}

func (s *Service) RestartProcess(ctx context.Context, p tenancy.Principal, graceSec int, allowInterrupt bool) (int, map[string]any, map[string]any, error) {
	if err := requireAdmin(p); err != nil {
		return 0, nil, nil, err
	}
	if s.cfg.Supervisor == nil {
		return 0, nil, nil, &ServiceError{HTTPStatus: 503, Code: 50301, Msg: "supervisor not configured"}
	}
	timeout := 60 * time.Second
	if graceSec > 0 {
		timeout = time.Duration(graceSec)*time.Second + 45*time.Second
	}
	done, _, jobID, err := s.runProcessOp("process.restart", p.UserID, timeout, func(c context.Context) error {
		err := s.cfg.Supervisor.Restart(c, supervisor.RestartOptions{Force: allowInterrupt})
		if errors.Is(err, supervisor.ErrOperationInProgress) {
			return nil
		}
		return err
	})
	if err != nil {
		return 0, nil, nil, err
	}
	if done {
		return 200, s.processInfo(), nil, nil
	}
	return 202, nil, map[string]any{"state": "restarting", "job_id": jobID, "process": s.processInfo()}, nil
}

func (s *Service) Connections(ctx context.Context, p tenancy.Principal) (map[string]any, error) {
	if err := requireAdmin(p); err != nil {
		return nil, err
	}
	conns := []ConnectionInfo{}
	if s.cfg.Connections != nil {
		conns = s.cfg.Connections.ListConnections()
		if conns == nil {
			conns = []ConnectionInfo{}
		}
	}
	return map[string]any{"connections": conns}, nil
}

func (s *Service) DisconnectConnection(ctx context.Context, p tenancy.Principal, connID string, revokeTokens bool) (map[string]any, error) {
	if err := requireAdmin(p); err != nil {
		return nil, err
	}
	if strings.TrimSpace(connID) == "" {
		return nil, &ServiceError{HTTPStatus: 400, Code: 40001, Msg: "conn_id required"}
	}
	disconnected := false
	userID := ""
	if s.cfg.Connections != nil {
		for _, c := range s.cfg.Connections.ListConnections() {
			if c.ConnID == connID {
				userID = c.UserID
				break
			}
		}
		disconnected = s.cfg.Connections.Disconnect(connID, "admin_disconnect")
	}
	revoked := false
	if revokeTokens && userID != "" && s.cfg.RevokeUserSessions != nil {
		if err := s.cfg.RevokeUserSessions(ctx, userID); err == nil {
			revoked = true
		}
	}
	s.events.Add(GovernanceEvent{Type: "admin.connection_disconnected", UserID: p.UserID, Summary: "disconnected " + connID, Data: map[string]any{"conn_id": connID}})
	return map[string]any{"conn_id": connID, "disconnected": disconnected, "revoked_refresh_tokens": revoked}, nil
}

func (s *Service) ListEvents(p tenancy.Principal, limit int, beforeID int64) (map[string]any, error) {
	if err := requireAdmin(p); err != nil {
		return nil, err
	}
	evs, next := s.events.List(limit, beforeID)
	return map[string]any{"events": evs, "next_before_id": next}, nil
}

func (s *Service) ExportDiagnostics(ctx context.Context, p tenancy.Principal) (map[string]any, error) {
	if err := requireAdmin(p); err != nil {
		return nil, err
	}
	now := time.Now()
	s.diagMu.Lock()
	// Prune rate limit window (5 min, max 2) and expired packs.
	cutoff := now.Add(-5 * time.Minute)
	kept := s.diagTimes[:0]
	for _, t := range s.diagTimes {
		if t.After(cutoff) {
			kept = append(kept, t)
		}
	}
	s.diagTimes = kept
	if len(s.diagTimes) >= 2 {
		s.diagMu.Unlock()
		return nil, &ServiceError{HTTPStatus: 429, Code: 42900, Msg: "diagnostics export rate limit exceeded (2 per 5 minutes)", Details: map[string]any{"reason": "RATE_LIMITED"}}
	}
	for id, pk := range s.diagPacks {
		if now.After(pk.expiresAt) {
			delete(s.diagPacks, id)
		}
	}
	s.diagTimes = append(s.diagTimes, now)
	s.diagMu.Unlock()

	buf, err := s.buildDiagnosticsZip(ctx, p)
	if err != nil {
		return nil, &ServiceError{HTTPStatus: 500, Code: 50001, Msg: "failed to build diagnostics archive"}
	}
	id := "diag_" + randHex(8)
	expires := now.Add(10 * time.Minute)
	s.diagMu.Lock()
	s.diagPacks[id] = diagPack{data: buf.Bytes(), expiresAt: expires}
	s.diagMu.Unlock()
	return map[string]any{
		"id": id, "download_url": "/api/v1/admin/diagnostics/" + id + "/download", "expires_at_ms": expires.UnixMilli(),
	}, nil
}

func (s *Service) buildDiagnosticsZip(ctx context.Context, p tenancy.Principal) (*bytes.Buffer, error) {
	buf := &bytes.Buffer{}
	zw := zip.NewWriter(buf)
	writeFile := func(name string, v any) error {
		w, err := zw.Create(name)
		if err != nil {
			return err
		}
		b, err := json.MarshalIndent(v, "", "  ")
		if err != nil {
			return err
		}
		_, err = w.Write(b)
		return err
	}
	overview, _ := s.Overview(ctx, p)
	_ = writeFile("overview.json", overview)
	if s.cfg.Supervisor != nil {
		st := s.cfg.Supervisor.Status()
		_ = writeFile("process_status.json", map[string]any{
			"state": st.State, "mode": st.Mode, "pid": st.PID, "ready": st.Ready, "fused": st.Fused,
			"last_exit_reason": redact(st.LastExitReason), "last_error": redact(st.LastError),
		})
		logs := s.cfg.Supervisor.Logs(200)
		for i := range logs {
			logs[i] = redact(logs[i])
		}
		_ = writeFile("process_logs.json", map[string]any{"lines": logs})
	}
	evs, _ := s.events.List(500, 0)
	_ = writeFile("events.json", evs)
	jobs, _ := s.ListQueuesRaw(ctx)
	_ = writeFile("queues.json", jobs)
	_ = writeFile("manifest.json", map[string]any{
		"gateway_version": s.cfg.GatewayVersion, "instance_id": s.cfg.InstanceID, "generated_at_ms": time.Now().UnixMilli(),
		"redaction": "tokens, bearer headers and api keys redacted",
	})
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf, nil
}

func (s *Service) DownloadDiagnostics(p tenancy.Principal, id string) ([]byte, error) {
	if err := requireAdmin(p); err != nil {
		return nil, err
	}
	s.diagMu.Lock()
	pk, ok := s.diagPacks[id]
	if ok && time.Now().After(pk.expiresAt) {
		delete(s.diagPacks, id)
		ok = false
	}
	s.diagMu.Unlock()
	if !ok {
		return nil, &ServiceError{HTTPStatus: 404, Code: 40404, Msg: "diagnostics archive not found or expired"}
	}
	return pk.data, nil
}

func (s *Service) ResubscribeSession(ctx context.Context, p tenancy.Principal, sessionID string) (map[string]any, error) {
	if err := requireAdmin(p); err != nil {
		return nil, err
	}
	if strings.TrimSpace(sessionID) == "" {
		return nil, &ServiceError{HTTPStatus: 400, Code: 40001, Msg: "session_id required"}
	}
	if s.cfg.Resubscribe != nil {
		if err := s.cfg.Resubscribe(ctx, sessionID); err != nil {
			return nil, &ServiceError{HTTPStatus: 502, Code: 50201, Msg: "resubscribe failed: " + redact(err.Error())}
		}
	}
	s.events.Add(GovernanceEvent{Type: "admin.resubscribe", UserID: p.UserID, SessionID: sessionID})
	return map[string]any{"session_id": sessionID, "resubscribed": true}, nil
}

func riverJobInfo(j *rivertype.JobRow) map[string]any {
	errs := make([]string, 0, len(j.Errors))
	for _, e := range j.Errors {
		errs = append(errs, redact(e.Error))
	}
	var sched string
	if !j.ScheduledAt.IsZero() {
		sched = j.ScheduledAt.UTC().Format(time.RFC3339)
	}
	preview := string(j.EncodedArgs)
	if len(preview) > 512 {
		preview = preview[:512]
	}
	preview = redact(preview)
	return map[string]any{
		"river_job_id": j.ID, "kind": j.Kind, "state": string(j.State), "queue": j.Queue,
		"attempt": j.Attempt, "max_attempts": j.MaxAttempts, "errors": errs,
		"created_at": j.CreatedAt.UTC().Format(time.RFC3339), "scheduled_at": sched, "args_preview": preview,
	}
}

func (s *Service) ListQueuesRaw(ctx context.Context) (map[string]any, error) {
	if s.cfg.River == nil {
		return map[string]any{"queues": []any{}, "failed_jobs": []any{}}, nil
	}
	qRes, err := s.cfg.River.QueueList(ctx, river.NewQueueListParams().First(100))
	if err != nil {
		return nil, err
	}
	type counts struct {
		available, pending, running, retryable, scheduled, failed, completed int
	}
	byQueue := map[string]*counts{}
	ensure := func(name string) *counts {
		if byQueue[name] == nil {
			byQueue[name] = &counts{}
		}
		return byQueue[name]
	}
	for _, q := range qRes.Queues {
		_ = ensure(q.Name)
	}
	// Aggregate job states per queue (bounded scan 500).
	jRes, err := s.cfg.River.JobList(ctx, river.NewJobListParams().First(500))
	if err == nil && jRes != nil {
		for _, j := range jRes.Jobs {
			c := ensure(j.Queue)
			switch j.State {
			case rivertype.JobStateAvailable:
				c.available++
			case rivertype.JobStatePending:
				c.pending++
			case rivertype.JobStateRunning:
				c.running++
			case rivertype.JobStateRetryable:
				c.retryable++
			case rivertype.JobStateScheduled:
				c.scheduled++
			case rivertype.JobStateCompleted:
				c.completed++
			}
		}
	}
	fRes, ferr := s.cfg.River.JobList(ctx, river.NewJobListParams().States(rivertype.JobStateDiscarded).First(50))
	failedJobs := []map[string]any{}
	if ferr == nil && fRes != nil {
		for _, j := range fRes.Jobs {
			ensure(j.Queue).failed++
			failedJobs = append(failedJobs, riverJobInfo(j))
		}
	}
	queues := make([]map[string]any, 0, len(byQueue))
	for name, c := range byQueue {
		queues = append(queues, map[string]any{
			"name": name, "available": c.available, "pending": c.pending, "running": c.running,
			"retryable": c.retryable, "scheduled": c.scheduled, "failed": c.failed, "completed": c.completed,
		})
	}
	if queues == nil {
		queues = []map[string]any{}
	}
	return map[string]any{"queues": queues, "failed_jobs": failedJobs}, nil
}

func (s *Service) ListQueues(ctx context.Context, p tenancy.Principal) (map[string]any, error) {
	if err := requireAdmin(p); err != nil {
		return nil, err
	}
	return s.ListQueuesRaw(ctx)
}

func (s *Service) RetryRiverJob(ctx context.Context, p tenancy.Principal, riverJobID int64) (map[string]any, error) {
	if err := requireAdmin(p); err != nil {
		return nil, err
	}
	if riverJobID <= 0 {
		return nil, &ServiceError{HTTPStatus: 400, Code: 40001, Msg: "river_job_id must be positive"}
	}
	if s.cfg.River == nil {
		return nil, &ServiceError{HTTPStatus: 503, Code: 50301, Msg: "river not configured"}
	}
	row, err := s.cfg.River.JobRetry(ctx, riverJobID)
	if err != nil {
		return nil, &ServiceError{HTTPStatus: 409, Code: 40901, Msg: "river job retry failed: " + redact(err.Error())}
	}
	s.events.Add(GovernanceEvent{Type: "admin.river_job_retried", UserID: p.UserID, Data: map[string]any{"river_job_id": riverJobID}})
	return map[string]any{"river_job_id": riverJobID, "retried": true, "state": string(row.State)}, nil
}

// QueryJobs queries JobRegistry async jobs and numeric River job IDs.
func (s *Service) QueryJobs(ctx context.Context, p tenancy.Principal, ids []string) (map[string]any, error) {
	if len(ids) == 0 {
		return nil, &ServiceError{HTTPStatus: 400, Code: 40001, Msg: "job_ids is required"}
	}
	if len(ids) > 200 {
		return nil, &ServiceError{HTTPStatus: 400, Code: 40001, Msg: "job_ids exceeds limit of 200"}
	}
	found, _ := s.jobs.Many(ids)
	jobsOut := make([]JobInfo, 0, len(found))
	missing := make([]string, 0)
	for _, id := range ids {
		if ji, ok := found[id]; ok {
			if !p.IsAdmin() && ji.UserID != "" && ji.UserID != p.UserID {
				missing = append(missing, id)
				continue
			}
			jobsOut = append(jobsOut, ji)
			continue
		}
		// Try numeric river job ID.
		if s.cfg.River != nil {
			var rid int64
			if _, err := fmt.Sscanf(id, "%d", &rid); err == nil && rid > 0 {
				if row, err := s.cfg.River.JobGet(ctx, rid); err == nil && row != nil {
					jobsOut = append(jobsOut, riverRowToJobInfo(row))
					continue
				}
			}
		}
		missing = append(missing, id)
	}
	return map[string]any{"jobs": jobsOut, "missing_job_ids": missing}, nil
}

func riverRowToJobInfo(row *rivertype.JobRow) JobInfo {
	return JobInfo{
		JobID: fmt.Sprint(row.ID), Kind: row.Kind, State: mapRiverState(row.State),
		CreatedAt: row.CreatedAt.UTC().Format(time.RFC3339), UpdatedAt: row.CreatedAt.UTC().Format(time.RFC3339),
		Result: map[string]any{"queue": row.Queue, "attempt": row.Attempt},
	}
}

func mapRiverState(s rivertype.JobState) string {
	switch s {
	case rivertype.JobStateCompleted:
		return "succeeded"
	case rivertype.JobStateCancelled:
		return "cancelled"
	case rivertype.JobStateDiscarded:
		return "failed"
	case rivertype.JobStateRunning:
		return "running"
	default:
		return "pending"
	}
}

func (s *Service) CancelJob(ctx context.Context, p tenancy.Principal, jobID string) (map[string]any, error) {
	if ji, ok := s.jobs.Get(jobID); ok {
		if !p.IsAdmin() && ji.UserID != "" && ji.UserID != p.UserID {
			return nil, &ServiceError{HTTPStatus: 403, Code: 42010, Msg: "not job owner"}
		}
		out, err := s.jobs.Cancel(jobID)
		if err != nil {
			return nil, &ServiceError{HTTPStatus: 404, Code: 40404, Msg: "job not found"}
		}
		return map[string]any{"job_id": jobID, "state": out.State, "cancelled": out.State == "cancelled"}, nil
	}
	var rid int64
	if _, err := fmt.Sscanf(jobID, "%d", &rid); err == nil && rid > 0 && s.cfg.River != nil {
		row, err := s.cfg.River.JobCancel(ctx, rid)
		if err != nil {
			return nil, &ServiceError{HTTPStatus: 404, Code: 40404, Msg: "job not found"}
		}
		return map[string]any{"job_id": jobID, "state": mapRiverState(row.State), "cancelled": row.State == rivertype.JobStateCancelled}, nil
	}
	return nil, &ServiceError{HTTPStatus: 404, Code: 40404, Msg: "job not found"}
}

func (s *Service) RetryJob(ctx context.Context, p tenancy.Principal, jobID string) (map[string]any, error) {
	if ji, ok := s.jobs.Get(jobID); ok {
		if !p.IsAdmin() && ji.UserID != "" && ji.UserID != p.UserID {
			return nil, &ServiceError{HTTPStatus: 403, Code: 42010, Msg: "not job owner"}
		}
		// Async retry execution in background for long jobs.
		go func() {
			_, _ = s.jobs.Retry(context.Background(), jobID)
		}()
		return map[string]any{"job_id": jobID, "state": "pending", "retried": true}, nil
	}
	var rid int64
	if _, err := fmt.Sscanf(jobID, "%d", &rid); err == nil && rid > 0 && s.cfg.River != nil {
		row, err := s.cfg.River.JobRetry(ctx, rid)
		if err != nil {
			return nil, &ServiceError{HTTPStatus: 409, Code: 40901, Msg: "job cannot be retried: " + redact(err.Error())}
		}
		return map[string]any{"job_id": jobID, "state": mapRiverState(row.State), "retried": true}, nil
	}
	return nil, &ServiceError{HTTPStatus: 404, Code: 40404, Msg: "job not found"}
}

type outboxRow struct {
	bun.BaseModel    `bun:"table:outbox_prompts"`
	PromptID         string `bun:"prompt_id"`
	UpstreamPromptID string `bun:"upstream_prompt_id"`
	SessionID        string `bun:"session_id"`
	AgentID          string `bun:"agent_id"`
	UserID           string `bun:"user_id"`
	DeliverySeq      int64  `bun:"delivery_seq"`
	DeliveryState    string `bun:"delivery_state"`
	BodyRev          int64  `bun:"body_rev"`
	AttemptCount     int64  `bun:"attempt_count"`
	IntentTTLMs      int64  `bun:"intent_ttl_ms"`
	AcceptedAs       string `bun:"accepted_as"`
	LastErrorCode    int64  `bun:"last_error_code"`
	CreatedAtMs      int64  `bun:"created_at_ms"`
	UpdatedAtMs      int64  `bun:"updated_at_ms"`
}

func (s *Service) GetOutboxPrompt(ctx context.Context, p tenancy.Principal, promptID string) (map[string]any, error) {
	if strings.TrimSpace(promptID) == "" {
		return nil, &ServiceError{HTTPStatus: 400, Code: 40001, Msg: "prompt_id required"}
	}
	if s.cfg.DB == nil {
		return nil, &ServiceError{HTTPStatus: 503, Code: 50301, Msg: "database not configured"}
	}
	var r outboxRow
	err := s.cfg.DB.NewSelect().Model(&r).Where("prompt_id = ?", promptID).Limit(1).Scan(ctx)
	if err != nil {
		return nil, &ServiceError{HTTPStatus: 404, Code: 40404, Msg: "outbox prompt not found"}
	}
	if !p.IsAdmin() {
		allowed := r.UserID == p.UserID
		if !allowed && s.cfg.Resolver != nil {
			d, rerr := s.cfg.Resolver.Resolve(ctx, p, tenancy.ResourceRef{SessionID: r.SessionID})
			if rerr == nil && d.CanRead {
				allowed = true
			}
		}
		if !allowed {
			return nil, &ServiceError{HTTPStatus: 403, Code: 42010, Msg: "not allowed to view this outbox prompt", Details: map[string]any{"reason": "TENANT_FORBIDDEN"}}
		}
	}
	out := map[string]any{
		"prompt_id": r.PromptID, "upstream_prompt_id": r.UpstreamPromptID, "session_id": r.SessionID,
		"agent_id": r.AgentID, "delivery_seq": r.DeliverySeq, "delivery_state": r.DeliveryState,
		"body_rev": r.BodyRev, "attempt_count": r.AttemptCount, "intent_ttl_ms": r.IntentTTLMs,
		"created_at_ms": r.CreatedAtMs, "updated_at_ms": r.UpdatedAtMs, "origin_user_id": r.UserID,
	}
	if r.AcceptedAs != "" {
		out["accepted_as"] = r.AcceptedAs
	}
	if r.LastErrorCode != 0 {
		out["error"] = map[string]any{"code": r.LastErrorCode, "message": "upstream rejected prompt", "retryable": r.DeliveryState == "pending"}
	}
	return out, nil
}
