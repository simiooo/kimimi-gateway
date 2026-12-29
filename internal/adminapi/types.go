package adminapi

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"sync"
	"time"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/simiooo/kimimi-gateway/internal/supervisor"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/uptrace/bun"
)

// RiverAPI matches the methods exposed by *river.Client[*sql.Tx].
type RiverAPI interface {
	JobList(ctx context.Context, params *river.JobListParams) (*river.JobListResult, error)
	JobGet(ctx context.Context, id int64) (*rivertype.JobRow, error)
	JobRetry(ctx context.Context, id int64) (*rivertype.JobRow, error)
	JobCancel(ctx context.Context, id int64) (*rivertype.JobRow, error)
	QueueList(ctx context.Context, params *river.QueueListParams) (*river.QueueListResult, error)
}

var _ RiverAPI = (*river.Client[*sql.Tx])(nil)

// ProcessController is satisfied by *supervisor.Supervisor.
type ProcessController interface {
	Status() supervisor.Status
	Start(ctx context.Context) error
	Stop(ctx context.Context, force bool) error
	Restart(ctx context.Context, opts supervisor.RestartOptions) error
	ResetCircuit(ctx context.Context) error
	Logs(tail int) []string
}

type ConnectionInfo struct {
	ConnID        string   `json:"conn_id"`
	UserID        string   `json:"user_id,omitempty"`
	DeviceName    string   `json:"device_name,omitempty"`
	RemoteAddr    string   `json:"remote_addr,omitempty"`
	ConnectedAtMs int64    `json:"connected_at_ms,omitempty"`
	Subscriptions []string `json:"subscriptions,omitempty"`
	Lag           int64    `json:"lag,omitempty"`
	BufferedBytes int64    `json:"buffered_bytes,omitempty"`
	RTTMs         float64  `json:"rtt_ms,omitempty"`
	ClientVersion string   `json:"client_version,omitempty"`
}

// ConnectionsProvider is implemented by gatewayws Hub (and test fakes).
type ConnectionsProvider interface {
	ListConnections() []ConnectionInfo
	Disconnect(connID string, reason string) bool
}

type SessionACLResolver interface {
	Resolve(ctx context.Context, p tenancy.Principal, ref tenancy.ResourceRef) (tenancy.Decision, error)
}

type Config struct {
	DB             *bun.DB
	River          RiverAPI
	Supervisor     ProcessController
	Connections    ConnectionsProvider
	Resolver       SessionACLResolver
	GatewayVersion string
	InstanceID     string
	StartedAt      time.Time
	DataDir        string
	CacheDir       string
	// BusySessions optionally lists currently running session IDs for busy error details.
	BusySessions func(ctx context.Context) []string
	// Resubscribe forces an upstream re-subscribe and snapshot push for sessionID.
	Resubscribe func(ctx context.Context, sessionID string) error
	// RevokeUserSessions optionally revokes refresh tokens when disconnecting with revoke_refresh_tokens=true.
	RevokeUserSessions func(ctx context.Context, userID string) error
	// UpstreamInfo optionally reports ws_connected/server_version/rtt_ms for process info.
	UpstreamInfo func() map[string]any
	// DiskAvailMB optionally reports available MB on data dir filesystem.
	DiskAvailMB func() float64
	EventBuffer int
}

// GovernanceEvent matches contract GovernanceEvent.
type GovernanceEvent struct {
	ID          int64          `json:"id"`
	Type        string         `json:"type"`
	AtMs        int64          `json:"at_ms"`
	UserID      string         `json:"user_id,omitempty"`
	SessionID   string         `json:"session_id,omitempty"`
	WorkspaceID string         `json:"workspace_id,omitempty"`
	Summary     string         `json:"summary,omitempty"`
	Data        map[string]any `json:"data,omitempty"`
}

// EventRing is an in-memory bounded governance event log with non-blocking subscribers.
type EventRing struct {
	mu      sync.RWMutex
	cap     int
	nextID  int64
	events  []GovernanceEvent
	subs    map[int]chan GovernanceEvent
	nextSub int
	closed  bool
}

func NewEventRing(capacity int) *EventRing {
	if capacity <= 0 {
		capacity = 2000
	}
	return &EventRing{cap: capacity, subs: make(map[int]chan GovernanceEvent)}
}

func (r *EventRing) Add(ev GovernanceEvent) GovernanceEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return ev
	}
	r.nextID++
	ev.ID = r.nextID
	if ev.AtMs == 0 {
		ev.AtMs = time.Now().UnixMilli()
	}
	r.events = append(r.events, ev)
	if len(r.events) > r.cap {
		drop := len(r.events) - r.cap
		r.events = append([]GovernanceEvent(nil), r.events[drop:]...)
	}
	for _, ch := range r.subs {
		select {
		case ch <- ev:
		default:
		}
	}
	return ev
}

func (r *EventRing) List(limit int, beforeID int64) ([]GovernanceEvent, int64) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if limit <= 0 {
		limit = 100
	}
	if limit > 500 {
		limit = 500
	}
	out := make([]GovernanceEvent, 0, limit)
	for i := len(r.events) - 1; i >= 0 && len(out) < limit; i-- {
		ev := r.events[i]
		if beforeID > 0 && ev.ID >= beforeID {
			continue
		}
		out = append(out, ev)
	}
	var next int64
	if len(out) > 0 {
		// Has more older items?
		lastID := out[len(out)-1].ID
		for i := 0; i < len(r.events); i++ {
			if r.events[i].ID < lastID {
				next = lastID
				break
			}
		}
	}
	return out, next
}

func (r *EventRing) Subscribe(buffer int) (<-chan GovernanceEvent, func()) {
	if buffer <= 0 {
		buffer = 64
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	ch := make(chan GovernanceEvent, buffer)
	if r.closed {
		close(ch)
		return ch, func() {}
	}
	r.nextSub++
	id := r.nextSub
	r.subs[id] = ch
	var once sync.Once
	return ch, func() {
		once.Do(func() {
			r.mu.Lock()
			defer r.mu.Unlock()
			if c, ok := r.subs[id]; ok {
				delete(r.subs, id)
				close(c)
			}
		})
	}
}

func (r *EventRing) Close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return
	}
	r.closed = true
	for id, ch := range r.subs {
		close(ch)
		delete(r.subs, id)
	}
}

// JobInfo matches contract JobInfo.
type JobInfo struct {
	JobID     string         `json:"job_id"`
	Kind      string         `json:"kind"`
	State     string         `json:"state"` // pending|running|succeeded|failed|cancelled
	Progress  map[string]any `json:"progress,omitempty"`
	SessionID string         `json:"session_id,omitempty"`
	CreatedAt string         `json:"created_at"`
	UpdatedAt string         `json:"updated_at"`
	Error     map[string]any `json:"error,omitempty"`
	Result    map[string]any `json:"result,omitempty"`
	UserID    string         `json:"-"`
	retryFn   func(context.Context) error
	cancelFn  func()
}

type trackedJob struct {
	info       JobInfo
	createdAtM time.Time
	updatedAtM time.Time
}

// JobRegistry stores async Gateway operation jobs (fork, create, process start/stop, etc.).
type JobRegistry struct {
	mu    sync.RWMutex
	jobs  map[string]*trackedJob
	order []string
	cap   int
}

func NewJobRegistry() *JobRegistry {
	return &JobRegistry{jobs: make(map[string]*trackedJob), cap: 5000}
}

func (r *JobRegistry) Create(id, kind, userID, sessionID string, retryFn func(context.Context) error, cancelFn func()) JobInfo {
	if id == "" {
		id = "job_" + randHex(8)
	}
	now := time.Now().UTC()
	j := &trackedJob{
		info: JobInfo{
			JobID: id, Kind: kind, State: "pending", SessionID: sessionID, UserID: userID,
			CreatedAt: now.Format(time.RFC3339Nano), UpdatedAt: now.Format(time.RFC3339Nano),
			retryFn: retryFn, cancelFn: cancelFn,
		},
		createdAtM: now, updatedAtM: now,
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if old, ok := r.jobs[id]; ok {
		// Keep original creation metadata, preserve running state.
		return old.info
	}
	r.jobs[id] = j
	r.order = append(r.order, id)
	for len(r.order) > r.cap {
		oldest := r.order[0]
		r.order = r.order[1:]
		delete(r.jobs, oldest)
	}
	return j.info
}

func (r *JobRegistry) Update(id, state string, result map[string]any, errInfo map[string]any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	j, ok := r.jobs[id]
	if !ok {
		return
	}
	if isJobTerminal(j.info.State) && isJobTerminal(state) && j.info.State == state {
		return
	}
	j.info.State = state
	if result != nil {
		j.info.Result = result
	}
	if errInfo != nil {
		j.info.Error = errInfo
	}
	now := time.Now().UTC()
	j.info.UpdatedAt = now.Format(time.RFC3339Nano)
	j.updatedAtM = now
}

func isJobTerminal(s string) bool {
	return s == "succeeded" || s == "failed" || s == "cancelled"
}

func (r *JobRegistry) Get(id string) (JobInfo, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	j, ok := r.jobs[id]
	if !ok {
		return JobInfo{}, false
	}
	return j.info, true
}

func (r *JobRegistry) Many(ids []string) (map[string]JobInfo, []string) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make(map[string]JobInfo, len(ids))
	var missing []string
	for _, id := range ids {
		if j, ok := r.jobs[id]; ok {
			out[id] = j.info
		} else {
			missing = append(missing, id)
		}
	}
	if missing == nil {
		missing = []string{}
	}
	return out, missing
}

func (r *JobRegistry) Cancel(id string) (JobInfo, error) {
	r.mu.Lock()
	j, ok := r.jobs[id]
	if !ok {
		r.mu.Unlock()
		return JobInfo{}, errors.New("job not found")
	}
	if isJobTerminal(j.info.State) {
		info := j.info
		r.mu.Unlock()
		return info, nil
	}
	cancel := j.info.cancelFn
	j.info.State = "cancelled"
	j.info.UpdatedAt = time.Now().UTC().Format(time.RFC3339Nano)
	info := j.info
	r.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return info, nil
}

func (r *JobRegistry) Retry(ctx context.Context, id string) (JobInfo, error) {
	r.mu.RLock()
	j, ok := r.jobs[id]
	r.mu.RUnlock()
	if !ok {
		return JobInfo{}, errors.New("job not found")
	}
	if j.info.retryFn == nil {
		return JobInfo{}, errors.New("job is not retryable")
	}
	r.Update(id, "pending", nil, nil)
	err := j.info.retryFn(ctx)
	r.mu.RLock()
	cur := r.jobs[id]
	info := cur.info
	r.mu.RUnlock()
	if err != nil {
		return info, err
	}
	return info, nil
}

func randHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
