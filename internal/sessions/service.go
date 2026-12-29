package sessions

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base32"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/oklog/ulid/v2"
	"github.com/uptrace/bun"

	"github.com/simiooo/kimimi-gateway/internal/locks"
	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/internal/upstream"
	"github.com/simiooo/kimimi-gateway/protocol"
)

// UpstreamDoer is the minimal upstream HTTP surface this package needs.
// *upstream.Client satisfies it directly.
type UpstreamDoer interface {
	Do(ctx context.Context, method, path string, body []byte, extraHeaders map[string]string) (*upstream.UpstreamResponse, error)
}

// SeedDraftFunc seeds the new session's personal draft during fork_to_edit.
// Optional: when nil the seed text is persisted in fork_operations for the
// integration layer to apply later.
type SeedDraftFunc func(ctx context.Context, sessionID, userID, text string) error

// Hooks are optional callbacks used by the WS/sync layers.
type Hooks struct {
	// OnAccessChanged fires after a session ACL mutation so the WS layer can
	// drop unauthorized subscriptions.
	OnAccessChanged func(sessionID string)
	// OnSessionRemoved fires after a session is deleted so the sync layer can
	// drop it from list caches.
	OnSessionRemoved func(sessionID string)
	// OnSideChatAdded fires after :btw creates a side chat agent.
	OnSideChatAdded func(sessionID, agentID, title, createdBy string)
}

// RawUpstream configures direct streaming export proxying (binary ZIP) with
// the upstream bearer token. When nil, export falls back to UpstreamDoer.Do and
// forwards UpstreamResponse.RawBody (buffered).
type RawUpstream struct {
	BaseURL     string
	HTTPClient  *http.Client
	TokenSource func(ctx context.Context) (string, error)
}

// Config configures NewService. Upstream, Resolver and DB are required.
type Config struct {
	Upstream  UpstreamDoer
	Resolver  *tenancy.Resolver
	DB        *bun.DB
	ACLStore  *store.SQLACLStore
	Locks     *locks.Manager
	Clock     func() time.Time
	Logger    *slog.Logger
	Hooks     Hooks
	SeedDraft SeedDraftFunc
	RawExport *RawUpstream

	CreateSyncWait   time.Duration
	ForkSyncWait     time.Duration
	IdempotencyWait  time.Duration
	DriverLease      time.Duration
	PreparingForkTTL time.Duration
	PollInterval     time.Duration
}

const (
	defaultSyncWait     = 3 * time.Second
	defaultDriverLease  = 30 * time.Second
	defaultPreparingTTL = 10 * time.Minute
	defaultPollInterval = 25 * time.Millisecond
)

// Service implements the Gateway session domain.
type Service struct {
	cfg       Config
	upstream  UpstreamDoer
	resolver  *tenancy.Resolver
	db        *bun.DB
	acl       *store.SQLACLStore
	locks     *locks.Manager
	ownLocks  bool
	clock     func() time.Time
	logger    *slog.Logger
	hooks     Hooks
	seedDraft SeedDraftFunc
	rawExport *RawUpstream

	pollInterval     time.Duration
	createSyncWait   time.Duration
	forkSyncWait     time.Duration
	idempotencyWait  time.Duration
	driverLease      time.Duration
	preparingForkTTL time.Duration

	bgCtx    context.Context
	bgCancel context.CancelFunc
	bgMu     sync.Mutex
	closed   bool
	wg       sync.WaitGroup

	lockMu   sync.Mutex
	keyLocks map[string]chan struct{}
}

// NewService constructs a Service from Config.
func NewService(cfg Config) (*Service, error) {
	if cfg.Upstream == nil {
		return nil, errors.New("sessions: upstream doer is required")
	}
	if cfg.Resolver == nil {
		return nil, errors.New("sessions: tenancy resolver is required")
	}
	if cfg.DB == nil {
		return nil, errors.New("sessions: bun DB is required")
	}
	s := &Service{
		cfg:              cfg,
		upstream:         cfg.Upstream,
		resolver:         cfg.Resolver,
		db:               cfg.DB,
		acl:              cfg.ACLStore,
		locks:            cfg.Locks,
		clock:            cfg.Clock,
		logger:           cfg.Logger,
		hooks:            cfg.Hooks,
		seedDraft:        cfg.SeedDraft,
		rawExport:        cfg.RawExport,
		createSyncWait:   cfg.CreateSyncWait,
		forkSyncWait:     cfg.ForkSyncWait,
		idempotencyWait:  cfg.IdempotencyWait,
		driverLease:      cfg.DriverLease,
		preparingForkTTL: cfg.PreparingForkTTL,
		pollInterval:     cfg.PollInterval,
		keyLocks:         make(map[string]chan struct{}),
	}
	if s.acl == nil {
		s.acl = store.NewSQLACLStore(cfg.DB)
	}
	if s.locks == nil {
		s.locks = locks.NewManager()
		s.ownLocks = true
	}
	if s.clock == nil {
		s.clock = time.Now
	}
	if s.logger == nil {
		s.logger = slog.Default()
	}
	if s.createSyncWait <= 0 {
		s.createSyncWait = defaultSyncWait
	}
	if s.forkSyncWait <= 0 {
		s.forkSyncWait = defaultSyncWait
	}
	if s.idempotencyWait <= 0 {
		s.idempotencyWait = defaultSyncWait
	}
	if s.driverLease <= 0 {
		s.driverLease = defaultDriverLease
	}
	if s.preparingForkTTL <= 0 {
		s.preparingForkTTL = defaultPreparingTTL
	}
	if s.pollInterval <= 0 {
		s.pollInterval = defaultPollInterval
	}
	s.bgCtx, s.bgCancel = context.WithCancel(context.Background())
	return s, nil
}

// Close cancels background work (async create/fork drivers), waits for all
// tracked goroutines to finish and closes an internally-created lock manager.
func (s *Service) Close() {
	if s == nil {
		return
	}
	s.bgMu.Lock()
	if s.closed {
		s.bgMu.Unlock()
		s.wg.Wait()
		return
	}
	s.closed = true
	s.bgMu.Unlock()
	s.bgCancel()
	s.wg.Wait()
	if s.ownLocks && s.locks != nil {
		s.locks.Close()
	}
}

func (s *Service) goBackground(fn func()) bool {
	s.bgMu.Lock()
	if s.closed {
		s.bgMu.Unlock()
		return false
	}
	s.wg.Add(1)
	s.bgMu.Unlock()
	go func() {
		defer s.wg.Done()
		fn()
	}()
	return true
}

func (s *Service) nowMs() int64 { return s.clock().UnixMilli() }

func (s *Service) keyedLock(ctx context.Context, key string) (func(), error) {
	s.lockMu.Lock()
	ch := s.keyLocks[key]
	if ch == nil {
		ch = make(chan struct{}, 1)
		s.keyLocks[key] = ch
	}
	s.lockMu.Unlock()
	select {
	case ch <- struct{}{}:
		return func() { <-ch }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// --- upstream helpers ---

func (s *Service) doUpstream(ctx context.Context, method, path string, body any, extraHeaders map[string]string) (*upstream.UpstreamResponse, error) {
	var raw []byte
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("sessions: marshal upstream body: %w", err)
		}
		raw = b
	}
	return s.doUpstreamRaw(ctx, method, path, raw, extraHeaders)
}

func (s *Service) doUpstreamRaw(ctx context.Context, method, path string, raw []byte, extraHeaders map[string]string) (*upstream.UpstreamResponse, error) {
	resp, err := s.upstream.Do(ctx, method, path, raw, extraHeaders)
	if err != nil {
		return nil, err
	}
	if resp == nil {
		return nil, errors.New("sessions: upstream returned nil response")
	}
	if resp.HTTPStatus >= http.StatusBadRequest || resp.Code != protocol.CodeSuccess {
		return resp, &UpstreamError{
			HTTPStatus: resp.HTTPStatus,
			Code:       resp.Code,
			Msg:        resp.Msg,
			RequestID:  resp.RequestID,
			Data:       resp.Data,
		}
	}
	return resp, nil
}

func decodeUpstreamData(resp *upstream.UpstreamResponse, out any) error {
	if resp == nil || len(bytes.TrimSpace(resp.Data)) == 0 {
		return nil
	}
	if err := json.Unmarshal(resp.Data, out); err != nil {
		return fmt.Errorf("sessions: decode upstream data: %w", err)
	}
	return nil
}

func upstreamCodeOf(err error) int {
	var ue *UpstreamError
	if errors.As(err, &ue) {
		return ue.Code
	}
	return protocol.CodeInternalError
}

func isUpstreamCode(err error, code int) bool {
	var ue *UpstreamError
	if errors.As(err, &ue) {
		return ue.Code == code
	}
	return false
}

func (s *Service) fetchSession(ctx context.Context, sessionID string) (map[string]any, error) {
	resp, err := s.doUpstream(ctx, http.MethodGet, "/sessions/"+url.PathEscape(sessionID), nil, nil)
	if err != nil {
		if isUpstreamCode(err, protocol.CodeSessionNotFound) {
			return nil, fmt.Errorf("%w: %s", ErrSessionNotFound, sessionID)
		}
		return nil, err
	}
	out := map[string]any{}
	if err := decodeUpstreamData(resp, &out); err != nil {
		return nil, err
	}
	if out == nil {
		out = map[string]any{}
	}
	if _, ok := out["id"].(string); !ok {
		out["id"] = sessionID
	}
	return out, nil
}

func (s *Service) fetchTurnsAll(ctx context.Context, sessionID, agentID string) ([]map[string]any, error) {
	if agentID == "" {
		agentID = "main"
	}
	var all []map[string]any
	beforeOrdinal := -1
	seen := 0
	for {
		q := url.Values{}
		q.Set("page_size", "200")
		if beforeOrdinal >= 0 {
			q.Set("before_ordinal", fmt.Sprintf("%d", beforeOrdinal))
		}
		path := fmt.Sprintf("/sessions/%s/agents/%s/turns?%s",
			url.PathEscape(sessionID), url.PathEscape(agentID), q.Encode())
		resp, err := s.doUpstream(ctx, http.MethodGet, path, nil, nil)
		if err != nil {
			return nil, err
		}
		var page turnPage
		if err := decodeUpstreamData(resp, &page); err != nil {
			return nil, err
		}
		if len(page.Turns) == 0 {
			break
		}
		// Upstream returns the page oldest-first. Older pages are prepended.
		all = append(append([]map[string]any{}, page.Turns...), all...)
		seen += len(page.Turns)
		if !page.HasMore || seen > 10000 {
			break
		}
		minOrd := -1
		for _, t := range page.Turns {
			ord := intField(t, "ordinal")
			if minOrd < 0 || ord < minOrd {
				minOrd = ord
			}
		}
		if minOrd <= 0 {
			break
		}
		beforeOrdinal = minOrd
	}
	return all, nil
}

// --- authorization helpers ---

func allowedWrite(d tenancy.Decision) bool { return d.CanWrite }
func allowedRead(d tenancy.Decision) bool  { return d.CanRead }

func (s *Service) authorizeSession(ctx context.Context, p tenancy.Principal, sessionID string, check func(tenancy.Decision) bool) (tenancy.Decision, error) {
	if sessionID == "" {
		return tenancy.Decision{}, invalidInputf("session_id is required")
	}
	d, err := s.resolver.Resolve(ctx, p, tenancy.ResourceRef{SessionID: sessionID})
	if err == nil {
		if !check(d) {
			return d, forbiddenf("%s", d.Reason)
		}
		return d, nil
	}
	if !errors.Is(err, tenancy.ErrNotFound) {
		return d, err
	}
	// Unknown session mapping: for non-admins try to discover the workspace
	// from upstream and record the inherited mapping, then re-check fail-closed.
	if p.IsAdmin() {
		return d, nil
	}
	sess, ferr := s.fetchSession(ctx, sessionID)
	if ferr != nil {
		return d, ferr
	}
	ws := stringField(sess, "workspace_id")
	if ws == "" {
		return d, fmt.Errorf("%w: %s", ErrSessionNotFound, sessionID)
	}
	if uerr := s.upsertInheritedACL(ctx, sessionID, ws, s.nowMs()); uerr != nil {
		return d, uerr
	}
	d, err = s.resolver.Resolve(ctx, p, tenancy.ResourceRef{SessionID: sessionID, WorkspaceID: ws})
	if err != nil {
		if errors.Is(err, tenancy.ErrNotFound) {
			return d, fmt.Errorf("%w: %s", ErrSessionNotFound, sessionID)
		}
		return d, err
	}
	if !check(d) {
		return d, forbiddenf("%s", d.Reason)
	}
	return d, nil
}

func (s *Service) authorizeWorkspace(ctx context.Context, p tenancy.Principal, workspaceID string, check func(tenancy.Decision) bool) (tenancy.Decision, error) {
	if workspaceID == "" {
		return tenancy.Decision{}, invalidInputf("workspace_id is required")
	}
	d, err := s.resolver.Resolve(ctx, p, tenancy.ResourceRef{WorkspaceID: workspaceID})
	if err != nil {
		if errors.Is(err, tenancy.ErrNotFound) {
			return d, forbiddenf("workspace not found")
		}
		return d, err
	}
	if !check(d) {
		return d, forbiddenf("%s", d.Reason)
	}
	return d, nil
}

// --- session projection helpers ---

func stringField(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	if v, ok := m[key]; ok {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return ""
}

func boolField(m map[string]any, key string) (bool, bool) {
	if m == nil {
		return false, false
	}
	v, ok := m[key]
	if !ok {
		return false, false
	}
	b, ok := v.(bool)
	return b, ok
}

func intField(m map[string]any, key string) int {
	if m == nil {
		return 0
	}
	switch v := m[key].(type) {
	case float64:
		return int(v)
	case int:
		return v
	case int64:
		return int(v)
	case json.Number:
		n, _ := v.Int64()
		return int(n)
	}
	return 0
}

func int64Field(m map[string]any, key string) (int64, bool) {
	if m == nil {
		return 0, false
	}
	switch v := m[key].(type) {
	case float64:
		return int64(v), true
	case int64:
		return v, true
	case int:
		return int64(v), true
	case json.Number:
		n, err := v.Int64()
		return n, err == nil
	}
	return 0, false
}

func parseISOMs(raw string) int64 {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	if t, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return t.UnixMilli()
	}
	if t, err := time.Parse(time.RFC3339, raw); err == nil {
		return t.UnixMilli()
	}
	return 0
}

func cloneMap(m map[string]any) map[string]any {
	out := make(map[string]any, len(m)+4)
	for k, v := range m {
		out[k] = v
	}
	return out
}

func mapField(m map[string]any, key string) map[string]any {
	if m == nil {
		return nil
	}
	raw, ok := m[key]
	if !ok {
		return nil
	}
	if mm, ok := raw.(map[string]any); ok {
		return mm
	}
	return nil
}

func roleWire(d tenancy.Decision) string {
	if d.IsAdminBypass {
		return "admin"
	}
	switch d.Role {
	case tenancy.RoleOwner:
		return "owner"
	case tenancy.RoleEditor:
		return "editor"
	case tenancy.RoleViewer:
		return "viewer"
	default:
		return ""
	}
}

func (s *Service) preparingActive(f gatewayFlags, nowMs int64) bool {
	if !f.PreparingFork {
		return false
	}
	if f.PreparingUntilMs == 0 {
		return true
	}
	return nowMs < f.PreparingUntilMs
}

// mergeSession overlays Gateway projection fields onto an upstream session map
// while preserving all upstream fields (including unknown ones).
func (s *Service) mergeSession(ctx context.Context, p tenancy.Principal, raw map[string]any, d *tenancy.Decision, read *readState, flags gatewayFlags, sideChatCount int) map[string]any {
	out := cloneMap(raw)
	sid := stringField(out, "id")
	if sid == "" {
		sid = stringField(out, "_session_id")
	}
	if d != nil {
		if role := roleWire(*d); role != "" {
			out["my_role"] = role
		}
	}
	if flags.ArchivedByGateway {
		out["archived_by_gateway"] = true
		if _, ok := out["archived"]; !ok {
			out["archived"] = true
		}
	} else if _, ok := out["archived_by_gateway"]; !ok {
		out["archived_by_gateway"] = false
	}
	nowMs := s.nowMs()
	if prep := s.preparingActive(flags, nowMs); prep {
		out["preparing_fork"] = true
	} else if _, ok := out["preparing_fork"]; !ok {
		out["preparing_fork"] = false
	}
	if sideChatCount > 0 {
		if _, ok := out["side_chat_count"]; !ok {
			out["side_chat_count"] = sideChatCount
		}
	} else if _, ok := out["side_chat_count"]; !ok {
		out["side_chat_count"] = 0
	}
	if _, ok := out["pending_approval_count"]; !ok {
		out["pending_approval_count"] = 0
	}
	if _, ok := out["pending_question_count"]; !ok {
		out["pending_question_count"] = 0
	}
	if _, ok := out["running_subagent_count"]; !ok {
		out["running_subagent_count"] = 0
	}
	if _, ok := out["busy"]; !ok {
		activity := stringField(out, "activity")
		out["busy"] = activity == "turn" || activity == "background"
	}
	if read != nil {
		updatedMs := parseISOMs(stringField(out, "updated_at"))
		unread := updatedMs > read.LastReadAtMs
		out["unread"] = unread
		out["unread_count"] = 0
		if unread {
			out["unread_count"] = 1
		}
		out["last_read_at_ms"] = read.LastReadAtMs
	} else {
		if _, ok := out["unread"]; !ok {
			out["unread"] = false
		}
		if _, ok := out["unread_count"]; !ok {
			out["unread_count"] = 0
		}
	}
	return out
}

func (s *Service) loadACLVisibility(ctx context.Context, sid string, d *tenancy.Decision) string {
	row, err := s.getSessionACLRow(ctx, sid)
	if err != nil || !row.Found || row.Mode == "" {
		if row.Mode == "members" {
			return "members"
		}
		return "inherited"
	}
	if row.Mode == "members" {
		return "members"
	}
	return "inherited"
}

// --- small SQL helpers ---

func nullIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func nullIfZero[T ~int | ~int64](v T) any {
	if v == 0 {
		return nil
	}
	return v
}

func deriveDraftULID(idemKey string) string {
	sum := sha256.Sum256([]byte(idemKey))
	enc := base32.NewEncoding("0123456789ABCDEFGHJKMNPQRSTVWXYZ").WithPadding(base32.NoPadding)
	s := enc.EncodeToString(sum[:16])
	if len(s) > 26 {
		s = s[:26]
	}
	for len(s) < 26 {
		s += "0"
	}
	return s
}

func hashJSON(v any) string {
	b, _ := json.Marshal(v)
	sum := sha256.Sum256(b)
	return fmt.Sprintf("%x", sum[:])
}

func newID(prefix string) string {
	return prefix + ulid.Make().String()
}

func (s *Service) poll(ctx context.Context, timeout time.Duration, check func() (done bool, err error)) error {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(s.pollInterval)
	defer ticker.Stop()
	for {
		done, err := check()
		if err != nil || done {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline.C:
			return errPollTimeout
		case <-ticker.C:
		}
	}
}

var errPollTimeout = errors.New("sessions: wait timeout")
