// Package projects implements the Gateway project (workspace) and tenant
// workspace module: ACL-projected project listing/detail, multi-folder project
// create/update/primary switching, soft archive/restore, project member ACL,
// join requests and claiming unclaimed upstream workspaces, filesystem browse
// proxy with a root whitelist, and the ACL-filtered /ui-preferences proxy.
package projects

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/oklog/ulid/v2"
	"github.com/uptrace/bun"
	"github.com/uptrace/bun/dialect"

	"github.com/simiooo/kimimi-gateway/internal/locks"
	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/internal/upstream"
)

// Config configures a projects Service.
type Config struct {
	DB              *bun.DB
	ACL             *store.SQLACLStore
	ACLResolver     *tenancy.Resolver
	PathPolicy      *tenancy.PathPolicy
	Upstream        UpstreamGateway
	Clock           func() time.Time
	ActivityCounter func(ctx context.Context, workspaceID string) (busy, pending int, err error)
	OnAccessRevoked func(userID string, workspaceID string)
	OnMemberAdded   func(userID string, workspaceID string, role tenancy.Role)
	Logger          *slog.Logger
}

// ClientGateway adapts *upstream.Client to the UpstreamGateway interface.
type ClientGateway struct {
	Client *upstream.Client
}

var _ UpstreamGateway = (*ClientGateway)(nil)

// Do forwards to the wrapped upstream client.
func (g *ClientGateway) Do(ctx context.Context, method, path string, body []byte, extraHeaders map[string]string) (*upstream.UpstreamResponse, error) {
	return g.Client.Do(ctx, method, path, body, extraHeaders)
}

// Service is the business layer for projects, backed by SQLite/Postgres plus
// the upstream kap-server HTTP API. It is decoupled from HTTP for testing.
type Service struct {
	db        *bun.DB
	acl       *store.SQLACLStore
	resolver  *tenancy.Resolver
	policy    *tenancy.PathPolicy
	upstream  UpstreamGateway
	idem      *store.IdempotencyService
	metadata  *locks.MetadataRegistry
	clock     func() time.Time
	activity  func(ctx context.Context, workspaceID string) (busy, pending int, err error)
	onRevoked func(userID, workspaceID string)
	onAdded   func(userID, workspaceID string, role tenancy.Role)
	logger    *slog.Logger
}

const (
	maxBatchIDs   = 200
	maxDirs       = 64
	idemWaitLimit = 5 * time.Second
	idemPollStep  = 10 * time.Millisecond
)

// NewService validates cfg and constructs a Service.
func NewService(cfg Config) (*Service, error) {
	if cfg.DB == nil {
		return nil, errors.New("projects: Config.DB is required")
	}
	if cfg.ACLResolver == nil {
		return nil, errors.New("projects: Config.ACLResolver is required")
	}
	if cfg.Upstream == nil {
		return nil, errors.New("projects: Config.Upstream is required")
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return &Service{
		db:        cfg.DB,
		acl:       cfg.ACL,
		resolver:  cfg.ACLResolver,
		policy:    cfg.PathPolicy,
		upstream:  cfg.Upstream,
		idem:      store.NewIdempotencyService(cfg.DB),
		metadata:  locks.NewMetadataRegistry(),
		clock:     clock,
		activity:  cfg.ActivityCounter,
		onRevoked: cfg.OnAccessRevoked,
		onAdded:   cfg.OnMemberAdded,
		logger:    logger,
	}, nil
}

func (s *Service) nowMs() int64 { return s.clock().UnixMilli() }

// upstreamWorkspace mirrors the upstream Workspace wire schema.
type upstreamWorkspace struct {
	ID             string   `json:"id"`
	Root           string   `json:"root"`
	Name           string   `json:"name"`
	Kind           string   `json:"kind"`
	AdditionalDirs []string `json:"additional_dirs"`
	CreatedAt      string   `json:"created_at"`
	LastOpenedAt   string   `json:"last_opened_at"`
	SessionCount   int      `json:"session_count"`
}

func (s *Service) doUpstream(ctx context.Context, method, path string, body any, extraHeaders map[string]string) (*upstream.UpstreamResponse, error) {
	var raw []byte
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("projects: marshal upstream body: %w", err)
		}
		raw = b
	}
	resp, err := s.upstream.Do(ctx, method, path, raw, extraHeaders)
	if err != nil {
		return nil, err
	}
	if resp == nil {
		return nil, errors.New("projects: upstream returned nil response")
	}
	if resp.HTTPStatus >= httpStatusErrorFloor || resp.Code != 0 {
		return resp, &UpstreamError{
			HTTPStatus: resp.HTTPStatus,
			Code:       resp.Code,
			Msg:        resp.Msg,
			RequestID:  resp.RequestID,
		}
	}
	return resp, nil
}

const httpStatusErrorFloor = 400

func decodeUpstreamData(resp *upstream.UpstreamResponse, out any) error {
	if resp == nil || len(bytes.TrimSpace(resp.Data)) == 0 {
		return nil
	}
	if err := json.Unmarshal(resp.Data, out); err != nil {
		return fmt.Errorf("projects: decode upstream data: %w", err)
	}
	return nil
}

// listUpstreamWorkspaces calls GET /workspaces and returns the workspace
// items. The upstream envelope data is {items:[...]}; a bare array is also
// accepted defensively.
func (s *Service) listUpstreamWorkspaces(ctx context.Context) ([]upstreamWorkspace, error) {
	resp, err := s.doUpstream(ctx, "GET", "/api/v1/workspaces", nil, nil)
	if err != nil {
		return nil, err
	}
	trimmed := bytes.TrimSpace(resp.Data)
	if len(trimmed) == 0 {
		return []upstreamWorkspace{}, nil
	}
	if trimmed[0] == '[' {
		var items []upstreamWorkspace
		if err := json.Unmarshal(trimmed, &items); err != nil {
			return nil, fmt.Errorf("projects: decode workspaces array: %w", err)
		}
		return items, nil
	}
	var payload struct {
		Items []upstreamWorkspace `json:"items"`
	}
	if err := json.Unmarshal(trimmed, &payload); err != nil {
		return nil, fmt.Errorf("projects: decode workspaces items: %w", err)
	}
	return payload.Items, nil
}

func (s *Service) getUpstreamWorkspace(ctx context.Context, workspaceID string) (*upstreamWorkspace, error) {
	items, err := s.listUpstreamWorkspaces(ctx)
	if err != nil {
		return nil, err
	}
	for i := range items {
		if items[i].ID == workspaceID {
			ws := items[i]
			return &ws, nil
		}
	}
	return nil, fmt.Errorf("%w: %s", ErrWorkspaceNotFound, workspaceID)
}

type projectMeta struct {
	WorkspaceID string
	Archived    bool
	CustomName  string
	CreatedAtMs int64
	UpdatedAtMs int64
}

func (s *Service) loadMeta(ctx context.Context, workspaceID string) (projectMeta, bool, error) {
	var meta projectMeta
	var custom sql.NullString
	err := s.db.QueryRowContext(ctx,
		`SELECT workspace_id, archived, custom_name, created_at_ms, updated_at_ms
		 FROM project_meta WHERE workspace_id = ?`, workspaceID).
		Scan(&meta.WorkspaceID, &meta.Archived, &custom, &meta.CreatedAtMs, &meta.UpdatedAtMs)
	if errors.Is(err, sql.ErrNoRows) {
		return projectMeta{WorkspaceID: workspaceID}, false, nil
	}
	if err != nil {
		return projectMeta{}, false, err
	}
	if custom.Valid {
		meta.CustomName = custom.String
	}
	return meta, true, nil
}

func (s *Service) loadProjectRoles(ctx context.Context, workspaceID string) (map[string]tenancy.Role, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT user_id, role FROM project_members WHERE workspace_id = ?`, workspaceID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	roles := make(map[string]tenancy.Role)
	for rows.Next() {
		var userID, role string
		if err := rows.Scan(&userID, &role); err != nil {
			return nil, err
		}
		roles[userID] = tenancy.Role(role)
	}
	return roles, rows.Err()
}

// batchLoadRoles loads project_members for all workspace IDs in chunks of
// maxBatchIDs so SQLite's 999 bind-variable limit is never exceeded.
func (s *Service) batchLoadRoles(ctx context.Context, workspaceIDs []string) (map[string]map[string]tenancy.Role, error) {
	out := make(map[string]map[string]tenancy.Role, len(workspaceIDs))
	for start := 0; start < len(workspaceIDs); start += maxBatchIDs {
		end := start + maxBatchIDs
		if end > len(workspaceIDs) {
			end = len(workspaceIDs)
		}
		chunk := workspaceIDs[start:end]
		placeholders := strings.TrimSuffix(strings.Repeat("?,", len(chunk)), ",")
		args := make([]any, len(chunk))
		for i, id := range chunk {
			args[i] = id
		}
		rows, err := s.db.QueryContext(ctx,
			`SELECT workspace_id, user_id, role FROM project_members WHERE workspace_id IN (`+placeholders+`)`, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var wsID, userID, role string
			if err := rows.Scan(&wsID, &userID, &role); err != nil {
				rows.Close()
				return nil, err
			}
			m := out[wsID]
			if m == nil {
				m = make(map[string]tenancy.Role)
				out[wsID] = m
			}
			m[userID] = tenancy.Role(role)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, err
		}
		rows.Close()
	}
	return out, nil
}

// batchLoadMeta loads project_meta for all workspace IDs in chunks.
func (s *Service) batchLoadMeta(ctx context.Context, workspaceIDs []string) (map[string]projectMeta, error) {
	out := make(map[string]projectMeta, len(workspaceIDs))
	for start := 0; start < len(workspaceIDs); start += maxBatchIDs {
		end := start + maxBatchIDs
		if end > len(workspaceIDs) {
			end = len(workspaceIDs)
		}
		chunk := workspaceIDs[start:end]
		placeholders := strings.TrimSuffix(strings.Repeat("?,", len(chunk)), ",")
		args := make([]any, len(chunk))
		for i, id := range chunk {
			args[i] = id
		}
		rows, err := s.db.QueryContext(ctx,
			`SELECT workspace_id, archived, custom_name, created_at_ms, updated_at_ms
			 FROM project_meta WHERE workspace_id IN (`+placeholders+`)`, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var meta projectMeta
			var custom sql.NullString
			if err := rows.Scan(&meta.WorkspaceID, &meta.Archived, &custom, &meta.CreatedAtMs, &meta.UpdatedAtMs); err != nil {
				rows.Close()
				return nil, err
			}
			if custom.Valid {
				meta.CustomName = custom.String
			}
			out[meta.WorkspaceID] = meta
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, err
		}
		rows.Close()
	}
	return out, nil
}

// resolveProject runs the single tenancy Resolver entry point for p on ws.
func (s *Service) resolveProject(ctx context.Context, p tenancy.Principal, workspaceID string) (tenancy.Decision, error) {
	if strings.TrimSpace(workspaceID) == "" {
		return tenancy.Decision{}, invalidInputf("workspace_id is required")
	}
	d, err := s.resolver.Resolve(ctx, p, tenancy.ResourceRef{WorkspaceID: workspaceID})
	if err != nil {
		if errors.Is(err, tenancy.ErrNotFound) {
			return d, ErrTenantForbidden
		}
		return d, err
	}
	return d, nil
}

// requireRead requires CanRead on the project.
func (s *Service) requireRead(ctx context.Context, p tenancy.Principal, workspaceID string) (tenancy.Decision, error) {
	d, err := s.resolveProject(ctx, p, workspaceID)
	if err != nil {
		return d, err
	}
	if !d.CanRead {
		return d, forbidden(d.Reason)
	}
	return d, nil
}

// requireManageMetadata requires CanManageMetadata (project editor/owner or
// system admin), used for directory/name edits (§8.1).
func (s *Service) requireManageMetadata(ctx context.Context, p tenancy.Principal, workspaceID string) (tenancy.Decision, error) {
	d, err := s.resolveProject(ctx, p, workspaceID)
	if err != nil {
		return d, err
	}
	if !d.CanManageMetadata {
		return d, forbidden(d.Reason)
	}
	return d, nil
}

// requireManageACL requires CanManageACL (project owner or system admin).
func (s *Service) requireManageACL(ctx context.Context, p tenancy.Principal, workspaceID string) (tenancy.Decision, error) {
	d, err := s.resolveProject(ctx, p, workspaceID)
	if err != nil {
		return d, err
	}
	if !d.CanManageACL {
		return d, forbidden(d.Reason)
	}
	return d, nil
}

// userProjectRoots returns the root and additional_dirs of every project in
// which p holds at least a viewer role. It is used for the fs whitelist union
// (AllowedParentRoots ∪ authorized project dirs). Upstream failures degrade
// to an empty list so the configured parent roots still apply safely.
func (s *Service) userProjectRoots(ctx context.Context, p tenancy.Principal) []string {
	if p.IsAdmin() {
		return nil
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT workspace_id FROM project_members WHERE user_id = ? AND role IN ('viewer','editor','owner')`, p.UserID)
	if err != nil {
		return nil
	}
	memberIDs := make(map[string]bool)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil
		}
		memberIDs[id] = true
	}
	rows.Close()
	if len(memberIDs) == 0 {
		return nil
	}
	items, err := s.listUpstreamWorkspaces(ctx)
	if err != nil {
		s.logger.Warn("projects: list workspaces for user roots failed", "error", err)
		return nil
	}
	var roots []string
	for _, ws := range items {
		if !memberIDs[ws.ID] {
			continue
		}
		if ws.Root != "" {
			roots = append(roots, ws.Root)
		}
		roots = append(roots, ws.AdditionalDirs...)
	}
	return roots
}

// effectiveName returns custom_name when set, else the upstream name.
func effectiveName(ws upstreamWorkspace, meta projectMeta) string {
	if strings.TrimSpace(meta.CustomName) != "" {
		return meta.CustomName
	}
	return ws.Name
}

// summaryForWorkspace builds a ProjectSummary for a single workspace using
// already-loaded ACL roles and metadata.
func (s *Service) summaryForWorkspace(ctx context.Context, p tenancy.Principal, ws upstreamWorkspace, meta projectMeta, roles map[string]tenancy.Role) ProjectSummary {
	claimed := len(roles) > 0
	role, isMember := roles[p.UserID]
	myRole := string(role)
	if p.IsAdmin() {
		myRole = "admin"
	} else if !isMember {
		myRole = "none"
	}
	dirs := make([]string, 0, len(ws.AdditionalDirs))
	dirs = append(dirs, ws.AdditionalDirs...)
	summary := ProjectSummary{
		WorkspaceID:    ws.ID,
		ProjectID:      ws.ID,
		Name:           effectiveName(ws, meta),
		CustomName:     meta.CustomName,
		Root:           ws.Root,
		AdditionalDirs: dirs,
		Archived:       meta.Archived,
		Claimed:        claimed,
		IsMember:       isMember,
		Unclaimed:      !claimed,
		MyRole:         myRole,
		SessionCount:   ws.SessionCount,
		CreatedAtMs:    parseISOMs(ws.CreatedAt),
		UpdatedAtMs:    meta.UpdatedAtMs,
	}
	if summary.UpdatedAtMs == 0 {
		summary.UpdatedAtMs = parseISOMs(ws.LastOpenedAt)
	}
	s.applyActivity(ctx, &summary)
	return summary
}

// applyActivity injects optional list_projection activity counts (§17.1). A
// failing counter is logged and never blocks the project response.
func (s *Service) applyActivity(ctx context.Context, summary *ProjectSummary) {
	if s.activity == nil {
		return
	}
	busy, pending, err := s.activity(ctx, summary.WorkspaceID)
	if err != nil {
		s.logger.Warn("projects: activity counter failed", "workspace_id", summary.WorkspaceID, "error", err)
		return
	}
	summary.BusySessionCount = busy
	summary.PendingInteractionCount = pending
	if busy > 0 || pending > 0 {
		summary.AggregateActivity = &ProjectActivity{Running: busy, Approvals: pending}
		switch {
		case pending > 0:
			summary.IconBadge = "approval"
		case busy > 0:
			summary.IconBadge = "running"
		}
	} else {
		summary.IconBadge = "none"
	}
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

// idempotentJSON implements the atomic Idempotency-Key claim/replay/wait flow
// (§22.3(A)) around exec, caching the JSON response of exec.
func idempotentJSON[T any](ctx context.Context, s *Service, userID, key, endpoint, requestHash string, exec func() (T, error)) (T, error) {
	var zero T
	if key == "" {
		return exec()
	}
	ownerToken := ulid.Make().String()
	deadline := time.Now().Add(idemWaitLimit)
	for {
		nowMs := s.nowMs()
		res, err := s.idem.Claim(ctx, userID, key, endpoint, requestHash, ownerToken, nowMs)
		if err != nil {
			return zero, err
		}
		switch res.Kind {
		case store.ClaimAcquired:
			out, err := exec()
			if err != nil {
				s.releaseIdempotencyClaim(ctx, userID, key, ownerToken)
				return zero, err
			}
			payload, merr := json.Marshal(out)
			if merr != nil {
				return zero, fmt.Errorf("projects: marshal idempotent response: %w", merr)
			}
			if cerr := s.idem.Complete(ctx, userID, key, 200, string(payload), s.nowMs()); cerr != nil {
				s.logger.Warn("projects: complete idempotency record failed", "error", cerr)
			}
			return out, nil
		case store.ClaimReplay:
			var out T
			if err := json.Unmarshal([]byte(res.ResponseJSON), &out); err != nil {
				return zero, fmt.Errorf("projects: unmarshal idempotent replay: %w", err)
			}
			return out, nil
		case store.ClaimInProgress:
			if time.Now().After(deadline) {
				// Try to take over a stale in_flight claim left by a crashed
				// caller; only rows older than 1s are stealable.
				stealBefore := s.nowMs() - 1000
				taken, terr := s.idem.Takeover(ctx, userID, key, endpoint, requestHash, ulid.Make().String(), stealBefore, s.nowMs())
				if terr != nil {
					return zero, terr
				}
				if taken {
					continue
				}
				return zero, ErrIdempotencyInProgress
			}
			timer := time.NewTimer(idemPollStep)
			select {
			case <-ctx.Done():
				timer.Stop()
				return zero, ctx.Err()
			case <-timer.C:
			}
		default:
			return zero, fmt.Errorf("projects: unexpected idempotency claim kind %q", res.Kind)
		}
	}
}

func (s *Service) releaseIdempotencyClaim(ctx context.Context, userID, key, ownerToken string) {
	if ctx == nil || ctx.Err() != nil {
		ctx = context.Background()
	}
	if _, err := s.db.ExecContext(ctx,
		`DELETE FROM idempotency_records WHERE user_id = ? AND idem_key = ? AND status = 'in_flight' AND owner_token = ?`,
		userID, key, ownerToken); err != nil {
		s.logger.Warn("projects: release idempotency claim failed", "error", err)
	}
}

func hashParts(parts ...string) string {
	h := sha256.New()
	for i, part := range parts {
		if i > 0 {
			h.Write([]byte{0})
		}
		h.Write([]byte(part))
	}
	return hex.EncodeToString(h.Sum(nil))
}

// upstreamIdempotencyKey derives a stable upstream POST /workspaces
// idempotency_key from the Gateway client key scoped by user.
func upstreamIdempotencyKey(userID, clientKey string) string {
	if clientKey == "" {
		return ""
	}
	return "gw-" + hashParts(userID, clientKey)
}

// validateExistingDir checks that path is absolute, exists and is a directory.
// It returns the cleaned path and its realpath (for duplicate detection).
func validateExistingDir(raw string) (clean string, real string, err error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", "", invalidInputf("directory path is empty")
	}
	if !filepath.IsAbs(trimmed) {
		return "", "", invalidInputf("directory path must be absolute: %s", trimmed)
	}
	clean = filepath.Clean(trimmed)
	info, statErr := os.Stat(clean)
	if statErr != nil {
		if errors.Is(statErr, os.ErrNotExist) {
			return "", "", fmt.Errorf("%w: %s", ErrDirNotFound, raw)
		}
		return "", "", fmt.Errorf("%w: %s", ErrDirNotFound, raw)
	}
	if !info.IsDir() {
		return "", "", fmt.Errorf("%w: %s", ErrDirNotDirectory, raw)
	}
	real, evalErr := filepath.EvalSymlinks(clean)
	if evalErr != nil {
		real = clean
	}
	return clean, filepath.Clean(real), nil
}

// validateAdditionalDirs validates additional_dirs entries: each must be an
// existing directory, none may equal root or repeat (compared by realpath),
// 64 max (upstream schema limit). For non-admins each dir must also pass the
// path whitelist (AllowedParentRoots ∪ authorized project roots).
func (s *Service) validateAdditionalDirs(ctx context.Context, p tenancy.Principal, root string, rootReal string, dirs []string) ([]string, error) {
	if len(dirs) > maxDirs {
		return nil, invalidInputf("additional_dirs exceeds %d entries", maxDirs)
	}
	userRoots := s.userProjectRoots(ctx, p)
	seen := map[string]bool{rootReal: true}
	out := make([]string, 0, len(dirs))
	for i, raw := range dirs {
		clean, real, err := validateExistingDir(raw)
		if err != nil {
			return nil, err
		}
		if !p.IsAdmin() {
			resolved, perr := s.policy.CheckBrowse(ctx, p, userRoots, clean)
			if perr != nil {
				return nil, perr
			}
			clean = resolved
			if real != "" {
				real = filepath.Clean(real)
			}
		}
		if seen[real] {
			return nil, &DuplicateDirError{Index: i, Raw: raw, Directory: clean}
		}
		seen[real] = true
		out = append(out, clean)
	}
	return out, nil
}

// validateRootForCreate validates root for project creation: absolute,
// existing directory (or created when allowCreate), and for non-admins inside
// AllowedParentRoots via PathPolicy.ResolveWithinRoot.
func (s *Service) validateRootForCreate(ctx context.Context, p tenancy.Principal, raw string, allowCreate bool) (string, string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", "", invalidInputf("root is required")
	}
	if !filepath.IsAbs(trimmed) {
		return "", "", invalidInputf("root must be an absolute path")
	}
	clean := filepath.Clean(trimmed)
	if !p.IsAdmin() {
		resolved, err := s.policy.ResolveWithinRoot(clean)
		if err != nil {
			return "", "", err
		}
		clean = resolved
	}
	info, statErr := os.Stat(clean)
	if statErr != nil && errors.Is(statErr, os.ErrNotExist) && allowCreate {
		if mkErr := os.MkdirAll(clean, 0o755); mkErr != nil {
			return "", "", fmt.Errorf("projects: create root directory: %w", mkErr)
		}
		info, statErr = os.Stat(clean)
	}
	if statErr != nil {
		if errors.Is(statErr, os.ErrNotExist) {
			return "", "", fmt.Errorf("%w: %s", ErrDirNotFound, raw)
		}
		return "", "", fmt.Errorf("%w: %s", ErrDirNotFound, raw)
	}
	if !info.IsDir() {
		return "", "", fmt.Errorf("%w: %s", ErrDirNotDirectory, raw)
	}
	real, evalErr := filepath.EvalSymlinks(clean)
	if evalErr != nil {
		real = clean
	}
	return clean, filepath.Clean(real), nil
}

func (s *Service) isPostgres() bool {
	return s.db != nil && s.db.Dialect() != nil && s.db.Dialect().Name() == dialect.PG
}

func workspacePath(workspaceID string) string {
	return "/api/v1/workspaces/" + url.PathEscape(workspaceID)
}
