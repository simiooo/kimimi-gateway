package projects

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strings"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/uptrace/bun"
)

// ListProjects returns the ACL-filtered project projection.
//
// Visibility rules (§22.16(A)):
//   - system admin sees every upstream workspace (unclaimed ones flagged
//     claimed=false/unclaimed=true, my_role="admin");
//   - a non-admin only sees claimed projects (at least one project_members
//     row) where they hold a membership role; unclaimed workspaces created
//     outside the Gateway (TUI) are hidden.
//
// Archived projects are hidden unless opts.IncludeArchived is true.
//
// Sort order (stable): most recently active first (project_meta.updated_at_ms
// descending, falling back to upstream last_opened_at), then effective name
// ascending, then workspace_id ascending.
func (s *Service) ListProjects(ctx context.Context, p tenancy.Principal, opts ListOptions) ([]ProjectSummary, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	items, err := s.listUpstreamWorkspaces(ctx)
	if err != nil {
		return nil, err
	}
	if len(items) == 0 {
		return []ProjectSummary{}, nil
	}
	ids := make([]string, 0, len(items))
	for _, ws := range items {
		if ws.ID != "" {
			ids = append(ids, ws.ID)
		}
	}
	rolesByWS, err := s.batchLoadRoles(ctx, ids)
	if err != nil {
		return nil, err
	}
	metaByWS, err := s.batchLoadMeta(ctx, ids)
	if err != nil {
		return nil, err
	}
	query := strings.ToLower(strings.TrimSpace(opts.Query))
	out := make([]ProjectSummary, 0, len(items))
	for _, ws := range items {
		roles := rolesByWS[ws.ID]
		claimed := len(roles) > 0
		if !p.IsAdmin() {
			if !claimed {
				continue
			}
			if _, ok := roles[p.UserID]; !ok {
				continue
			}
		}
		meta := metaByWS[ws.ID]
		if meta.WorkspaceID == "" {
			meta.WorkspaceID = ws.ID
		}
		if meta.Archived && !opts.IncludeArchived {
			continue
		}
		name := effectiveName(ws, meta)
		if query != "" {
			if !strings.Contains(strings.ToLower(name), query) && !strings.Contains(strings.ToLower(ws.Root), query) {
				continue
			}
		}
		out = append(out, s.summaryForWorkspace(ctx, p, ws, meta, roles))
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].UpdatedAtMs != out[j].UpdatedAtMs {
			return out[i].UpdatedAtMs > out[j].UpdatedAtMs
		}
		ni, nj := strings.ToLower(out[i].Name), strings.ToLower(out[j].Name)
		if ni != nj {
			return ni < nj
		}
		return out[i].WorkspaceID < out[j].WorkspaceID
	})
	return out, nil
}

// GetProject returns the project detail. Any project member (viewer+) may
// read it; trust state is fetched best-effort and omitted when upstream fails.
func (s *Service) GetProject(ctx context.Context, p tenancy.Principal, workspaceID string) (*ProjectDetail, error) {
	if _, err := s.requireRead(ctx, p, workspaceID); err != nil {
		return nil, err
	}
	ws, err := s.getUpstreamWorkspace(ctx, workspaceID)
	if err != nil {
		return nil, err
	}
	roles, err := s.loadProjectRoles(ctx, workspaceID)
	if err != nil {
		return nil, err
	}
	meta, _, err := s.loadMeta(ctx, workspaceID)
	if err != nil {
		return nil, err
	}
	summary := s.summaryForWorkspace(ctx, p, *ws, meta, roles)
	detail := &ProjectDetail{
		ProjectSummary: summary,
		Kind:           ws.Kind,
		MemberCount:    len(roles),
		CreatedAt:      ws.CreatedAt,
		LastOpenedAt:   ws.LastOpenedAt,
	}
	if resp, terr := s.doUpstream(ctx, "GET", workspacePath(workspaceID)+"/trust", nil, nil); terr == nil {
		var payload struct {
			Trusted bool `json:"trusted"`
		}
		if derr := decodeUpstreamData(resp, &payload); derr == nil {
			trusted := payload.Trusted
			detail.Trusted = &trusted
		}
	}
	return detail, nil
}

// CreateProject registers an upstream workspace rooted at input.Root with
// optional multi-folder additional_dirs, then writes the creator/owner into
// project_members in the same DB transaction. Non-admins must pick root inside
// PathPolicy.AllowedParentRoots and additional_dirs inside the allowed union.
func (s *Service) CreateProject(ctx context.Context, p tenancy.Principal, input CreateProjectInput) (*ProjectSummary, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	root, rootReal, err := s.validateRootForCreate(ctx, p, input.Root, input.CreateRootIfMissing)
	if err != nil {
		return nil, err
	}
	name := strings.TrimSpace(input.Name)
	if len([]rune(name)) > 100 {
		return nil, invalidInputf("name exceeds 100 characters")
	}
	dirs, err := s.validateAdditionalDirs(ctx, p, root, rootReal, input.AdditionalDirs)
	if err != nil {
		return nil, err
	}
	ownerUserID := p.UserID
	if p.IsAdmin() && strings.TrimSpace(input.OwnerUserID) != "" {
		ownerUserID = strings.TrimSpace(input.OwnerUserID)
	}
	if ownerUserID == "" {
		return nil, invalidInputf("owner user id is required")
	}
	grants := make(map[string]tenancy.Role, len(input.Members)+1)
	for uid, role := range input.Members {
		uid = strings.TrimSpace(uid)
		if uid == "" {
			return nil, invalidInputf("member user_id must not be empty")
		}
		if !role.Valid() {
			return nil, fmt.Errorf("%w: %q", tenancy.ErrInvalidRole, role)
		}
		grants[uid] = role
	}
	// The owner always owns the freshly created project; never store a lower
	// role for the owner even if input.Members also lists them.
	grants[ownerUserID] = tenancy.RoleOwner

	key := strings.TrimSpace(input.IdempotencyKey)
	hash := hashParts(
		"create", p.UserID, root, name, strings.Join(dirs, "\x1f"),
		ownerUserID, memberGrantsCanonical(grants), fmt.Sprintf("%t", input.CreateRootIfMissing),
	)
	return idempotentJSON(ctx, s, p.UserID, key, "POST /api/v1/projects", hash, func() (*ProjectSummary, error) {
		reqBody := struct {
			Root           string   `json:"root"`
			Name           string   `json:"name,omitempty"`
			AdditionalDirs []string `json:"additional_dirs,omitempty"`
			IdempotencyKey string   `json:"idempotency_key,omitempty"`
		}{
			Root:           root,
			Name:           name,
			AdditionalDirs: dirs,
			IdempotencyKey: upstreamIdempotencyKey(p.UserID, key),
		}
		resp, err := s.doUpstream(ctx, "POST", "/api/v1/workspaces", reqBody, nil)
		if err != nil {
			return nil, err
		}
		var ws upstreamWorkspace
		if err := decodeUpstreamData(resp, &ws); err != nil {
			return nil, err
		}
		if ws.ID == "" {
			return nil, errors.New("projects: upstream create workspace returned empty id")
		}
		nowMs := s.nowMs()
		if err := s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
			for uid, role := range grants {
				if _, _, err := upsertMemberUpgradeTx(ctx, tx, ws.ID, uid, role, nowMs); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return nil, err
		}
		roles, err := s.loadProjectRoles(ctx, ws.ID)
		if err != nil {
			return nil, err
		}
		meta, _, err := s.loadMeta(ctx, ws.ID)
		if err != nil {
			return nil, err
		}
		if meta.WorkspaceID == "" {
			meta.WorkspaceID = ws.ID
		}
		summary := s.summaryForWorkspace(ctx, p, ws, meta, roles)
		return &summary, nil
	})
}

// UpdateProject edits the project name and/or replaces additional_dirs.
// Requires editor or owner (CanManageMetadata). It never touches old sessions'
// cwd anchors (§20.6(A)). Supports Idempotency-Key and an optional L4
// metadata_rev optimistic version check backed by project_meta.updated_at_ms
// (upstream workspaces expose no updated_at version field).
func (s *Service) UpdateProject(ctx context.Context, p tenancy.Principal, workspaceID string, input UpdateProjectInput) (*ProjectSummary, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, err := s.requireManageMetadata(ctx, p, workspaceID); err != nil {
		return nil, err
	}
	if input.Name == nil && input.AdditionalDirs == nil {
		return nil, invalidInputf("at least one of name or additional_dirs is required")
	}
	current, err := s.getUpstreamWorkspace(ctx, workspaceID)
	if err != nil {
		return nil, err
	}
	var namePtr *string
	nameKey := "name=<nil>"
	if input.Name != nil {
		name := strings.TrimSpace(*input.Name)
		if name == "" {
			return nil, invalidInputf("name must not be empty")
		}
		if len([]rune(name)) > 100 {
			return nil, invalidInputf("name exceeds 100 characters")
		}
		namePtr = &name
		nameKey = "name=" + name
	}
	var dirs []string
	hasDirs := input.AdditionalDirs != nil
	if hasDirs {
		rootReal := realPathOrClean(current.Root)
		dirs, err = s.validateAdditionalDirs(ctx, p, current.Root, rootReal, *input.AdditionalDirs)
		if err != nil {
			return nil, err
		}
	}
	key := strings.TrimSpace(input.IdempotencyKey)
	revKey := "rev=<nil>"
	if input.MetadataRev != nil {
		revKey = fmt.Sprintf("rev=%d", *input.MetadataRev)
	}
	hash := hashParts("update", workspaceID, nameKey, fmt.Sprintf("dirs=%t", hasDirs), strings.Join(dirs, "\x1f"), revKey)
	return idempotentJSON(ctx, s, p.UserID, key, "PATCH /api/v1/projects/"+workspaceID, hash, func() (*ProjectSummary, error) {
		// L4 optimistic version check runs inside the idempotent execution so
		// a completed request can still be replayed with the same key.
		if input.MetadataRev != nil {
			meta, _, merr := s.loadMeta(ctx, workspaceID)
			if merr != nil {
				return nil, merr
			}
			if conflict := s.metadata.CheckMetadataChange("project", workspaceID, "metadata_rev", *input.MetadataRev, meta.UpdatedAtMs); conflict != nil {
				return nil, conflict
			}
		}
		reqBody := struct {
			Name           *string   `json:"name,omitempty"`
			AdditionalDirs *[]string `json:"additional_dirs,omitempty"`
		}{Name: namePtr}
		if hasDirs {
			d := dirs
			if d == nil {
				d = []string{}
			}
			reqBody.AdditionalDirs = &d
		}
		resp, err := s.doUpstream(ctx, "PATCH", workspacePath(workspaceID), reqBody, nil)
		if err != nil {
			return nil, err
		}
		var ws upstreamWorkspace
		if err := decodeUpstreamData(resp, &ws); err != nil {
			return nil, err
		}
		if ws.ID == "" {
			ws = *current
		}
		nowMs := s.nowMs()
		if err := s.upsertMetaRev(ctx, workspaceID, nowMs); err != nil {
			return nil, err
		}
		roles, err := s.loadProjectRoles(ctx, workspaceID)
		if err != nil {
			return nil, err
		}
		meta, _, err := s.loadMeta(ctx, workspaceID)
		if err != nil {
			return nil, err
		}
		summary := s.summaryForWorkspace(ctx, p, ws, meta, roles)
		return &summary, nil
	})
}

// SetPrimaryDir promotes newPrimaryPath to the workspace primary directory via
// the dedicated upstream POST /workspaces/{id}/primary endpoint.
//
// Upstream requires the target path to already belong to the workspace dir set
// (validated upstream with "path is not in the workspace dir set"). When the
// requested folder is new, we therefore PATCH additional_dirs first and only
// then POST /primary (patch-before-primary). Upstream automatically moves the
// old root into additional_dirs; old sessions keep their own cwd anchors and
// the response marks existing_sessions_cwd_unchanged=true (§20.6(A)).
func (s *Service) SetPrimaryDir(ctx context.Context, p tenancy.Principal, workspaceID, newPrimaryPath string) (*ProjectSummary, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, err := s.requireManageMetadata(ctx, p, workspaceID); err != nil {
		return nil, err
	}
	trimmed := strings.TrimSpace(newPrimaryPath)
	if trimmed == "" {
		return nil, invalidInputf("path is required")
	}
	if !filepath.IsAbs(trimmed) {
		return nil, invalidInputf("path must be absolute")
	}
	userRoots := s.userProjectRoots(ctx, p)
	resolved := trimmed
	if !p.IsAdmin() {
		r, err := s.policy.CheckBrowse(ctx, p, userRoots, trimmed)
		if err != nil {
			return nil, err
		}
		resolved = r
	}
	cleanNew, realNew, err := validateExistingDir(resolved)
	if err != nil {
		return nil, err
	}
	current, err := s.getUpstreamWorkspace(ctx, workspaceID)
	if err != nil {
		return nil, err
	}
	rootKey := canonicalKey(current.Root)
	newKey := realNew
	if newKey == "" {
		newKey = filepath.Clean(cleanNew)
	}
	matchedPath := cleanNew
	inSet := false
	if newKey == rootKey {
		inSet = true
		matchedPath = current.Root
	}
	if !inSet {
		for _, dir := range current.AdditionalDirs {
			if canonicalKey(dir) == newKey {
				inSet = true
				matchedPath = dir
				break
			}
		}
	}
	currentWS := *current
	if !inSet {
		// Step 1: extend the dir set via full-replace PATCH additional_dirs.
		newDirs := make([]string, 0, len(current.AdditionalDirs)+1)
		newDirs = append(newDirs, current.AdditionalDirs...)
		newDirs = append(newDirs, cleanNew)
		patchBody := struct {
			AdditionalDirs []string `json:"additional_dirs"`
		}{AdditionalDirs: newDirs}
		patchResp, perr := s.doUpstream(ctx, "PATCH", workspacePath(workspaceID), patchBody, nil)
		if perr != nil {
			return nil, perr
		}
		var patched upstreamWorkspace
		if derr := decodeUpstreamData(patchResp, &patched); derr != nil {
			return nil, derr
		}
		if patched.ID != "" {
			currentWS = patched
		} else {
			currentWS.AdditionalDirs = newDirs
		}
	}
	// Step 2: POST /primary {path}. On failure, re-read upstream state so logs
	// reflect whether step 1 persisted (no blind rollback).
	primaryBody := struct {
		Path string `json:"path"`
	}{Path: matchedPath}
	primaryResp, err := s.doUpstream(ctx, "POST", workspacePath(workspaceID)+"/primary", primaryBody, nil)
	if err != nil {
		if latest, rerr := s.getUpstreamWorkspace(ctx, workspaceID); rerr == nil {
			s.logger.Warn("projects: set primary failed after dir-set patch",
				"workspace_id", workspaceID, "root", latest.Root, "additional_dirs", latest.AdditionalDirs, "error", err)
		}
		return nil, err
	}
	var ws upstreamWorkspace
	if err := decodeUpstreamData(primaryResp, &ws); err != nil {
		return nil, err
	}
	if ws.ID == "" {
		ws = currentWS
		ws.Root = matchedPath
	}
	nowMs := s.nowMs()
	if err := s.upsertMetaRev(ctx, workspaceID, nowMs); err != nil {
		return nil, err
	}
	roles, err := s.loadProjectRoles(ctx, workspaceID)
	if err != nil {
		return nil, err
	}
	meta, _, err := s.loadMeta(ctx, workspaceID)
	if err != nil {
		return nil, err
	}
	summary := s.summaryForWorkspace(ctx, p, ws, meta, roles)
	summary.ExistingSessionsCwdUnchanged = true
	return &summary, nil
}

// ArchiveProject soft-archives a project (project_meta.archived=true). Only a
// project owner or system admin may archive. It never modifies the upstream
// workspace itself, keeping restore clean.
func (s *Service) ArchiveProject(ctx context.Context, p tenancy.Principal, workspaceID string) (*ArchiveResult, error) {
	return s.setArchived(ctx, p, workspaceID, true)
}

// RestoreProject clears project_meta.archived for a project.
func (s *Service) RestoreProject(ctx context.Context, p tenancy.Principal, workspaceID string) (*ArchiveResult, error) {
	return s.setArchived(ctx, p, workspaceID, false)
}

func (s *Service) setArchived(ctx context.Context, p tenancy.Principal, workspaceID string, archived bool) (*ArchiveResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, err := s.requireManageACL(ctx, p, workspaceID); err != nil {
		return nil, err
	}
	meta, found, err := s.loadMeta(ctx, workspaceID)
	if err != nil {
		return nil, err
	}
	current := found && meta.Archived
	changed := current != archived
	if changed {
		nowMs := s.nowMs()
		if _, err := s.db.ExecContext(ctx,
			`INSERT INTO project_meta (workspace_id, archived, custom_name, created_at_ms, updated_at_ms)
			 VALUES (?, ?, NULL, ?, ?)
			 ON CONFLICT (workspace_id) DO UPDATE SET archived = excluded.archived, updated_at_ms = excluded.updated_at_ms`,
			workspaceID, archived, nowMs, nowMs); err != nil {
			return nil, err
		}
	}
	return &ArchiveResult{WorkspaceID: workspaceID, Archived: archived, Changed: changed}, nil
}

// EnsureProjectCanAcceptWrites returns ErrProjectArchived when the project is
// soft-archived. Sessions/delivery layers call this before creating sessions or
// accepting prompts so archived projects reject new writes (403/409 at handler).
func (s *Service) EnsureProjectCanAcceptWrites(ctx context.Context, workspaceID string) error {
	if strings.TrimSpace(workspaceID) == "" {
		return invalidInputf("workspace_id is required")
	}
	var archived bool
	err := s.db.QueryRowContext(ctx, `SELECT archived FROM project_meta WHERE workspace_id = ?`, workspaceID).Scan(&archived)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if archived {
		return ErrProjectArchived
	}
	return nil
}

func (s *Service) upsertMetaRev(ctx context.Context, workspaceID string, nowMs int64) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO project_meta (workspace_id, archived, custom_name, created_at_ms, updated_at_ms)
		 VALUES (?, 0, NULL, ?, ?)
		 ON CONFLICT (workspace_id) DO UPDATE SET updated_at_ms = excluded.updated_at_ms`,
		workspaceID, nowMs, nowMs)
	return err
}

func realPathOrClean(raw string) string {
	if raw == "" {
		return ""
	}
	clean := filepath.Clean(raw)
	if real, err := filepath.EvalSymlinks(clean); err == nil {
		return filepath.Clean(real)
	}
	return clean
}

func canonicalKey(raw string) string {
	if strings.TrimSpace(raw) == "" {
		return ""
	}
	return realPathOrClean(raw)
}

func memberGrantsCanonical(grants map[string]tenancy.Role) string {
	keys := make([]string, 0, len(grants))
	for k := range grants {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(string(grants[k]))
		b.WriteByte(';')
	}
	return b.String()
}
