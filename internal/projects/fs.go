package projects

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/internal/upstream"
)

// BrowseFS proxies GET /fs::browse after enforcing the root whitelist for
// non-admin users (AllowedParentRoots ∪ their authorized project roots). An
// empty path for non-admins resolves to PathPolicy.DefaultHomeDir and is still
// validated; "/" and other out-of-whitelist paths fail with a
// *tenancy.PathForbiddenError (HTTP 403 code 42007).
func (s *Service) BrowseFS(ctx context.Context, p tenancy.Principal, rawPath string) (*BrowseResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	reqPath := strings.TrimSpace(rawPath)
	userRoots := s.userProjectRoots(ctx, p)
	var checked string
	if p.IsAdmin() {
		if reqPath != "" {
			resolved, err := s.policy.CheckBrowse(ctx, p, nil, reqPath)
			if err != nil {
				return nil, err
			}
			checked = resolved
		}
	} else {
		if reqPath == "" {
			def := s.policy.DefaultHomeDir(p, userRoots)
			if def == "" {
				_, err := s.policy.CheckBrowse(ctx, p, userRoots, "")
				return nil, err
			}
			reqPath = def
		}
		resolved, err := s.policy.CheckBrowse(ctx, p, userRoots, reqPath)
		if err != nil {
			return nil, err
		}
		checked = resolved
	}
	rawQuery := ""
	if checked != "" {
		rawQuery = "?path=" + url.QueryEscape(checked)
	}
	resp, err := s.doUpstreamFs(ctx, http.MethodGet, "fs:browse", rawQuery, nil)
	if err != nil {
		return nil, err
	}
	var out BrowseResult
	if err := decodeUpstreamData(resp, &out); err != nil {
		return nil, err
	}
	if out.Entries == nil {
		out.Entries = []BrowseEntry{}
	}
	return &out, nil
}

// HomeFS proxies GET /fs::home with recent_roots filtered by PathPolicy and
// the home directory narrowed to an allowed directory for non-admin users, so
// no private project path is ever leaked (§22.16(A)(3)).
func (s *Service) HomeFS(ctx context.Context, p tenancy.Principal) (*HomeResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	resp, err := s.doUpstreamFs(ctx, http.MethodGet, "fs:home", "", nil)
	if err != nil {
		return nil, err
	}
	var data HomeResult
	if err := decodeUpstreamData(resp, &data); err != nil {
		return nil, err
	}
	if data.RecentRoots == nil {
		data.RecentRoots = []string{}
	}
	if p.IsAdmin() {
		recent := s.policy.FilterRecentRoots(p, nil, data.RecentRoots)
		if recent == nil {
			recent = []string{}
		}
		return &HomeResult{Home: data.Home, RecentRoots: recent}, nil
	}
	userRoots := s.userProjectRoots(ctx, p)
	recent := s.policy.FilterRecentRoots(p, userRoots, data.RecentRoots)
	if recent == nil {
		recent = []string{}
	}
	home := s.policy.DefaultHomeDir(p, userRoots)
	if home == "" && len(recent) > 0 {
		home = recent[0]
	}
	if home == "" {
		if _, err := s.policy.CheckBrowse(ctx, p, userRoots, ""); err != nil {
			return nil, err
		}
		return nil, &tenancy.PathForbiddenError{Code: tenancy.CodePathForbidden, Reason: "no_allowed_roots", Path: ""}
	}
	return &HomeResult{Home: home, RecentRoots: recent}, nil
}

// MkdirFS creates a directory under parentPath via upstream POST /fs::mkdir.
// name must be a single legal path segment; traversal attempts such as
// "../evil" or "a/b" are rejected before any upstream call.
func (s *Service) MkdirFS(ctx context.Context, p tenancy.Principal, parentPath, name string) (*MkdirResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateDirName(name); err != nil {
		return nil, err
	}
	parentTrim := strings.TrimSpace(parentPath)
	if parentTrim == "" {
		return nil, invalidInputf("parent path is required")
	}
	if !filepath.IsAbs(parentTrim) {
		return nil, invalidInputf("parent path must be absolute")
	}
	target := filepath.Join(filepath.Clean(parentTrim), name)
	resolved, err := s.policy.CheckMkdir(ctx, p, target)
	if err != nil {
		return nil, err
	}
	body := struct {
		Path string `json:"path"`
	}{Path: resolved}
	resp, err := s.doUpstreamFs(ctx, http.MethodPost, "fs:mkdir", "", body)
	if err != nil {
		return nil, err
	}
	var out MkdirResult
	if err := decodeUpstreamData(resp, &out); err != nil {
		return nil, err
	}
	if out.Path == "" {
		out.Path = resolved
	}
	return &out, nil
}

// validateDirName rejects empty names, dots and any path separators or NUL.
func validateDirName(name string) error {
	if strings.TrimSpace(name) == "" {
		return fmt.Errorf("%w: directory name is empty", ErrInvalidName)
	}
	if name == "." || name == ".." {
		return fmt.Errorf("%w: %q", ErrInvalidName, name)
	}
	if strings.ContainsAny(name, "/\\\x00") {
		return fmt.Errorf("%w: %q contains a path separator", ErrInvalidName, name)
	}
	if filepath.Base(name) != name {
		return fmt.Errorf("%w: %q is not a single path segment", ErrInvalidName, name)
	}
	return nil
}

// SuggestFS proxies POST /fs::suggest with roots validated against the
// whitelist for non-admins (empty roots default to the caller's allowed root
// set, never a whole-disk scan) and stream forced to false (§22.2(A)(3)).
func (s *Service) SuggestFS(ctx context.Context, p tenancy.Principal, roots []string, query string, limit int) (*SuggestResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	userRoots := s.userProjectRoots(ctx, p)
	effectiveRoots := make([]string, 0, len(roots))
	for _, r := range roots {
		if trimmed := strings.TrimSpace(r); trimmed != "" {
			effectiveRoots = append(effectiveRoots, trimmed)
		}
	}
	if len(effectiveRoots) == 0 {
		effectiveRoots = s.defaultSuggestRoots(p, userRoots)
		if len(effectiveRoots) == 0 {
			if err := s.policy.CheckSuggestRoots(ctx, p, userRoots, nil); err != nil {
				return nil, err
			}
			return nil, invalidInputf("roots is required")
		}
	}
	if err := s.policy.CheckSuggestRoots(ctx, p, userRoots, effectiveRoots); err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	body := struct {
		Roots           []string `json:"roots"`
		Query           string   `json:"query"`
		Limit           int      `json:"limit"`
		Stream          bool     `json:"stream"`
		FollowGitignore bool     `json:"follow_gitignore"`
		ShowHidden      bool     `json:"show_hidden"`
	}{
		Roots:  effectiveRoots,
		Query:  query,
		Limit:  limit,
		Stream: false,
	}
	resp, err := s.doUpstreamFs(ctx, http.MethodPost, "fs:suggest", "", body)
	if err != nil {
		return nil, err
	}
	var out SuggestResult
	if err := decodeUpstreamData(resp, &out); err != nil {
		return nil, err
	}
	if out.Items == nil {
		out.Items = []SuggestItem{}
	}
	return &out, nil
}

// defaultSuggestRoots builds the allowed default root set: AllowedParentRoots
// first, then the caller's authorized project roots, deduplicated and capped
// at 32 (upstream roots max).
func (s *Service) defaultSuggestRoots(p tenancy.Principal, userRoots []string) []string {
	out := make([]string, 0, 16)
	seen := make(map[string]bool)
	add := func(raw string) {
		raw = strings.TrimSpace(raw)
		if raw == "" || !filepath.IsAbs(raw) || seen[raw] {
			return
		}
		seen[raw] = true
		out = append(out, raw)
	}
	if s.policy != nil {
		for _, r := range s.policy.AllowedParentRoots {
			add(r)
		}
	}
	if !p.IsAdmin() {
		for _, r := range userRoots {
			add(r)
		}
	}
	if len(out) > 32 {
		out = out[:32]
	}
	return out
}

// doUpstreamFs calls the upstream fs endpoint using the single-colon action
// separator (Kimi CLI 2.11.0: /fs:suggest, /fs:browse, ...), falling back to
// the legacy double-colon spelling only when upstream reports HTTP 404 route
// not found. Other errors (validation 4xx, rate limit, network) are returned
// unchanged and never retried against a second path.
func (s *Service) doUpstreamFs(ctx context.Context, method, resource, rawQuery string, body any) (*upstream.UpstreamResponse, error) {
	single := "/api/v1/" + resource + rawQuery
	resp, err := s.doUpstream(ctx, method, single, body, nil)
	if err == nil {
		return resp, nil
	}
	var ue *UpstreamError
	if errors.As(err, &ue) && ue.HTTPStatus == http.StatusNotFound {
		legacy := "/api/v1/fs::" + strings.TrimPrefix(resource, "fs:") + rawQuery
		return s.doUpstream(ctx, method, legacy, body, nil)
	}
	return nil, err
}
