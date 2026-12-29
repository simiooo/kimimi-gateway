package tenancy

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// PathPolicy enforces the filesystem directory whitelist described in
// docs/PLAN.md §22.16(A)(3) for fs::browse, fs::suggest, fs::mkdir and
// fs::home (recent_roots).
//
// Path containment always compares path components with a separator boundary
// (path == root or prefix root+"/"), never bare strings.HasPrefix, so
// /base/proj_evil cannot bypass /base/proj.
type PathPolicy struct {
	// AllowedParentRoots holds the normalized (absolute, clean, symlink
	// resolved when existing) configured parent roots.
	AllowedParentRoots []string
	roots              []string
}

// NewPathPolicy validates and normalizes allowedParentRoots. Every root must
// be a non-empty absolute path. Existing roots are resolved through
// EvalSymlinks; missing roots are kept clean. Duplicates are removed while
// preserving order.
func NewPathPolicy(allowedParentRoots []string) (*PathPolicy, error) {
	normalized := make([]string, 0, len(allowedParentRoots))
	seen := make(map[string]bool, len(allowedParentRoots))
	for _, raw := range allowedParentRoots {
		root, err := normalizeRoot(raw)
		if err != nil {
			return nil, err
		}
		if seen[root] {
			continue
		}
		seen[root] = true
		normalized = append(normalized, root)
	}
	roots := append([]string(nil), normalized...)
	return &PathPolicy{AllowedParentRoots: normalized, roots: roots}, nil
}

func normalizeRoot(raw string) (string, error) {
	if strings.TrimSpace(raw) == "" {
		return "", errors.New("tenancy: allowed parent root must not be empty")
	}
	if !filepath.IsAbs(raw) {
		return "", fmt.Errorf("tenancy: allowed parent root %q must be absolute", raw)
	}
	clean := filepath.Clean(raw)
	info, err := os.Lstat(clean)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return clean, nil
		}
		return "", err
	}
	_ = info
	resolved, err := filepath.EvalSymlinks(clean)
	if err != nil {
		return "", err
	}
	return filepath.Clean(resolved), nil
}

func (p *PathPolicy) effectiveRoots() []string {
	if p == nil {
		return nil
	}
	if p.roots != nil {
		return p.roots
	}
	out := make([]string, 0, len(p.AllowedParentRoots))
	seen := make(map[string]bool, len(p.AllowedParentRoots))
	for _, raw := range p.AllowedParentRoots {
		root, err := normalizeRoot(raw)
		if err != nil {
			continue
		}
		if seen[root] {
			continue
		}
		seen[root] = true
		out = append(out, root)
	}
	return out
}

// canonicalizePath converts rawPath to a clean absolute path and resolves
// symlinks. When rawPath does not exist yet (for example a mkdir target), it
// walks up to the first existing ancestor, resolves that ancestor with
// EvalSymlinks, and reattaches the remaining suffix. This lets a not-yet-
// created nested path be validated against the whitelist while still
// detecting symlink escapes in any existing prefix.
func canonicalizePath(rawPath string) (string, error) {
	if strings.TrimSpace(rawPath) == "" {
		return "", errors.New("tenancy: empty path")
	}
	clean := filepath.Clean(rawPath)
	if !filepath.IsAbs(clean) {
		abs, err := filepath.Abs(clean)
		if err != nil {
			return "", err
		}
		clean = abs
	}

	current := clean
	var suffix []string
	for {
		_, lerr := os.Lstat(current)
		if lerr == nil {
			break
		}
		if !errors.Is(lerr, os.ErrNotExist) {
			return "", lerr
		}
		parent := filepath.Dir(current)
		if parent == current {
			break
		}
		suffix = append([]string{filepath.Base(current)}, suffix...)
		current = parent
	}

	resolved := current
	if _, lerr := os.Lstat(current); lerr == nil {
		r, err := filepath.EvalSymlinks(current)
		if err != nil {
			return "", err
		}
		resolved = r
	} else if !errors.Is(lerr, os.ErrNotExist) {
		return "", lerr
	}

	if len(suffix) == 0 {
		return filepath.Clean(resolved), nil
	}
	parts := append([]string{resolved}, suffix...)
	return filepath.Clean(filepath.Join(parts...)), nil
}

// isWithinRoot reports whether path is equal to root or lies beneath it,
// comparing on path-separator boundaries so sibling prefixes never match.
func isWithinRoot(path, root string) bool {
	if path == root {
		return true
	}
	if root == string(filepath.Separator) {
		return strings.HasPrefix(path, root)
	}
	return strings.HasPrefix(path, root+string(filepath.Separator))
}

func withinAnyRoot(path string, roots []string) bool {
	for _, root := range roots {
		if isWithinRoot(path, root) {
			return true
		}
	}
	return false
}

func pathForbidden(reason, rawPath string) error {
	path := rawPath
	if path != "" {
		path = filepath.Clean(path)
	}
	return &PathForbiddenError{Code: CodePathForbidden, Reason: reason, Path: path}
}

// ResolveWithinRoot canonicalizes rawPath (including nonexistent mkdir paths)
// and requires the result to fall inside AllowedParentRoots.
func (p *PathPolicy) ResolveWithinRoot(rawPath string) (string, error) {
	resolved, err := canonicalizePath(rawPath)
	if err != nil {
		return "", pathForbidden("invalid_path", rawPath)
	}
	if !withinAnyRoot(resolved, p.effectiveRoots()) {
		return "", pathForbidden("outside_allowed_roots", rawPath)
	}
	return resolved, nil
}

// allowedRoots returns the union of AllowedParentRoots and the canonicalized
// userProjectRoots (invalid or empty entries are skipped). Order is preserved
// and duplicates removed.
func (p *PathPolicy) allowedRoots(userProjectRoots []string) []string {
	base := p.effectiveRoots()
	out := make([]string, 0, len(base)+len(userProjectRoots))
	seen := make(map[string]bool, len(base)+len(userProjectRoots))
	add := func(root string) {
		if root == "" || seen[root] {
			return
		}
		seen[root] = true
		out = append(out, root)
	}
	for _, root := range base {
		add(root)
	}
	for _, raw := range userProjectRoots {
		if strings.TrimSpace(raw) == "" || !filepath.IsAbs(raw) {
			continue
		}
		resolved, err := canonicalizePath(raw)
		if err != nil {
			continue
		}
		add(resolved)
	}
	return out
}

// CheckBrowse validates GET /fs::browse?path= for p. Non-admin users may only
// browse inside AllowedParentRoots or their authorized project roots
// (userProjectRoots), and an empty path is rejected to prevent browsing "/".
// Returned path is the resolved real absolute path. Admins may browse any
// path; the path is still canonicalized (empty admin path resolves to "/").
func (p *PathPolicy) CheckBrowse(ctx context.Context, principal Principal, userProjectRoots []string, rawPath string) (string, error) {
	if err := contextErr(ctx); err != nil {
		return "", err
	}
	if principal.IsAdmin() {
		if strings.TrimSpace(rawPath) == "" {
			return string(filepath.Separator), nil
		}
		resolved, err := canonicalizePath(rawPath)
		if err != nil {
			return "", pathForbidden("invalid_path", rawPath)
		}
		return resolved, nil
	}
	if strings.TrimSpace(rawPath) == "" {
		return "", pathForbidden("empty_path", rawPath)
	}
	roots := p.allowedRoots(userProjectRoots)
	if len(roots) == 0 {
		return "", pathForbidden("no_allowed_roots", rawPath)
	}
	resolved, err := canonicalizePath(rawPath)
	if err != nil {
		return "", pathForbidden("invalid_path", rawPath)
	}
	if !withinAnyRoot(resolved, roots) {
		return "", pathForbidden("outside_allowed_roots", rawPath)
	}
	return resolved, nil
}

// CheckSuggestRoots validates fs::suggest roots. Non-admin callers must pass a
// non-empty roots list and every root must resolve inside AllowedParentRoots
// or userProjectRoots; a single violation rejects the whole request.
func (p *PathPolicy) CheckSuggestRoots(ctx context.Context, principal Principal, userProjectRoots, roots []string) error {
	if err := contextErr(ctx); err != nil {
		return err
	}
	if principal.IsAdmin() {
		for _, raw := range roots {
			if _, err := canonicalizePath(raw); err != nil {
				return pathForbidden("invalid_path", raw)
			}
		}
		return nil
	}
	if len(roots) == 0 {
		return pathForbidden("empty_roots", "")
	}
	allowed := p.allowedRoots(userProjectRoots)
	if len(allowed) == 0 {
		return pathForbidden("no_allowed_roots", "")
	}
	for _, raw := range roots {
		if strings.TrimSpace(raw) == "" {
			return pathForbidden("invalid_path", raw)
		}
		resolved, err := canonicalizePath(raw)
		if err != nil {
			return pathForbidden("invalid_path", raw)
		}
		if !withinAnyRoot(resolved, allowed) {
			return pathForbidden("outside_allowed_roots", raw)
		}
	}
	return nil
}

// CheckMkdir validates POST /fs::mkdir. Non-admin callers may only create
// directories inside AllowedParentRoots (user project roots do not extend
// mkdir). Admins still need a non-empty, canonicalizable path.
func (p *PathPolicy) CheckMkdir(ctx context.Context, principal Principal, rawPath string) (string, error) {
	if err := contextErr(ctx); err != nil {
		return "", err
	}
	if strings.TrimSpace(rawPath) == "" {
		return "", pathForbidden("empty_path", rawPath)
	}
	resolved, err := canonicalizePath(rawPath)
	if err != nil {
		return "", pathForbidden("invalid_path", rawPath)
	}
	if principal.IsAdmin() {
		return resolved, nil
	}
	roots := p.effectiveRoots()
	if len(roots) == 0 {
		return "", pathForbidden("no_allowed_roots", rawPath)
	}
	if !withinAnyRoot(resolved, roots) {
		return "", pathForbidden("outside_allowed_roots", rawPath)
	}
	return resolved, nil
}

// FilterRecentRoots filters fs::home recent_roots so non-admin users never
// see other users' private directories. Only paths inside AllowedParentRoots
// or userProjectRoots survive, in original order, deduplicated by canonical
// path. Admins keep all non-empty entries deduplicated as provided.
func (p *PathPolicy) FilterRecentRoots(principal Principal, userProjectRoots, recent []string) []string {
	out := make([]string, 0, len(recent))
	if principal.IsAdmin() {
		seen := make(map[string]bool, len(recent))
		for _, raw := range recent {
			if strings.TrimSpace(raw) == "" || seen[raw] {
				continue
			}
			seen[raw] = true
			out = append(out, raw)
		}
		return out
	}
	allowed := p.allowedRoots(userProjectRoots)
	seen := make(map[string]bool, len(recent))
	for _, raw := range recent {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		resolved, err := canonicalizePath(raw)
		if err != nil {
			continue
		}
		if !withinAnyRoot(resolved, allowed) {
			continue
		}
		if seen[resolved] {
			continue
		}
		seen[resolved] = true
		out = append(out, raw)
	}
	return out
}

// DefaultHomeDir returns the home directory reported by fs::home: the first
// AllowedParentRoot, falling back to the first usable userProjectRoot, or ""
// when neither exists. It never returns an arbitrary host user's home.
func (p *PathPolicy) DefaultHomeDir(_ Principal, userProjectRoots []string) string {
	if roots := p.effectiveRoots(); len(roots) > 0 {
		return roots[0]
	}
	for _, raw := range userProjectRoots {
		if strings.TrimSpace(raw) == "" || !filepath.IsAbs(raw) {
			continue
		}
		if resolved, err := canonicalizePath(raw); err == nil {
			return resolved
		}
	}
	return ""
}
