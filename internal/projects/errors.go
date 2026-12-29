package projects

import (
	"errors"
	"fmt"
)

// Sentinel errors returned by the projects service. HTTP handlers map them to
// the Gateway response envelope (docs/PLAN.md §22.4) without parsing strings.
var (
	// ErrInvalidInput covers malformed or rejected request parameters.
	ErrInvalidInput = errors.New("projects: invalid input")
	// ErrInvalidName covers an invalid directory name segment for fs::mkdir.
	ErrInvalidName = errors.New("projects: invalid directory name")
	// ErrDuplicateDir mirrors upstream WORKSPACE_DUPLICATE_DIR (40006).
	ErrDuplicateDir = errors.New("projects: duplicate directory")
	// ErrDirNotFound mirrors upstream FS_PATH_NOT_FOUND (40409).
	ErrDirNotFound = errors.New("projects: directory does not exist")
	// ErrDirNotDirectory mirrors upstream FS_PATH_NOT_FOUND for non-dirs.
	ErrDirNotDirectory = errors.New("projects: path is not a directory")
	// ErrWorkspaceNotFound mirrors upstream WORKSPACE_NOT_FOUND (40410).
	ErrWorkspaceNotFound = errors.New("projects: workspace not found")
	// ErrProjectArchived is returned by EnsureProjectCanAcceptWrites.
	ErrProjectArchived = errors.New("projects: project is archived")
	// ErrAlreadyMember is returned when a caller already has the requested
	// role or higher in a project.
	ErrAlreadyMember = errors.New("projects: already a member")
	// ErrUnclaimedProject is returned when a non-admin tries to join a
	// workspace with no project_members rows (§22.16(A)).
	ErrUnclaimedProject = errors.New("projects: project is unclaimed")
	// ErrAlreadyClaimed is returned when ClaimWorkspace races or targets an
	// already-claimed workspace.
	ErrAlreadyClaimed = errors.New("projects: project already claimed")
	// ErrJoinRequestNotFound is returned for unknown join request ids.
	ErrJoinRequestNotFound = errors.New("projects: join request not found")
	// ErrJoinRequestAlreadyDecided is returned when a decision conflicts with
	// the already-recorded one.
	ErrJoinRequestAlreadyDecided = errors.New("projects: join request already decided")
	// ErrIdempotencyInProgress is returned when a concurrent request with the
	// same Idempotency-Key has not completed within the wait window.
	ErrIdempotencyInProgress = errors.New("projects: idempotent request still in progress")
	// ErrTenantForbidden covers ACL/tenant refusals (HTTP 403 code 42010).
	ErrTenantForbidden = errors.New("projects: tenant forbidden")
	// ErrUIPreferenceTypeMismatch mirrors upstream 40942.
	ErrUIPreferenceTypeMismatch = errors.New("projects: ui preference type mismatch")
	// ErrUIPreferenceKeyForbidden covers non-whitelisted ui-preferences keys.
	ErrUIPreferenceKeyForbidden = errors.New("projects: ui preference key forbidden")
)

// DuplicateDirError carries the offending index/path for upstream 40006 style
// details. It matches ErrDuplicateDir through Is.
type DuplicateDirError struct {
	Index     int
	Raw       string
	Directory string
}

func (e *DuplicateDirError) Error() string {
	return fmt.Sprintf("projects: duplicate source folder: %s", e.Directory)
}

func (e *DuplicateDirError) Is(target error) bool { return target == ErrDuplicateDir }

// UpstreamError wraps a non-success kap-server envelope or HTTP status so the
// handler can pass through the upstream numeric code and HTTP status.
type UpstreamError struct {
	HTTPStatus int
	Code       int
	Msg        string
	RequestID  string
}

func (e *UpstreamError) Error() string {
	return fmt.Sprintf("projects: upstream error http=%d code=%d msg=%s", e.HTTPStatus, e.Code, e.Msg)
}

func invalidInputf(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrInvalidInput}, args...)...)
}

func forbidden(reason string) error {
	if reason == "" {
		return ErrTenantForbidden
	}
	return fmt.Errorf("%w: %s", ErrTenantForbidden, reason)
}
