package locks

import (
	"errors"
	"fmt"
)

// Sentinel errors returned by the locks package.
var (
	// ErrLeaseExpired is returned when renewing a lease or drag lock whose
	// token is no longer the active owner (released, expired, or superseded
	// by a newer reentrant acquisition).
	ErrLeaseExpired = errors.New("locks: lease expired or released")

	// ErrManagerClosed is returned when an operation is attempted after
	// Manager.Close().
	ErrManagerClosed = errors.New("locks: manager closed")

	// ErrInvalidRequest is returned for malformed lock requests.
	ErrInvalidRequest = errors.New("locks: invalid request")

	// ErrInteractionOutcomeUnknown is returned when an interaction reply's
	// upstream outcome could not be determined (network error/timeout) and no
	// verification has confirmed that the upstream did not process it.
	ErrInteractionOutcomeUnknown = errors.New("locks: interaction outcome unknown; verification required")

	// ErrPermitReleased is returned when committing a FieldWritePermit after
	// it was already released without a commit.
	ErrPermitReleased = errors.New("locks: field write permit already released")
)

// CodedError is implemented by all structured lock errors so HTTP handlers can
// map them directly onto the Gateway error envelope defined in docs/PLAN.md
// §22.4 without parsing error strings.
type CodedError interface {
	error
	GatewayCode() int
	HTTPStatus() int
	Reason() string
}

// LockConflictError is returned (as the dedicated second return value, never
// as a plain error) when an L1 mutation lease or L2 drag lock is already held
// by another holder. It maps to HTTP 409 + Gateway code 42001
// (MUTATION_LOCKED). Callers should surface HolderName/Action/ExpiresAtMs in
// the UI ("张三 正在压缩上下文").
type LockConflictError struct {
	Scope        string
	Kind         string
	HolderUserID string
	HolderName   string
	Action       string
	LeaseID      string
	ExpiresAtMs  int64
}

func (e *LockConflictError) Error() string {
	return fmt.Sprintf("locks: %s locked by %s (%s) until %d", e.Scope, e.HolderName, e.Action, e.ExpiresAtMs)
}

func (e *LockConflictError) GatewayCode() int { return 42001 }
func (e *LockConflictError) HTTPStatus() int  { return 409 }
func (e *LockConflictError) Reason() string   { return "MUTATION_LOCKED" }

// FieldConflictError is returned when an L3 agent_config field write has a
// stale expected_field_rev and the target value differs from the current
// value. It maps to HTTP 409 + Gateway code 42003 (FIELD_CONFLICT).
type FieldConflictError struct {
	SessionID    string
	Field        string
	ExpectedRev  int64
	CurrentRev   int64
	CurrentValue string
	TargetValue  string
	LastWriterID string
	UpdatedAtMs  int64
}

func (e *FieldConflictError) Error() string {
	return fmt.Sprintf("locks: field %s conflict for session %s: expected rev %d, current rev %d (value=%q by %s)", e.Field, e.SessionID, e.ExpectedRev, e.CurrentRev, e.CurrentValue, e.LastWriterID)
}

func (e *FieldConflictError) GatewayCode() int { return 42003 }
func (e *FieldConflictError) HTTPStatus() int  { return 409 }
func (e *FieldConflictError) Reason() string   { return "FIELD_CONFLICT" }

// VersionConflictError is a generic optimistic version conflict carrying the
// current version and last writer for HTTP 409 + code 42005 (METADATA_CONFLICT)
// style responses.
type VersionConflictError struct {
	EntityKind      string
	EntityID        string
	Field           string
	ExpectedVersion int64
	CurrentVersion  int64
	CurrentValue    string
	RequestedValue  string
	UpdatedBy       string
	UpdatedAtMs     int64
}

func (e *VersionConflictError) Error() string {
	return fmt.Sprintf("locks: version conflict on %s/%s.%s: expected %d, current %d (updated by %s)", e.EntityKind, e.EntityID, e.Field, e.ExpectedVersion, e.CurrentVersion, e.UpdatedBy)
}

func (e *VersionConflictError) GatewayCode() int { return 42005 }
func (e *VersionConflictError) HTTPStatus() int  { return 409 }
func (e *VersionConflictError) Reason() string   { return "METADATA_CONFLICT" }

// MetadataConflictError is the L4 metadata conflict type. It is an alias of
// VersionConflictError so handlers can match either name while sharing the
// 42005 mapping.
type MetadataConflictError = VersionConflictError

// InteractionAlreadyDecidedError is returned when an interaction has already
// been decided with a different outcome. It maps to HTTP 409 + code 42006
// (INTERACTION_ALREADY_DECIDED), equivalent to upstream 40902 convergence.
type InteractionAlreadyDecidedError struct {
	InteractionID   string
	ExistingOutcome string
	DecidedByUserID string
	DecidedByName   string
	DecidedAtMs     int64
}

func (e *InteractionAlreadyDecidedError) Error() string {
	return fmt.Sprintf("locks: interaction %s already decided as %q by %s at %d", e.InteractionID, e.ExistingOutcome, e.DecidedByName, e.DecidedAtMs)
}

func (e *InteractionAlreadyDecidedError) GatewayCode() int { return 42006 }
func (e *InteractionAlreadyDecidedError) HTTPStatus() int  { return 409 }
func (e *InteractionAlreadyDecidedError) Reason() string   { return "INTERACTION_ALREADY_DECIDED" }

// InteractionPendingVerificationError is returned when a previous attempt to
// decide an interaction had an unknown outcome (timeout/network error) and no
// VerifyFn has confirmed whether the upstream processed it yet. Callers must
// NOT blindly retry with a different outcome; re-query/verify first.
type InteractionPendingVerificationError struct {
	InteractionID      string
	RequestedOutcome   string
	LastAttemptOutcome string
	LastAttemptByID    string
	LastAttemptByName  string
	LastAttemptAtMs    int64
}

func (e *InteractionPendingVerificationError) Error() string {
	return fmt.Sprintf("locks: interaction %s outcome pending verification (last attempt %q by %s)", e.InteractionID, e.LastAttemptOutcome, e.LastAttemptByName)
}

func (e *InteractionPendingVerificationError) GatewayCode() int { return 42006 }
func (e *InteractionPendingVerificationError) HTTPStatus() int  { return 409 }
func (e *InteractionPendingVerificationError) Reason() string {
	return "INTERACTION_VERIFICATION_PENDING"
}

// UpstreamError is returned by an interaction upstreamCall (or reported via
// InteractionUpstreamResult.UpstreamCode) to signal a deterministic upstream
// response such as 40902 (already decided), 41001/41002 (expired/cancelled).
type UpstreamError struct {
	Code int
	Msg  string
}

func (e *UpstreamError) Error() string {
	return fmt.Sprintf("locks: upstream interaction error code=%d msg=%s", e.Code, e.Msg)
}

func (e *UpstreamError) GatewayCode() int { return e.Code }

func (e *UpstreamError) HTTPStatus() int {
	switch e.Code {
	case 41001, 41002:
		return 410
	default:
		return 409
	}
}

func (e *UpstreamError) Reason() string {
	switch e.Code {
	case 40902:
		return "INTERACTION_ALREADY_DECIDED_UPSTREAM"
	case 41001, 41002:
		return "INTERACTION_EXPIRED_UPSTREAM"
	default:
		return "UPSTREAM_ERROR"
	}
}

// Upstream terminal interaction codes.
const (
	UpstreamCodeAlreadyDecided       = 40902
	UpstreamCodeInteractionExpired   = 41001
	UpstreamCodeInteractionCancelled = 41002
)

func isTerminalInteractionCode(code int) bool {
	switch code {
	case UpstreamCodeAlreadyDecided, UpstreamCodeInteractionExpired, UpstreamCodeInteractionCancelled:
		return true
	default:
		return false
	}
}
