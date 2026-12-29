package sessions

import (
	"encoding/json"
	"errors"
	"fmt"
)

var (
	// ErrInvalidInput covers malformed request fields (mapped to 40001).
	ErrInvalidInput = errors.New("sessions: invalid input")
	// ErrSessionNotFound covers unknown session IDs (mapped to 40401).
	ErrSessionNotFound = errors.New("sessions: session not found")
	// ErrTenantForbidden covers ACL refusals (mapped to 403 / 42010).
	ErrTenantForbidden = errors.New("sessions: tenant forbidden")
	// ErrIdempotencyKeyRequired is returned when a required idempotency key or
	// draft_ulid is missing (mapped to 40001).
	ErrIdempotencyKeyRequired = errors.New("sessions: idempotency key or draft_ulid is required")
	// ErrIdempotencyKeyReused is returned when the same key is reused with a
	// different request (mapped to 409 / 42002).
	ErrIdempotencyKeyReused = errors.New("sessions: idempotency key reused with different request")
	// ErrIdempotencyInProgress is returned when a concurrent request owning the
	// same key did not finish within the wait window (mapped to 409 / 42002).
	ErrIdempotencyInProgress = errors.New("sessions: idempotent request still in progress")
	// ErrPreparingFork is returned while a fork_to_edit target session is still
	// preparing (mapped to 409).
	ErrPreparingFork = errors.New("sessions: session is preparing fork")
	// ErrSessionArchived blocks sends on archived sessions.
	ErrSessionArchived = errors.New("sessions: session is archived")
	// ErrExpectedTurnsMismatch is returned when UndoRequest.expected_turn_ids
	// does not match the latest turns from upstream (409 / 42003).
	ErrExpectedTurnsMismatch = errors.New("sessions: expected turn ids do not match latest turns")
)

// UpstreamError wraps a non-success kap-server response so handlers can pass
// through the upstream numeric code and HTTP status.
type UpstreamError struct {
	HTTPStatus int
	Code       int
	Msg        string
	RequestID  string
	Data       json.RawMessage
}

func (e *UpstreamError) Error() string {
	return fmt.Sprintf("sessions: upstream error http=%d code=%d msg=%s", e.HTTPStatus, e.Code, e.Msg)
}

// TurnConflictError carries the latest turn list for expected_turn_ids
// mismatches (HTTP 409 code 42003).
type TurnConflictError struct {
	ExpectedTurnIDs []string
	LatestTurnIDs   []string
	Turns           []map[string]any
}

func (e *TurnConflictError) Error() string { return ErrExpectedTurnsMismatch.Error() }

func (e *TurnConflictError) Unwrap() error { return ErrExpectedTurnsMismatch }

// ConflictDetailError is a generic structured 409 error with a gateway code
// and details map (used for lock conflicts, field conflicts, etc.).
type ConflictDetailError struct {
	Code    int
	Status  int
	Reason  string
	Msg     string
	Details map[string]any
}

func (e *ConflictDetailError) Error() string {
	if e.Msg != "" {
		return e.Msg
	}
	return fmt.Sprintf("sessions: conflict (%s)", e.Reason)
}

func invalidInputf(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrInvalidInput}, args...)...)
}

func forbiddenf(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrTenantForbidden}, args...)...)
}
