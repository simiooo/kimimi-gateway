// Package auth implements authentication and account management for the
// kimi-gateway: argon2id password hashing, JWT access tokens, opaque refresh
// tokens with rotation, invite codes, first-admin bootstrap, login rate
// limiting and one-time pairing codes.
//
// All public HTTP responses produced by this package use the unified gateway
// envelope {code, msg, data?, request_id, details?} (PLAN §22.4).
package auth

import (
	"errors"
	"time"
)

// Domain / repository sentinel errors.
//
// Convention for Repository lookups: Get* methods return (nil, nil) when the
// row does not exist. Only unexpected storage failures return a non-nil error.
var (
	ErrUsernameTaken         = errors.New("auth: username already taken")
	ErrBootstrapClosed       = errors.New("auth: bootstrap closed")
	ErrBootstrapTokenInvalid = errors.New("auth: bootstrap token invalid")
	ErrInvalidCredentials    = errors.New("auth: invalid credentials")
	ErrOldPasswordMismatch   = errors.New("auth: old password mismatch")
	ErrWeakPassword          = errors.New("auth: password too weak")
	ErrInvalidInput          = errors.New("auth: invalid input")
	ErrRefreshInvalid        = errors.New("auth: invalid refresh token")
	ErrRefreshExpired        = errors.New("auth: refresh token expired")
	ErrRefreshRevoked        = errors.New("auth: refresh token revoked")
	ErrRefreshReuse          = errors.New("auth: refresh token reuse detected")
	ErrInviteInvalid         = errors.New("auth: invite invalid")
	ErrInviteExpired         = errors.New("auth: invite expired")
	ErrInviteExhausted       = errors.New("auth: invite exhausted")
	ErrForbidden             = errors.New("auth: forbidden")
	ErrUnauthorized          = errors.New("auth: unauthorized")
	ErrUserNotFound          = errors.New("auth: user not found")
	ErrLastAdminProtected    = errors.New("auth: cannot remove or disable the last active admin")
	ErrCannotDisableSelf     = errors.New("auth: cannot disable your own account")
	ErrTooManyAttempts       = errors.New("auth: too many login attempts")
	ErrTokenExpired          = errors.New("auth: token expired")
	ErrTokenInvalid          = errors.New("auth: token invalid")
	ErrSigningSecretTooShort = errors.New("auth: signing secret must be at least 32 bytes")
)

// InputError is a validation failure whose reason/message are safe to expose
// to clients. It unwraps to ErrInvalidInput.
type InputError struct {
	Reason  string
	Message string
}

func (e *InputError) Error() string {
	if e.Reason == "" {
		return "auth: invalid input"
	}
	return "auth: invalid input: " + e.Reason
}

// Unwrap allows errors.Is(err, ErrInvalidInput).
func (e *InputError) Unwrap() error { return ErrInvalidInput }

func invalidInput(reason, message string) error {
	return &InputError{Reason: reason, Message: message}
}

// TooManyAttemptsError is returned while a username is in login cooldown.
// It unwraps to ErrTooManyAttempts.
type TooManyAttemptsError struct {
	RetryAfter time.Duration
}

func (e *TooManyAttemptsError) Error() string { return ErrTooManyAttempts.Error() }

// Unwrap allows errors.Is(err, ErrTooManyAttempts).
func (e *TooManyAttemptsError) Unwrap() error { return ErrTooManyAttempts }

// BootstrapRateLimitedError is returned while the bootstrap endpoint is in a
// failure cooldown. It is separate from TooManyAttemptsError so the HTTP layer
// can report a bootstrap-specific reason without exposing internals.
type BootstrapRateLimitedError struct {
	RetryAfter time.Duration
}

func (e *BootstrapRateLimitedError) Error() string { return "auth: too many bootstrap attempts" }
