package upstream

import (
	"errors"
	"fmt"
	"time"
)

var (
	// ErrUpstreamBanned is returned (wrapped by *BannedError) when the 42901
	// auth-failure ban cooldown is active and no network request is attempted.
	ErrUpstreamBanned = errors.New("upstream: auth ban cooldown active")

	// ErrShardDisconnected is returned when a shard WebSocket is not connected.
	ErrShardDisconnected = errors.New("upstream: websocket shard disconnected")

	// ErrShardClosed is returned when a shard has been closed.
	ErrShardClosed = errors.New("upstream: websocket shard closed")

	// ErrRequestTimeout is returned when an upstream WebSocket request does not
	// receive a matching response within its timeout.
	ErrRequestTimeout = errors.New("upstream: websocket request timed out")

	// ErrRegistryClosed is returned when operating on a closed registry.
	ErrRegistryClosed = errors.New("upstream: subscription registry closed")
)

// BannedError describes the remaining 42901 ban cooldown.
type BannedError struct {
	RetryAfter   time.Duration
	RetryAfterMs int64
}

func (e *BannedError) Error() string {
	return fmt.Sprintf("upstream: auth ban cooldown active, retry after %dms", e.RetryAfterMs)
}

func (e *BannedError) Is(target error) bool {
	return target == ErrUpstreamBanned
}

// APIError wraps an upstream envelope error (non-zero code).
type APIError struct {
	HTTPStatus int
	Code       int
	Msg        string
}

func (e *APIError) Error() string {
	if e.HTTPStatus > 0 {
		return fmt.Sprintf("upstream api error: http=%d code=%d msg=%s", e.HTTPStatus, e.Code, e.Msg)
	}
	return fmt.Sprintf("upstream api error: code=%d msg=%s", e.Code, e.Msg)
}
