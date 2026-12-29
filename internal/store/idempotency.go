package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/uptrace/bun"
)

// ErrIdempotencyKeyReused is returned when an existing Idempotency-Key record
// belongs to a different endpoint or has a different request hash.
var ErrIdempotencyKeyReused = errors.New("store: idempotency key reused with different request hash or endpoint")

// ErrIdempotencyNotFound is returned when no idempotency record exists for the
// given (user_id, idem_key).
var ErrIdempotencyNotFound = errors.New("store: idempotency record not found")

// ClaimKind discriminates Claim outcomes (docs/PLAN.md §22.3(A), §22.17(G)).
type ClaimKind string

const (
	// ClaimAcquired means the caller owns the in-flight execution slot.
	ClaimAcquired ClaimKind = "acquired"
	// ClaimReplay means a completed response is stored and may be replayed.
	ClaimReplay ClaimKind = "replay"
	// ClaimInProgress means another request currently owns the in-flight slot.
	ClaimInProgress ClaimKind = "in_progress"
)

// ClaimResult is the explicit result of IdempotencyService.Claim.
type ClaimResult struct {
	Kind         ClaimKind
	OwnerToken   string
	HTTPStatus   int
	ResponseJSON string
	UpdatedAtMs  int64
}

// IdempotencyService implements the atomic Idempotency-Key store.
type IdempotencyService struct {
	db *bun.DB
}

// NewIdempotencyService constructs a service over the shared Bun handle.
func NewIdempotencyService(db *bun.DB) *IdempotencyService {
	return &IdempotencyService{db: db}
}

// Claim atomically claims (userID, key). It uses a single
// INSERT ... ON CONFLICT DO NOTHING and checks RowsAffected so concurrent
// callers can never both acquire the same key.
func (s *IdempotencyService) Claim(ctx context.Context, userID, key, endpoint, requestHash, ownerToken string, nowMs int64) (ClaimResult, error) {
	if userID == "" || key == "" {
		return ClaimResult{}, errors.New("store: user_id and idempotency key are required")
	}
	for attempt := 0; attempt < 3; attempt++ {
		res, err := s.db.ExecContext(ctx,
			`INSERT INTO idempotency_records
			     (user_id, idem_key, endpoint, request_hash, status, owner_token, created_at_ms, updated_at_ms)
			 VALUES (?, ?, ?, ?, 'in_flight', ?, ?, ?)
			 ON CONFLICT (user_id, idem_key) DO NOTHING`,
			userID, key, endpoint, requestHash, ownerToken, nowMs, nowMs)
		if err != nil {
			return ClaimResult{}, err
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return ClaimResult{}, err
		}
		if affected == 1 {
			return ClaimResult{Kind: ClaimAcquired, OwnerToken: ownerToken, UpdatedAtMs: nowMs}, nil
		}

		var rowEndpoint, rowHash, rowStatus string
		var rowOwner, rowResponse sql.NullString
		var rowHTTP sql.NullInt64
		var rowUpdated int64
		err = s.db.QueryRowContext(ctx,
			`SELECT endpoint, request_hash, status, owner_token, http_status, response_json, updated_at_ms
			 FROM idempotency_records WHERE user_id = ? AND idem_key = ?`,
			userID, key).Scan(&rowEndpoint, &rowHash, &rowStatus, &rowOwner, &rowHTTP, &rowResponse, &rowUpdated)
		if errors.Is(err, sql.ErrNoRows) {
			// The row was concurrently cleaned up between conflict and select; retry the claim.
			continue
		}
		if err != nil {
			return ClaimResult{}, err
		}
		if rowEndpoint != endpoint || rowHash != requestHash {
			return ClaimResult{}, ErrIdempotencyKeyReused
		}
		switch rowStatus {
		case "done":
			return ClaimResult{
				Kind:         ClaimReplay,
				HTTPStatus:   int(rowHTTP.Int64),
				ResponseJSON: rowResponse.String,
				UpdatedAtMs:  rowUpdated,
			}, nil
		case "in_flight":
			return ClaimResult{
				Kind:        ClaimInProgress,
				OwnerToken:  rowOwner.String,
				UpdatedAtMs: rowUpdated,
			}, nil
		default:
			return ClaimResult{}, fmt.Errorf("store: unknown idempotency status %q", rowStatus)
		}
	}
	return ClaimResult{}, errors.New("store: idempotency claim raced with concurrent cleanup")
}

// Takeover steals a stale in_flight claim whose updated_at_ms is older than
// staleBeforeMs, updating owner_token to newOwnerToken.
func (s *IdempotencyService) Takeover(ctx context.Context, userID, key, endpoint, requestHash, newOwnerToken string, staleBeforeMs, nowMs int64) (bool, error) {
	res, err := s.db.ExecContext(ctx,
		`UPDATE idempotency_records
		 SET owner_token = ?, updated_at_ms = ?
		 WHERE user_id = ? AND idem_key = ? AND endpoint = ? AND request_hash = ?
		   AND status = 'in_flight' AND updated_at_ms < ?`,
		newOwnerToken, nowMs, userID, key, endpoint, requestHash, staleBeforeMs)
	if err != nil {
		return false, err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return affected == 1, nil
}

// Complete stores the final response (including 202 async acceptance) and marks
// the record done. Only an in_flight record is updated; completing an already
// done record is a no-op.
func (s *IdempotencyService) Complete(ctx context.Context, userID, key string, httpStatus int, responseJSON string, nowMs int64) error {
	res, err := s.db.ExecContext(ctx,
		`UPDATE idempotency_records
		 SET status = 'done', http_status = ?, response_json = ?, owner_token = NULL, updated_at_ms = ?
		 WHERE user_id = ? AND idem_key = ? AND status = 'in_flight'`,
		httpStatus, responseJSON, nowMs, userID, key)
	if err != nil {
		return err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if affected == 1 {
		return nil
	}
	var status string
	err = s.db.QueryRowContext(ctx,
		`SELECT status FROM idempotency_records WHERE user_id = ? AND idem_key = ?`,
		userID, key).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: user=%s key=%s", ErrIdempotencyNotFound, userID, key)
	}
	if err != nil {
		return err
	}
	if status == "done" {
		return nil
	}
	return fmt.Errorf("store: idempotency record cannot complete from status %q", status)
}

// CleanupOlderThan deletes completed records whose updated_at_ms is older than
// cutoffMs. in_flight records are never deleted.
func (s *IdempotencyService) CleanupOlderThan(ctx context.Context, cutoffMs int64) (int64, error) {
	res, err := s.db.ExecContext(ctx,
		`DELETE FROM idempotency_records WHERE status = 'done' AND updated_at_ms < ?`,
		cutoffMs)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}
