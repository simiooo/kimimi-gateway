package store

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestIdempotencyClaimConcurrent(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	svc := NewIdempotencyService(st.Bun())

	const workers = 100
	type outcome struct {
		result ClaimResult
		err    error
	}
	results := make(chan outcome, workers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			res, err := svc.Claim(ctx, "user-1", "idem-1", "POST /api/v1/projects", "hash-1", fmt.Sprintf("owner-%d", i), 1000)
			results <- outcome{result: res, err: err}
		}(i)
	}
	close(start)
	wg.Wait()
	close(results)

	acquired := 0
	inProgress := 0
	var winnerOwner string
	for out := range results {
		require.NoError(t, out.err)
		switch out.result.Kind {
		case ClaimAcquired:
			acquired++
			winnerOwner = out.result.OwnerToken
		case ClaimInProgress:
			inProgress++
		default:
			t.Fatalf("unexpected claim kind %q", out.result.Kind)
		}
	}
	require.Equal(t, 1, acquired)
	require.Equal(t, workers-1, inProgress)
	require.NotEmpty(t, winnerOwner)

	var count int
	require.NoError(t, st.SQLDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM idempotency_records`).Scan(&count))
	require.Equal(t, 1, count)

	// Complete with 200 and verify exact replay bytes.
	body := `{"ok":true,"text":"中文"}`
	require.NoError(t, svc.Complete(ctx, "user-1", "idem-1", 200, body, 2000))

	replay, err := svc.Claim(ctx, "user-1", "idem-1", "POST /api/v1/projects", "hash-1", "owner-new", 3000)
	require.NoError(t, err)
	require.Equal(t, ClaimReplay, replay.Kind)
	require.Equal(t, 200, replay.HTTPStatus)
	require.Equal(t, body, replay.ResponseJSON)

	// 202 async acceptance is cached as well.
	res202, err := svc.Claim(ctx, "user-1", "idem-202", "POST /api/v1/projects:sync", "hash-202", "owner-202", 4000)
	require.NoError(t, err)
	require.Equal(t, ClaimAcquired, res202.Kind)
	body202 := `{"job_id":"01JOBULID202","state":"accepted"}`
	require.NoError(t, svc.Complete(ctx, "user-1", "idem-202", 202, body202, 4100))
	replay202, err := svc.Claim(ctx, "user-1", "idem-202", "POST /api/v1/projects:sync", "hash-202", "owner-202b", 5000)
	require.NoError(t, err)
	require.Equal(t, ClaimReplay, replay202.Kind)
	require.Equal(t, 202, replay202.HTTPStatus)
	require.Equal(t, body202, replay202.ResponseJSON)
}

func TestIdempotencyKeyReused(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	svc := NewIdempotencyService(st.Bun())

	res, err := svc.Claim(ctx, "user-2", "idem-reuse", "POST /sessions", "hash-a", "owner-a", 1000)
	require.NoError(t, err)
	require.Equal(t, ClaimAcquired, res.Kind)

	// Same key, different request hash while in_flight.
	_, err = svc.Claim(ctx, "user-2", "idem-reuse", "POST /sessions", "hash-b", "owner-b", 1100)
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrIdempotencyKeyReused))

	// Same key, different endpoint while in_flight.
	_, err = svc.Claim(ctx, "user-2", "idem-reuse", "POST /sessions:fork", "hash-a", "owner-c", 1200)
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrIdempotencyKeyReused))

	require.NoError(t, svc.Complete(ctx, "user-2", "idem-reuse", 200, `{"id":"s1"}`, 1300))

	// Still rejected after completion.
	_, err = svc.Claim(ctx, "user-2", "idem-reuse", "POST /sessions", "hash-b", "owner-d", 1400)
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrIdempotencyKeyReused))
	_, err = svc.Claim(ctx, "user-2", "idem-reuse", "POST /other", "hash-a", "owner-e", 1400)
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrIdempotencyKeyReused))

	// Different user with same key is isolated.
	res, err = svc.Claim(ctx, "user-3", "idem-reuse", "POST /sessions", "hash-z", "owner-z", 1500)
	require.NoError(t, err)
	require.Equal(t, ClaimAcquired, res.Kind)
}

func TestIdempotencyTakeover(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	svc := NewIdempotencyService(st.Bun())

	res, err := svc.Claim(ctx, "user-4", "idem-stale", "POST /x", "hash-x", "owner-old", 1000)
	require.NoError(t, err)
	require.Equal(t, ClaimAcquired, res.Kind)

	taken, err := svc.Takeover(ctx, "user-4", "idem-stale", "POST /x", "hash-wrong", "owner-new", 2000, 3000)
	require.NoError(t, err)
	require.False(t, taken)

	// updated_at_ms 1000 is not older than staleBeforeMs 500.
	taken, err = svc.Takeover(ctx, "user-4", "idem-stale", "POST /x", "hash-x", "owner-new", 500, 3000)
	require.NoError(t, err)
	require.False(t, taken)

	// updated_at_ms 1000 is older than staleBeforeMs 2000 -> takeover succeeds.
	taken, err = svc.Takeover(ctx, "user-4", "idem-stale", "POST /x", "hash-x", "owner-new", 2000, 3000)
	require.NoError(t, err)
	require.True(t, taken)

	inFlight, err := svc.Claim(ctx, "user-4", "idem-stale", "POST /x", "hash-x", "owner-other", 3100)
	require.NoError(t, err)
	require.Equal(t, ClaimInProgress, inFlight.Kind)
	require.Equal(t, "owner-new", inFlight.OwnerToken)
	require.Equal(t, int64(3000), inFlight.UpdatedAtMs)
}

func TestIdempotencyCleanupPreservesInFlight(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	svc := NewIdempotencyService(st.Bun())

	// Done old row.
	res, err := svc.Claim(ctx, "u", "old-done", "ep", "h1", "o1", 1000)
	require.NoError(t, err)
	require.Equal(t, ClaimAcquired, res.Kind)
	require.NoError(t, svc.Complete(ctx, "u", "old-done", 200, `{"ok":1}`, 1100))

	// Done fresh row.
	res, err = svc.Claim(ctx, "u", "fresh-done", "ep", "h2", "o2", 5000)
	require.NoError(t, err)
	require.Equal(t, ClaimAcquired, res.Kind)
	require.NoError(t, svc.Complete(ctx, "u", "fresh-done", 200, `{"ok":2}`, 5100))

	// Stale in_flight row.
	res, err = svc.Claim(ctx, "u", "old-inflight", "ep", "h3", "o3", 1000)
	require.NoError(t, err)
	require.Equal(t, ClaimAcquired, res.Kind)

	deleted, err := svc.CleanupOlderThan(ctx, 3000)
	require.NoError(t, err)
	require.Equal(t, int64(1), deleted)

	var n int
	require.NoError(t, st.SQLDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM idempotency_records WHERE idem_key = 'old-done'`).Scan(&n))
	require.Equal(t, 0, n)
	require.NoError(t, st.SQLDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM idempotency_records WHERE idem_key = 'fresh-done'`).Scan(&n))
	require.Equal(t, 1, n)
	require.NoError(t, st.SQLDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM idempotency_records WHERE idem_key = 'old-inflight'`).Scan(&n))
	require.Equal(t, 1, n)

	// The fresh done row still replays.
	replay, err := svc.Claim(ctx, "u", "fresh-done", "ep", "h2", "o2b", 6000)
	require.NoError(t, err)
	require.Equal(t, ClaimReplay, replay.Kind)

	// The in_flight row is still in progress.
	inProg, err := svc.Claim(ctx, "u", "old-inflight", "ep", "h3", "o3b", 6000)
	require.NoError(t, err)
	require.Equal(t, ClaimInProgress, inProg.Kind)

	// Complete on a missing record reports ErrIdempotencyNotFound.
	err = svc.Complete(ctx, "u", "missing", 200, "{}", 7000)
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrIdempotencyNotFound))
}
