package store

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/uptrace/bun"
)

func insertTestOutbox(t *testing.T, st *Store, promptID string, ready bool, createdAt, ttl int64) *OutboxPrompt {
	t.Helper()
	ctx := context.Background()
	var out *OutboxPrompt
	err := st.Bun().RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		p, err := InsertOutboxTx(ctx, tx, NewOutboxPrompt{
			PromptID:         promptID,
			SessionID:        "sess-1",
			AgentID:          "agent-1",
			UserID:           "user-1",
			AttachmentsReady: ready,
			BodyJSON:         `{"prompt_id":"` + promptID + `"}`,
			IntentTTLMs:      ttl,
			CreatedAtMs:      createdAt,
			UpdatedAtMs:      createdAt,
		})
		if err != nil {
			return err
		}
		out = p
		return nil
	})
	require.NoError(t, err)
	return out
}

func TestInsertOutboxConcurrentDeliverySeq(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	const n = 20
	seqs := make(chan int64, n)
	errs := make(chan error, n)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			var seq int64
			err := st.Bun().RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
				p, err := InsertOutboxTx(ctx, tx, NewOutboxPrompt{
					PromptID:         fmt.Sprintf("prompt-%02d", i),
					SessionID:        "sess-concurrent",
					AgentID:          "agent-main",
					UserID:           "user-1",
					AttachmentsReady: true,
					BodyJSON:         `{"n":1}`,
					IntentTTLMs:      60000,
					CreatedAtMs:      1000,
					UpdatedAtMs:      1000,
				})
				if err != nil {
					return err
				}
				seq = p.DeliverySeq
				return nil
			})
			if err != nil {
				errs <- err
				return
			}
			seqs <- seq
		}(i)
	}
	close(start)
	wg.Wait()
	close(seqs)
	close(errs)

	for err := range errs {
		require.NoError(t, err)
	}
	var got []int64
	for seq := range seqs {
		got = append(got, seq)
	}
	require.Len(t, got, n)
	sort.Slice(got, func(i, j int) bool { return got[i] < got[j] })
	for i, seq := range got {
		require.Equal(t, int64(i+1), seq)
	}

	var row OutboxPrompt
	require.NoError(t, st.SQLDB().QueryRowContext(ctx,
		`SELECT delivery_seq, delivery_state, upstream_prompt_id, body_rev, attempt_count
		 FROM outbox_prompts WHERE prompt_id = ?`, "prompt-00").
		Scan(&row.DeliverySeq, &row.DeliveryState, &row.UpstreamPromptID, &row.BodyRev, &row.AttemptCount))
	require.Equal(t, "pending", row.DeliveryState)
	require.Equal(t, "prompt-00", row.UpstreamPromptID)
	require.Equal(t, int64(1), row.BodyRev)
	require.Equal(t, int64(0), row.AttemptCount)

	p, err := GetOutbox(ctx, st.Bun(), "prompt-00")
	require.NoError(t, err)
	require.Equal(t, "user-1", p.UserID)
	require.True(t, p.AttachmentsReady)

	_, err = GetOutbox(ctx, st.Bun(), "missing-prompt")
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrOutboxNotFound))
}

func TestSetOutboxStateCASConcurrent(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	p := insertTestOutbox(t, st, "prompt-cas", true, 1000, 60000)
	require.Equal(t, "pending", p.DeliveryState)

	const n = 20
	results := make(chan bool, n)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			ok, err := SetOutboxStateCAS(ctx, st.Bun(), "prompt-cas", OutboxStatePending, OutboxStateDispatching, 2000)
			if err != nil {
				results <- false
				return
			}
			results <- ok
		}()
	}
	close(start)
	wg.Wait()
	close(results)

	wins := 0
	for ok := range results {
		if ok {
			wins++
		}
	}
	require.Equal(t, 1, wins)

	got, err := GetOutbox(ctx, st.Bun(), "prompt-cas")
	require.NoError(t, err)
	require.Equal(t, OutboxStateDispatching, got.DeliveryState)
	require.Equal(t, int64(2000), got.UpdatedAtMs)

	// Repeating the same CAS fails now.
	ok, err := SetOutboxStateCAS(ctx, st.Bun(), "prompt-cas", OutboxStatePending, OutboxStateDispatching, 3000)
	require.NoError(t, err)
	require.False(t, ok)
}

func TestRequestWithdrawStateBranches(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	cases := []struct {
		name        string
		start       string
		wantState   string
		wantChanged bool
	}{
		{name: "pending-to-withdrawn", start: OutboxStatePending, wantState: OutboxStateWithdrawn, wantChanged: true},
		{name: "dispatching-to-withdraw-requested", start: OutboxStateDispatching, wantState: OutboxStateWithdrawRequested, wantChanged: true},
		{name: "withdraw-requested-noop", start: OutboxStateWithdrawRequested, wantState: OutboxStateWithdrawRequested, wantChanged: false},
		{name: "withdrawn-noop", start: OutboxStateWithdrawn, wantState: OutboxStateWithdrawn, wantChanged: false},
		{name: "submitted-noop", start: OutboxStateSubmitted, wantState: OutboxStateSubmitted, wantChanged: false},
		{name: "expired-noop", start: OutboxStateExpiredToDraft, wantState: OutboxStateExpiredToDraft, wantChanged: false},
		{name: "failed-noop", start: OutboxStateFailed, wantState: OutboxStateFailed, wantChanged: false},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			promptID := fmt.Sprintf("withdraw-%d", i)
			insertTestOutbox(t, st, promptID, true, 1000, 60000)
			if tc.start != OutboxStatePending {
				ok, err := SetOutboxStateCAS(ctx, st.Bun(), promptID, OutboxStatePending, tc.start, 1500)
				require.NoError(t, err)
				require.True(t, ok)
			}
			var result WithdrawResult
			err := st.Bun().RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
				var err error
				result, err = RequestWithdraw(ctx, tx, promptID, 2000)
				return err
			})
			require.NoError(t, err)
			require.Equal(t, tc.wantState, result.State)
			require.Equal(t, tc.wantChanged, result.Changed)
			got, err := GetOutbox(ctx, st.Bun(), promptID)
			require.NoError(t, err)
			require.Equal(t, tc.wantState, got.DeliveryState)
		})
	}

	err := st.Bun().RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		_, err := RequestWithdraw(ctx, tx, "does-not-exist", 2000)
		return err
	})
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrOutboxNotFound))
}

func TestExpireDueOutbox(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	// Due at 2000 (created 1000 + ttl 1000 = 2000), boundary included.
	insertTestOutbox(t, st, "due", true, 1000, 1000)
	// Not due until 2500.
	insertTestOutbox(t, st, "not-due", true, 1500, 1000)
	// Dispatching row is never expired by ExpireDueOutbox.
	insertTestOutbox(t, st, "dispatching", true, 1000, 1000)
	_, err := SetOutboxStateCAS(ctx, st.Bun(), "dispatching", OutboxStatePending, OutboxStateDispatching, 1100)
	require.NoError(t, err)
	// Terminal row is untouched even if old.
	insertTestOutbox(t, st, "terminal", true, 1000, 1000)
	_, err = SetOutboxStateCAS(ctx, st.Bun(), "terminal", OutboxStatePending, OutboxStateFailed, 1100)
	require.NoError(t, err)

	var expired []OutboxPrompt
	err = st.Bun().RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		var err error
		expired, err = ExpireDueOutbox(ctx, tx, 2000)
		return err
	})
	require.NoError(t, err)
	require.Len(t, expired, 1)
	require.Equal(t, "due", expired[0].PromptID)
	require.Equal(t, OutboxStateExpiredToDraft, expired[0].DeliveryState)
	require.Equal(t, int64(2000), expired[0].UpdatedAtMs)

	got, err := GetOutbox(ctx, st.Bun(), "due")
	require.NoError(t, err)
	require.Equal(t, OutboxStateExpiredToDraft, got.DeliveryState)
	require.Equal(t, int64(2000), got.UpdatedAtMs)

	got, err = GetOutbox(ctx, st.Bun(), "not-due")
	require.NoError(t, err)
	require.Equal(t, OutboxStatePending, got.DeliveryState)

	got, err = GetOutbox(ctx, st.Bun(), "dispatching")
	require.NoError(t, err)
	require.Equal(t, OutboxStateDispatching, got.DeliveryState)

	got, err = GetOutbox(ctx, st.Bun(), "terminal")
	require.NoError(t, err)
	require.Equal(t, OutboxStateFailed, got.DeliveryState)

	// Second run at the same time expires nothing.
	err = st.Bun().RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		expired, err = ExpireDueOutbox(ctx, tx, 2000)
		return err
	})
	require.NoError(t, err)
	require.Empty(t, expired)
}
