package autorecover

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/stretchr/testify/require"
)

func newTestNotes(t *testing.T, st *store.Store, clock *fakeClock) *NoteService {
	t.Helper()
	return &NoteService{DB: st.Bun(), Clock: clock.Now}
}

func TestEnqueueNoteDefaults(t *testing.T) {
	st := openTestStore(t)
	clock := newFakeClock()
	ns := newTestNotes(t, st, clock)
	note, err := ns.EnqueueNote(context.Background(), InputNote{
		SessionID: "s1",
		Body:      "hello note",
	})
	require.NoError(t, err)
	require.Len(t, note.NoteID, 26)
	require.Equal(t, "s1", note.SessionID)
	require.Equal(t, "*", note.AgentID)
	require.Equal(t, NoteKindBridgeError, note.Kind)
	require.Equal(t, NoteStatusPending, note.Status)
	require.Equal(t, 0, note.DeliveryCount)
	require.Equal(t, DefaultMaxDeliveries, note.MaxDeliveries)
	require.Nil(t, note.DeliveredAtMs)
	require.Nil(t, note.LastClaimToken)
	require.Equal(t, clock.Now().UnixMilli(), note.CreatedAtMs)

	fetched, err := ns.GetNote(context.Background(), note.NoteID)
	require.NoError(t, err)
	require.Equal(t, note.NoteID, fetched.NoteID)
	require.Equal(t, "hello note", fetched.Body)
}

func TestEnqueueNoteValidationAndOverrides(t *testing.T) {
	st := openTestStore(t)
	clock := newFakeClock()
	ns := newTestNotes(t, st, clock)
	_, err := ns.EnqueueNote(context.Background(), InputNote{Body: "no session"})
	require.Error(t, err)

	note, err := ns.EnqueueNote(context.Background(), InputNote{
		NoteID:        "01CUSTOMNOTEID0000000000000",
		SessionID:     "s2",
		AgentID:       "helper",
		Body:          "custom",
		Kind:          NoteKindProcessRestart,
		MaxDeliveries: 5,
	})
	require.NoError(t, err)
	require.Equal(t, "01CUSTOMNOTEID0000000000000", note.NoteID)
	require.Equal(t, "helper", note.AgentID)
	require.Equal(t, NoteKindProcessRestart, note.Kind)
	require.Equal(t, 5, note.MaxDeliveries)
}

func TestClaimNotesAtomicBasicAndAnchor(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	ns := newTestNotes(t, st, clock)

	n1, err := ns.EnqueueNote(ctx, InputNote{NoteID: "01AAAAAAAAAAAAAAAAAAAAAAAA", SessionID: "s1", Body: "first note"})
	require.NoError(t, err)
	clock.Advance(5 * time.Millisecond)
	n2, err := ns.EnqueueNote(ctx, InputNote{NoteID: "01BBBBBBBBBBBBBBBBBBBBBBBB", SessionID: "s1", Body: "second note"})
	require.NoError(t, err)

	claimed, joined, err := ns.ClaimNotesForHook(ctx, "s1", "main", 3, 2000, 800, "PostToolBatch")
	require.NoError(t, err)
	require.Len(t, claimed, 2)
	require.Equal(t, n1.NoteID, claimed[0].NoteID)
	require.Equal(t, n2.NoteID, claimed[1].NoteID)
	require.Contains(t, claimed[0].Text, "first note")
	require.Contains(t, claimed[0].Text, "[relay_note_id:01AAAAAAAA]")
	require.Contains(t, claimed[1].Text, "[relay_note_id:01BBBBBBBB]")
	require.Contains(t, joined, "first note")
	require.Contains(t, joined, "second note")
	require.LessOrEqual(t, runeLen(joined), 2000)

	for _, id := range []string{n1.NoteID, n2.NoteID} {
		fetched, err := ns.GetNote(ctx, id)
		require.NoError(t, err)
		require.Equal(t, NoteStatusDelivered, fetched.Status)
		require.Equal(t, 1, fetched.DeliveryCount)
		require.NotNil(t, fetched.DeliveredAtMs)
		require.NotNil(t, fetched.LastClaimToken)
	}

	// Second claim returns nothing while notes are delivered.
	claimed2, joined2, err := ns.ClaimNotesForHook(ctx, "s1", "main", 3, 2000, 800, "PostToolBatch")
	require.NoError(t, err)
	require.Empty(t, claimed2)
	require.Equal(t, "", joined2)
}

func TestClaimNotesAgentMatching(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	ns := newTestNotes(t, st, clock)

	_, err := ns.EnqueueNote(ctx, InputNote{NoteID: "01WILDCARD0000000000000000", SessionID: "s1", AgentID: "*", Body: "all agents"})
	require.NoError(t, err)
	_, err = ns.EnqueueNote(ctx, InputNote{NoteID: "01HELPERONLY00000000000000", SessionID: "s1", AgentID: "helper", Body: "helper only"})
	require.NoError(t, err)

	claimed, _, err := ns.ClaimNotesForHook(ctx, "s1", "main", 3, 2000, 800, "SessionStart")
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	require.Equal(t, "01WILDCARD0000000000000000", claimed[0].NoteID)

	claimed, _, err = ns.ClaimNotesForHook(ctx, "s1", "helper", 3, 2000, 800, "SessionStart")
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	require.Equal(t, "01HELPERONLY00000000000000", claimed[0].NoteID)

	// A different agent does not see helper-specific notes.
	claimed, _, err = ns.ClaimNotesForHook(ctx, "s1", "other", 3, 2000, 800, "SessionStart")
	require.NoError(t, err)
	require.Empty(t, claimed)
}

func TestClaimNotesRuneTruncationUTF8Safe(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	ns := newTestNotes(t, st, clock)

	body := strings.Repeat("汉", 1000)
	// Make sure rune length is 1000 and byte length is 3000.
	require.Equal(t, 3000, len(body))
	note, err := ns.EnqueueNote(ctx, InputNote{
		NoteID:    "01TRUNC0000000000000000000",
		SessionID: "s1",
		Body:      body,
	})
	require.NoError(t, err)

	claimed, joined, err := ns.ClaimNotesForHook(ctx, "s1", "main", 3, 2000, 800, "PostToolBatch")
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	require.True(t, utf8.ValidString(claimed[0].Text))
	anchor := "[relay_note_id:01TRUNC000]"
	require.True(t, strings.HasSuffix(claimed[0].Text, anchor))
	bodyPart := strings.TrimSuffix(claimed[0].Text, "\n"+anchor)
	require.Equal(t, 800, runeLen(bodyPart))
	require.Equal(t, strings.Repeat("汉", 800), bodyPart)
	require.Equal(t, runeLen(claimed[0].Text), runeLen(joined))
	require.LessOrEqual(t, runeLen(claimed[0].Text), DefaultMaxPerNoteRunes+runeLen(anchor)+1)
	_ = note
}

func TestClaimNotesMaxCountClampedToThree(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	ns := newTestNotes(t, st, clock)
	for i := 0; i < 5; i++ {
		_, err := ns.EnqueueNote(ctx, InputNote{SessionID: "s1", Body: "small note"})
		require.NoError(t, err)
		clock.Advance(time.Millisecond)
	}
	claimed, _, err := ns.ClaimNotesForHook(ctx, "s1", "main", 50, 5000, 900, "PostToolBatch")
	require.NoError(t, err)
	require.Len(t, claimed, 3)
}

func TestClaimNotesTotalBudgetAndSkipRule(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	ns := newTestNotes(t, st, clock)

	_, err := ns.EnqueueNote(ctx, InputNote{
		NoteID:    "01LONGNOTE00000000000000000",
		SessionID: "s1",
		Body:      strings.Repeat("长", 500),
	})
	require.NoError(t, err)
	clock.Advance(time.Millisecond)
	_, err = ns.EnqueueNote(ctx, InputNote{
		NoteID:    "01SHORTNOTE0000000000000000",
		SessionID: "s1",
		Body:      "short",
	})
	require.NoError(t, err)

	// maxPerNoteRunes=80 makes the long note rendered length 80+1+26=107,
	// which exceeds the 100 total budget and is skipped; the short note fits.
	claimed, joined, err := ns.ClaimNotesForHook(ctx, "s1", "main", 3, 100, 80, "PostToolBatch")
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	require.Equal(t, "01SHORTNOTE0000000000000000", claimed[0].NoteID)
	require.Contains(t, joined, "short")
	require.LessOrEqual(t, runeLen(joined), 100)

	// The skipped long note stays pending and can be claimed later with a
	// larger budget and clamped per-note limit.
	claimed2, joined2, err := ns.ClaimNotesForHook(ctx, "s1", "main", 3, 2000, 800, "PostToolBatch")
	require.NoError(t, err)
	require.Len(t, claimed2, 1)
	require.Equal(t, "01LONGNOTE00000000000000000", claimed2[0].NoteID)
	require.LessOrEqual(t, runeLen(joined2), 2000)
}

func TestClaimNotesBudgetMultipleNotesFits(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	ns := newTestNotes(t, st, clock)
	for i := 0; i < 3; i++ {
		_, err := ns.EnqueueNote(ctx, InputNote{
			SessionID: "s1",
			Body:      strings.Repeat("a", 700),
		})
		require.NoError(t, err)
		clock.Advance(time.Millisecond)
	}
	claimed, joined, err := ns.ClaimNotesForHook(ctx, "s1", "main", 3, 2000, 800, "PostToolBatch")
	require.NoError(t, err)
	// Each rendered item is 700+1+26=727; 2 items joined = 727+1+727=1455 fits;
	// a third would need 2183 > 2000 and is skipped.
	require.Len(t, claimed, 2)
	require.LessOrEqual(t, runeLen(joined), 2000)
}

func TestClaimNotesConcurrentNoDuplicates(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	ns := newTestNotes(t, st, clock)

	const noteCount = 10
	expectedIDs := make(map[string]bool)
	for i := 0; i < noteCount; i++ {
		note, err := ns.EnqueueNote(ctx, InputNote{
			SessionID: "s1",
			Body:      "concurrent note",
		})
		require.NoError(t, err)
		expectedIDs[note.NoteID] = true
		clock.Advance(time.Millisecond)
	}

	const goroutines = 20
	var wg sync.WaitGroup
	start := make(chan struct{})
	type result struct {
		notes  []ClaimedNote
		joined string
		err    error
	}
	results := make(chan result, goroutines)
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			notes, joined, err := ns.ClaimNotesForHook(ctx, "s1", "main", 3, 2000, 800, "PostToolBatch")
			results <- result{notes: notes, joined: joined, err: err}
		}()
	}
	close(start)
	wg.Wait()
	close(results)

	seen := make(map[string]int)
	totalClaimed := 0
	for res := range results {
		require.NoError(t, res.err)
		require.LessOrEqual(t, runeLen(res.joined), 2000)
		for _, n := range res.notes {
			require.Truef(t, expectedIDs[n.NoteID], "unexpected note %s", n.NoteID)
			seen[n.NoteID]++
			totalClaimed++
			require.LessOrEqual(t, runeLen(n.Text), DefaultMaxPerNoteRunes+30)
		}
	}
	require.Equal(t, noteCount, totalClaimed, "all notes should be claimed exactly once")
	require.Len(t, seen, noteCount)
	for id, count := range seen {
		require.Equalf(t, 1, count, "note %s claimed %d times", id, count)
	}
}

func TestConfirmConsumedBySession(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	ns := newTestNotes(t, st, clock)
	n1, err := ns.EnqueueNote(ctx, InputNote{SessionID: "s1", AgentID: "main", Body: "one"})
	require.NoError(t, err)
	n2, err := ns.EnqueueNote(ctx, InputNote{SessionID: "s1", AgentID: "helper", Body: "two"})
	require.NoError(t, err)
	_, _, err = ns.ClaimNotesForHook(ctx, "s1", "main", 3, 2000, 800, "PostToolBatch")
	require.NoError(t, err)
	_, _, err = ns.ClaimNotesForHook(ctx, "s1", "helper", 3, 2000, 800, "PostToolBatch")
	require.NoError(t, err)

	count, err := ns.ConfirmConsumedBySession(ctx, "s1")
	require.NoError(t, err)
	require.Equal(t, int64(2), count)
	for _, id := range []string{n1.NoteID, n2.NoteID} {
		note, err := ns.GetNote(ctx, id)
		require.NoError(t, err)
		require.Equal(t, NoteStatusConsumed, note.Status)
		require.Equal(t, 1, note.DeliveryCount)
	}
	count2, err := ns.ConfirmConsumedBySession(ctx, "s1")
	require.NoError(t, err)
	require.Equal(t, int64(0), count2)
}

func TestConfirmConsumedBySessionAgentFilter(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	ns := newTestNotes(t, st, clock)
	mainNote, err := ns.EnqueueNote(ctx, InputNote{SessionID: "s1", AgentID: "main", Body: "main note"})
	require.NoError(t, err)
	helperNote, err := ns.EnqueueNote(ctx, InputNote{SessionID: "s1", AgentID: "helper", Body: "helper note"})
	require.NoError(t, err)
	_, _, err = ns.ClaimNotesForHook(ctx, "s1", "main", 3, 2000, 800, "PostToolBatch")
	require.NoError(t, err)
	_, _, err = ns.ClaimNotesForHook(ctx, "s1", "helper", 3, 2000, 800, "PostToolBatch")
	require.NoError(t, err)

	count, err := ns.ConfirmConsumedBySessionAgent(ctx, "s1", "main")
	require.NoError(t, err)
	require.Equal(t, int64(1), count)
	gotMain, err := ns.GetNote(ctx, mainNote.NoteID)
	require.NoError(t, err)
	require.Equal(t, NoteStatusConsumed, gotMain.Status)
	gotHelper, err := ns.GetNote(ctx, helperNote.NoteID)
	require.NoError(t, err)
	require.Equal(t, NoteStatusDelivered, gotHelper.Status)
}

func TestRequeueStaleNotesMaxTwoDeliveries(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	ns := newTestNotes(t, st, clock)

	note, err := ns.EnqueueNote(ctx, InputNote{SessionID: "s1", Body: "retry me"})
	require.NoError(t, err)

	// Delivery 1.
	claimed, _, err := ns.ClaimNotesForHook(ctx, "s1", "main", 3, 2000, 800, "PostToolBatch")
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	got, err := ns.GetNote(ctx, note.NoteID)
	require.NoError(t, err)
	require.Equal(t, 1, got.DeliveryCount)
	require.Equal(t, NoteStatusDelivered, got.Status)

	// Advance 130s (> 120s stale window) -> requeue 1.
	clock.Advance(130 * time.Second)
	now1 := clock.Now().UnixMilli()
	requeued, err := ns.RequeueStaleNotes(ctx, 120_000, now1)
	require.NoError(t, err)
	require.Equal(t, 1, requeued)
	got, err = ns.GetNote(ctx, note.NoteID)
	require.NoError(t, err)
	require.Equal(t, NoteStatusPending, got.Status)
	require.Equal(t, 1, got.DeliveryCount)
	require.Nil(t, got.DeliveredAtMs)

	// Delivery 2 reaches max_deliveries == 2.
	claimed, _, err = ns.ClaimNotesForHook(ctx, "s1", "main", 3, 2000, 800, "PostToolBatch")
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	require.Equal(t, 2, claimed[0].DeliveryCount)
	got, err = ns.GetNote(ctx, note.NoteID)
	require.NoError(t, err)
	require.Equal(t, 2, got.DeliveryCount)
	require.Equal(t, NoteStatusDelivered, got.Status)

	// Advance 300s -> no requeue; row becomes terminal exhausted.
	clock.Advance(300 * time.Second)
	now2 := clock.Now().UnixMilli()
	requeued, err = ns.RequeueStaleNotes(ctx, 120_000, now2)
	require.NoError(t, err)
	require.Equal(t, 0, requeued)
	got, err = ns.GetNote(ctx, note.NoteID)
	require.NoError(t, err)
	require.Equal(t, NoteStatusExhausted, got.Status)
	require.Equal(t, 2, got.DeliveryCount)

	// Third delivery is empty: hard cap of 2 total deliveries.
	claimed, _, err = ns.ClaimNotesForHook(ctx, "s1", "main", 3, 2000, 800, "PostToolBatch")
	require.NoError(t, err)
	require.Empty(t, claimed)

	// Even after a long time no further requeue happens.
	clock.Advance(24 * time.Hour)
	requeued, err = ns.RequeueStaleNotes(ctx, 120_000, clock.Now().UnixMilli())
	require.NoError(t, err)
	require.Equal(t, 0, requeued)
}

func TestRequeueStaleNotesNotBeforeWindow(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	ns := newTestNotes(t, st, clock)
	note, err := ns.EnqueueNote(ctx, InputNote{SessionID: "s1", Body: "fresh delivered"})
	require.NoError(t, err)
	_, _, err = ns.ClaimNotesForHook(ctx, "s1", "main", 3, 2000, 800, "PostToolBatch")
	require.NoError(t, err)

	clock.Advance(100 * time.Second)
	requeued, err := ns.RequeueStaleNotes(ctx, 120_000, clock.Now().UnixMilli())
	require.NoError(t, err)
	require.Equal(t, 0, requeued)
	got, err := ns.GetNote(ctx, note.NoteID)
	require.NoError(t, err)
	require.Equal(t, NoteStatusDelivered, got.Status)
}

func TestRequeueStaleNotesMaxDeliveriesOne(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	ns := newTestNotes(t, st, clock)
	note, err := ns.EnqueueNote(ctx, InputNote{SessionID: "s1", Body: "single delivery", MaxDeliveries: 1})
	require.NoError(t, err)
	claimed, _, err := ns.ClaimNotesForHook(ctx, "s1", "main", 3, 2000, 800, "PostToolBatch")
	require.NoError(t, err)
	require.Len(t, claimed, 1)

	clock.Advance(200 * time.Second)
	requeued, err := ns.RequeueStaleNotes(ctx, 120_000, clock.Now().UnixMilli())
	require.NoError(t, err)
	require.Equal(t, 0, requeued)
	got, err := ns.GetNote(ctx, note.NoteID)
	require.NoError(t, err)
	require.Equal(t, NoteStatusExhausted, got.Status)
	claimed, _, err = ns.ClaimNotesForHook(ctx, "s1", "main", 3, 2000, 800, "PostToolBatch")
	require.NoError(t, err)
	require.Empty(t, claimed)
}

func TestCleanupOldAndSweep(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	ns := newTestNotes(t, st, clock)
	base := clock.Now().UnixMilli()

	insert := func(id string, status NoteStatus, updatedAt int64) {
		_, err := st.SQLDB().ExecContext(ctx,
			`INSERT INTO context_notes (note_id, session_id, agent_id, body, kind, status,
			 delivery_count, max_deliveries, delivered_at_ms, last_claim_token, created_at_ms, updated_at_ms)
			 VALUES (?, 's1', '*', 'body', 'bridge_error', ?, 0, 2, NULL, NULL, ?, ?)`,
			id, string(status), updatedAt, updatedAt)
		require.NoError(t, err)
	}
	insert("01CONSUMEDOLD00000000000000", NoteStatusConsumed, base-25*time.Hour.Milliseconds())
	insert("01EXHAUSTEDOLD0000000000000", NoteStatusExhausted, base-25*time.Hour.Milliseconds())
	insert("01CANCELLEDOLD0000000000000", NoteStatusCancelled, base-25*time.Hour.Milliseconds())
	insert("01PENDINGOLDDELIVERED000000", NoteStatusPending, base-25*time.Hour.Milliseconds())
	insert("01DELIVEREDOLD0000000000000", NoteStatusDelivered, base-25*time.Hour.Milliseconds())
	insert("01CONSUMEDFRESH000000000000", NoteStatusConsumed, base)

	cleaned, err := ns.CleanupOld(ctx, base-24*time.Hour.Milliseconds())
	require.NoError(t, err)
	require.Equal(t, 3, cleaned)

	var remaining int
	require.NoError(t, st.SQLDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM context_notes`).Scan(&remaining))
	require.Equal(t, 3, remaining)

	// Sweep uses a 24h retention window relative to nowMs.
	clock.Advance(2 * time.Second)
	cleaned2, err := ns.Sweep(ctx, clock.Now().UnixMilli())
	require.NoError(t, err)
	require.Equal(t, 0, cleaned2)
}

func TestPendingCountAndAgentFilter(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	clock := newFakeClock()
	ns := newTestNotes(t, st, clock)
	_, err := ns.EnqueueNote(ctx, InputNote{SessionID: "s1", AgentID: "*", Body: "a"})
	require.NoError(t, err)
	_, err = ns.EnqueueNote(ctx, InputNote{SessionID: "s1", AgentID: "main", Body: "b"})
	require.NoError(t, err)
	_, err = ns.EnqueueNote(ctx, InputNote{SessionID: "s2", AgentID: "*", Body: "c"})
	require.NoError(t, err)

	count, err := ns.PendingCount(ctx, "s1", "")
	require.NoError(t, err)
	require.Equal(t, 2, count)
	countMain, err := ns.PendingCount(ctx, "s1", "main")
	require.NoError(t, err)
	require.Equal(t, 2, countMain)
	countHelper, err := ns.PendingCount(ctx, "s1", "helper")
	require.NoError(t, err)
	require.Equal(t, 1, countHelper)
}

func TestNoteAnchorPrefixTenRunes(t *testing.T) {
	require.Equal(t, "[relay_note_id:0123456789]", noteAnchor("0123456789ABCDEFGHIJKLMNOP"))
	short := noteAnchor("short")
	require.Equal(t, "[relay_note_id:short]", short)
	rendered := renderNoteText("body text", "0123456789ABCDEFGHIJKLMNOP", 800)
	require.True(t, strings.HasSuffix(rendered, "[relay_note_id:0123456789]"))
	require.Equal(t, "body text\n[relay_note_id:0123456789]", rendered)
}

func TestNoteServiceNilDBAndEmptySession(t *testing.T) {
	ns := &NoteService{}
	_, err := ns.EnqueueNote(context.Background(), InputNote{SessionID: "s1", Body: "x"})
	require.ErrorIs(t, err, ErrNoteServiceUnavailable)
	_, _, err = ns.ClaimNotesForHook(context.Background(), "s1", "main", 3, 2000, 800, "x")
	require.ErrorIs(t, err, ErrNoteServiceUnavailable)

	st := openTestStore(t)
	clock := newFakeClock()
	ns2 := newTestNotes(t, st, clock)
	claimed, joined, err := ns2.ClaimNotesForHook(context.Background(), "", "main", 3, 2000, 800, "x")
	require.NoError(t, err)
	require.Empty(t, claimed)
	require.Equal(t, "", joined)
}
