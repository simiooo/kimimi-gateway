package collab

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/reearth/ygo/crdt"
	storepkg "github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/stretchr/testify/require"
	"github.com/uptrace/bun"
)

const (
	testRoomKey   = "personal:u1:s:sess-1:a:main"
	testSessionID = "sess-1"
	testUserID    = "u1"
)

func fetchOutbox(t *testing.T, st *storepkg.Store, promptID string) *storepkg.OutboxPrompt {
	t.Helper()
	p, err := storepkg.GetOutbox(context.Background(), st.Bun(), promptID)
	require.NoError(t, err)
	return p
}

func readOneUpdate(t *testing.T, ch <-chan []byte) []byte {
	t.Helper()
	select {
	case b, ok := <-ch:
		require.True(t, ok, "subscriber channel closed unexpectedly")
		return b
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for broadcast update")
		return nil
	}
}

func expectNoUpdate(t *testing.T, ch <-chan []byte) {
	t.Helper()
	select {
	case b, ok := <-ch:
		if !ok {
			t.Fatal("unexpected subscriber channel close")
		}
		t.Fatalf("unexpected broadcast update (%d bytes)", len(b))
	default:
	}
}

// syncPeerFromRoom returns an independent doc seeded with the room's current
// full state and returns its snapshot.
func syncPeerFromRoom(t *testing.T, mgr *RoomManager, roomKey string, clientID uint64) *peerDoc {
	t.Helper()
	var state []byte
	require.NoError(t, mgr.WithRoom(context.Background(), roomKey, func(r *Room) error {
		state = r.FullStateLocked()
		return nil
	}))
	p := newPeerDoc(clientID)
	require.NoError(t, crdt.ApplyUpdateV1(p.doc, state, "peer-sync"))
	return p
}

func baseCommitInput(promptID string) CommitInput {
	return CommitInput{
		RoomKey:       testRoomKey,
		PromptID:      promptID,
		UserID:        testUserID,
		SessionID:     testSessionID,
		AgentID:       DefaultAgentID,
		PayloadSource: PayloadSourceConsumeRoom,
	}
}

func alwaysReadyResolver() AttachmentResolver {
	return AttachmentResolverFunc(func(attID string, _ AttachmentMeta) (string, bool, error) {
		return "up-" + attID, true, nil
	})
}

func TestConsumeDeltaDeletesSyncedAttachments(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr := newTestManager(t, st, newConfig(clock))

	seedRoom(t, mgr, testRoomKey, seedSpec{
		text: "看 [图](kimi-code-composer://attachments/att1)",
		attachments: map[string]string{
			"att1": attMetaJSON(t, AttachmentMeta{AttID: "att1", Kind: "image", Name: "one.png"}),
			"att2": attMetaJSON(t, AttachmentMeta{AttID: "att2", Kind: "file", Name: "two.txt"}),
		},
		order: []string{"att1"},
	})

	peer := syncPeerFromRoom(t, mgr, testRoomKey, 9001)
	defer peer.Destroy()
	require.Equal(t, "看 [图](kimi-code-composer://attachments/att1)", peer.Text())
	_, ok := peer.atts.Get("att1")
	require.True(t, ok)
	_, ok = peer.atts.Get("att2")
	require.True(t, ok)

	in := baseCommitInput("prompt-1")
	in.AttachmentResolver = alwaysReadyResolver()
	res, err := mgr.CommitSend(ctx, in)
	require.NoError(t, err)
	require.NotEmpty(t, res.DeltaUpdate)

	// Apply the returned delta update to the independent peer doc: the
	// delete set must clear the consumed text and att1 while att2 remains.
	require.NoError(t, crdt.ApplyUpdateV1(peer.doc, res.DeltaUpdate, "delta"))
	require.Equal(t, "", peer.Text())
	_, ok = peer.atts.Get("att1")
	require.False(t, ok, "consumed attachment key must be deleted on peers")
	_, ok = peer.atts.Get("att2")
	require.True(t, ok, "un-sent attachment must be preserved on peers")
	require.Empty(t, peer.Order())

	// FullDocState brings a brand new doc to the exact same state.
	fresh := newPeerDoc(9002)
	defer fresh.Destroy()
	require.NoError(t, crdt.ApplyUpdateV1(fresh.doc, res.FullDocState, "full"))
	require.Equal(t, "", fresh.Text())
	_, ok = fresh.atts.Get("att1")
	require.False(t, ok)
	_, ok = fresh.atts.Get("att2")
	require.True(t, ok)

	row := fetchOutbox(t, st, "prompt-1")
	require.Equal(t, storepkg.OutboxStatePending, row.DeliveryState)
	body := decodeJSONMap(t, []byte(row.BodyJSON))
	require.Equal(t, []string{"看 [图](kimi-code-composer://attachments/att1)"}, contentTexts(t, body))
	blocks := body["content"].([]any)
	require.Len(t, blocks, 2)
	img := blocks[1].(map[string]any)
	require.Equal(t, "image", img["type"])
	require.Equal(t, "up-att1", img["source"].(map[string]any)["file_id"])
}

func TestCommitSendConsumeRoomAtomic(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr := newTestManager(t, st, newConfig(clock))

	text := "你好😀 帮我review [图](kimi-code-composer://attachments/a1)"
	seedRoom(t, mgr, testRoomKey, seedSpec{
		text: text,
		attachments: map[string]string{
			"a1": attMetaJSON(t, AttachmentMeta{AttID: "a1", Kind: "image", Name: "code.png"}),
			"a2": attMetaJSON(t, AttachmentMeta{AttID: "a2", Kind: "file", Name: "keep.pdf"}),
		},
		order: []string{"a1"},
		commandState: map[string]string{
			CommandStateKeyMode:                CommandModeSkill,
			CommandStateKeySelectedSkills:      `[{"name":"review","path":"skills/review","args":"src"}]`,
			CommandStateKeyActiveBuiltinAction: `{"action":"compact","draft_arg":"x"}`,
			CommandStateKeyCommandDisplayLabel: "/skill:review",
			"unrelated_key":                    `keep-me`,
		},
	})

	before := syncPeerFromRoom(t, mgr, testRoomKey, 8001)
	defer before.Destroy()

	ch1, cancel1 := mgr.Subscribe(testRoomKey, "client-1", 16)
	defer cancel1()
	ch2, cancel2 := mgr.Subscribe(testRoomKey, "client-2", 16)
	defer cancel2()

	in := baseCommitInput("prompt-atomic")
	in.AttachmentResolver = alwaysReadyResolver()
	res, err := mgr.CommitSend(ctx, in)
	require.NoError(t, err)
	require.Equal(t, PromptKindPrompt, res.Kind)
	require.False(t, res.Idempotent)
	require.Equal(t, text, res.ConsumedText)
	require.Equal(t, utf16Length(text), res.ConsumedChars)
	require.Equal(t, []string{"a1"}, res.ConsumedAttachments)
	require.Equal(t, "pending", res.OutboxState)
	require.Equal(t, []UpstreamSkill{{Name: "review", Path: strPtr("skills/review"), Args: strPtr("src")}}, res.ConsumedSkills)

	// Room state after consume.
	require.NoError(t, mgr.WithRoom(ctx, testRoomKey, func(r *Room) error {
		require.Equal(t, "", r.TextLocked())
		require.Equal(t, 0, r.TextLenLocked())
		require.Empty(t, r.AttachmentOrderLocked())
		_, hasA1 := r.AttachmentMetaLocked("a1")
		require.False(t, hasA1)
		_, hasA2 := r.AttachmentMetaLocked("a2")
		require.True(t, hasA2, "un-referenced attachment a2 stays in the map")
		mode, _ := r.CommandStateLocked(CommandStateKeyMode)
		require.Equal(t, CommandModeNormal, mode)
		skills, _ := r.CommandStateLocked(CommandStateKeySelectedSkills)
		require.Equal(t, "[]", skills)
		_, hasAction := r.CommandStateLocked(CommandStateKeyActiveBuiltinAction)
		require.False(t, hasAction)
		_, hasLabel := r.CommandStateLocked(CommandStateKeyCommandDisplayLabel)
		require.False(t, hasLabel)
		unrelated, ok := r.CommandStateLocked("unrelated_key")
		require.True(t, ok)
		require.Equal(t, "keep-me", unrelated)
		return nil
	}))

	// Outbox row and frozen body.
	row := fetchOutbox(t, st, "prompt-atomic")
	require.Equal(t, storepkg.OutboxStatePending, row.DeliveryState)
	require.Equal(t, "prompt-atomic", row.UpstreamPromptID)
	require.Equal(t, int64(1), row.BodyRev)
	require.True(t, row.AttachmentsReady)
	body := decodeJSONMap(t, []byte(row.BodyJSON))
	require.Equal(t, []string{text}, contentTexts(t, body))
	blocks := body["content"].([]any)
	require.Len(t, blocks, 2)
	require.Equal(t, "up-a1", blocks[1].(map[string]any)["source"].(map[string]any)["file_id"])

	// Broadcast reached both subscribers and converges the pre-consume peer.
	b1 := readOneUpdate(t, ch1)
	b2 := readOneUpdate(t, ch2)
	require.True(t, bytes.Equal(b1, res.DeltaUpdate))
	require.True(t, bytes.Equal(b2, res.DeltaUpdate))
	require.NoError(t, crdt.ApplyUpdateV1(before.doc, b1, "broadcast"))
	require.Equal(t, "", before.Text())
	_, ok := before.atts.Get("a1")
	require.False(t, ok)
	_, ok = before.atts.Get("a2")
	require.True(t, ok)
	mode, _ := getMapString(before.cmd, CommandStateKeyMode)
	require.Equal(t, CommandModeNormal, mode)
	skills, _ := getMapString(before.cmd, CommandStateKeySelectedSkills)
	require.Equal(t, "[]", skills)

	// Fresh doc from FullDocState matches room state.
	fresh := newPeerDoc(8002)
	defer fresh.Destroy()
	require.NoError(t, crdt.ApplyUpdateV1(fresh.doc, res.FullDocState, "full"))
	require.Equal(t, "", fresh.Text())
	_, ok = fresh.atts.Get("a1")
	require.False(t, ok)
	_, ok = fresh.atts.Get("a2")
	require.True(t, ok)
	freshMode, _ := getMapString(fresh.cmd, CommandStateKeyMode)
	require.Equal(t, CommandModeNormal, freshMode)
}

func TestCommitSendWeakNetworkMergeThenConsume(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr := newTestManager(t, st, newConfig(clock))

	seedRoom(t, mgr, testRoomKey, seedSpec{text: "hello "})
	update := clientUpdateAppendText(t, mgr, testRoomKey, 4242, "world")

	in := baseCommitInput("prompt-weak")
	in.ClientYjsUpdate = update
	res, err := mgr.CommitSend(ctx, in)
	require.NoError(t, err)
	body := decodeJSONMap(t, res.BodyJSON)
	texts := contentTexts(t, body)
	require.Len(t, texts, 1)
	require.Equal(t, "hello world", texts[0], "merge must happen before consume so weak-network text is not lost")

	require.Equal(t, "", mgr.mustRoomText(t, testRoomKey))
	require.Equal(t, 1, outboxCount(t, st))
	// seed update + commit delta (includes merge + consume).
	require.Equal(t, 2, draftUpdateCount(t, st, testRoomKey))

	// Reloading from DB replays to the same empty text.
	reloaded := mgr.mustReloadedRoomText(t, testRoomKey)
	require.Equal(t, "", reloaded)
}

func TestCommitSendNothingToSendEmptyDraft(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr := newTestManager(t, st, newConfig(clock))

	res, err := mgr.CommitSend(ctx, baseCommitInput("empty-1"))
	require.Nil(t, res)
	require.ErrorIs(t, err, ErrNothingToSend)
	require.Equal(t, 0, outboxCount(t, st))
	require.Equal(t, 0, draftUpdateCount(t, st, testRoomKey))

	// Whitespace-only draft also counts as nothing to send and is untouched.
	seedRoom(t, mgr, testRoomKey, seedSpec{text: "   \n\t"})
	before := draftUpdateCount(t, st, testRoomKey)
	res, err = mgr.CommitSend(ctx, baseCommitInput("empty-2"))
	require.Nil(t, res)
	require.ErrorIs(t, err, ErrNothingToSend)
	require.Equal(t, 0, outboxCount(t, st))
	require.Equal(t, before, draftUpdateCount(t, st, testRoomKey))
	require.Equal(t, "   \n\t", mgr.mustRoomText(t, testRoomKey))
}

func TestCommitSendNothingToSendMergesClientUpdate(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr := newTestManager(t, st, newConfig(clock))

	// Client sends a whitespace-only edit while room was empty.
	p := newPeerDoc(555)
	defer p.Destroy()
	p.doc.Transact(func(txn *crdt.Transaction) {
		p.text.Insert(txn, 0, "   ", nil)
	}, "client")
	whitespaceUpdate := p.FullState()

	ch, cancel := mgr.Subscribe(testRoomKey, "c1", 8)
	defer cancel()

	in := baseCommitInput("merge-empty")
	in.ClientYjsUpdate = whitespaceUpdate
	res, err := mgr.CommitSend(ctx, in)
	require.Nil(t, res)
	require.ErrorIs(t, err, ErrNothingToSend)
	require.Equal(t, 0, outboxCount(t, st))
	// Merge was persisted and broadcast even though nothing was sent.
	require.Equal(t, 1, draftUpdateCount(t, st, testRoomKey))
	require.Equal(t, "   ", mgr.mustRoomText(t, testRoomKey))
	delta := readOneUpdate(t, ch)
	require.NotEmpty(t, delta)

	// A later client update with real text merges on top and sends.
	appendUpdate := clientUpdateAppendText(t, mgr, testRoomKey, 556, "hi")
	in2 := baseCommitInput("merge-then-send")
	in2.ClientYjsUpdate = appendUpdate
	res, err = mgr.CommitSend(ctx, in2)
	require.NoError(t, err)
	body := decodeJSONMap(t, res.BodyJSON)
	require.Equal(t, []string{"   hi"}, contentTexts(t, body))
	require.Equal(t, "", mgr.mustRoomText(t, testRoomKey))
	require.Equal(t, 1, outboxCount(t, st))
}

func TestCommitSendIdempotentSamePromptID(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr := newTestManager(t, st, newConfig(clock))

	seedRoom(t, mgr, testRoomKey, seedSpec{text: "first"})
	in := baseCommitInput("prompt-idem")
	res1, err := mgr.CommitSend(ctx, in)
	require.NoError(t, err)
	require.False(t, res1.Idempotent)

	// New draft content arrives between the duplicate retries.
	appendUpdate := clientUpdateAppendText(t, mgr, testRoomKey, 7001, "second")
	require.NoError(t, mgr.ApplySyncUpdate(ctx, testRoomKey, appendUpdate, ""))
	require.Equal(t, "second", mgr.mustRoomText(t, testRoomKey))

	res2, err := mgr.CommitSend(ctx, in)
	require.NoError(t, err)
	require.True(t, res2.Idempotent)
	require.Equal(t, res1.PromptID, res2.PromptID)
	require.Equal(t, "pending", res2.OutboxState)
	require.True(t, bytes.Equal(res1.BodyJSON, res2.BodyJSON), "idempotent retry returns frozen body_json bytes")
	require.Equal(t, 1, outboxCount(t, st))
	require.Equal(t, "second", mgr.mustRoomText(t, testRoomKey), "idempotent retry must not consume new draft text")

	// A different prompt_id consumes the remaining draft.
	res3, err := mgr.CommitSend(ctx, baseCommitInput("prompt-next"))
	require.NoError(t, err)
	require.Equal(t, "second", res3.ConsumedText)
	require.Equal(t, 2, outboxCount(t, st))
	require.Equal(t, "", mgr.mustRoomText(t, testRoomKey))
}

func TestCommitSendDifferentPromptIDOnEmptyDraft(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr := newTestManager(t, st, newConfig(clock))

	seedRoom(t, mgr, testRoomKey, seedSpec{text: "only once"})
	_, err := mgr.CommitSend(ctx, baseCommitInput("p-one"))
	require.NoError(t, err)
	res, err := mgr.CommitSend(ctx, baseCommitInput("p-two"))
	require.Nil(t, res)
	require.ErrorIs(t, err, ErrNothingToSend)
	require.Equal(t, 1, outboxCount(t, st))
}

func TestFixedPayloadKeepsDraft(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr := newTestManager(t, st, newConfig(clock))

	seedRoom(t, mgr, testRoomKey, seedSpec{text: "草稿新文字"})
	updatesBefore := draftUpdateCount(t, st, testRoomKey)

	in := baseCommitInput("fixed-1")
	in.PayloadSource = PayloadSourceFixedPayload
	in.FixedContent = []map[string]any{{"type": "text", "text": "离线旧消息"}}
	in.Delivery = DeliveryQueue
	res, err := mgr.CommitSend(ctx, in)
	require.NoError(t, err)
	require.Equal(t, PromptKindPrompt, res.Kind)
	body := decodeJSONMap(t, res.BodyJSON)
	require.Equal(t, []string{"离线旧消息"}, contentTexts(t, body))
	require.Equal(t, "queue", body["delivery"])
	require.Equal(t, "草稿新文字", mgr.mustRoomText(t, testRoomKey), "fixed_payload must not delete the draft")
	require.Equal(t, updatesBefore, draftUpdateCount(t, st, testRoomKey), "fixed_payload without client update does not mutate the doc")
	row := fetchOutbox(t, st, "fixed-1")
	require.Equal(t, storepkg.OutboxStatePending, row.DeliveryState)
	require.True(t, row.AttachmentsReady)
}

func TestFixedPayloadWithClientUpdateMergesWithoutDeleting(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr := newTestManager(t, st, newConfig(clock))

	seedRoom(t, mgr, testRoomKey, seedSpec{text: "草稿新文字"})
	ch, cancel := mgr.Subscribe(testRoomKey, "c1", 8)
	defer cancel()
	upd := clientUpdateAppendText(t, mgr, testRoomKey, 6001, "加字")

	in := baseCommitInput("fixed-2")
	in.PayloadSource = PayloadSourceFixedPayload
	in.FixedContent = []map[string]any{{"type": "text", "text": "离线旧消息"}}
	in.ClientYjsUpdate = upd
	res, err := mgr.CommitSend(ctx, in)
	require.NoError(t, err)
	body := decodeJSONMap(t, res.BodyJSON)
	require.Equal(t, []string{"离线旧消息"}, contentTexts(t, body))
	require.Equal(t, "草稿新文字加字", mgr.mustRoomText(t, testRoomKey))
	require.NotEmpty(t, res.DeltaUpdate)
	delta := readOneUpdate(t, ch)
	require.True(t, bytes.Equal(delta, res.DeltaUpdate))
}

func TestFixedPayloadNothingToSendButMergesClientUpdate(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr := newTestManager(t, st, newConfig(clock))

	seedRoom(t, mgr, testRoomKey, seedSpec{text: "草稿"})
	upd := clientUpdateAppendText(t, mgr, testRoomKey, 6101, "更多")
	in := baseCommitInput("fixed-empty")
	in.PayloadSource = PayloadSourceFixedPayload
	in.ClientYjsUpdate = upd
	res, err := mgr.CommitSend(ctx, in)
	require.Nil(t, res)
	require.ErrorIs(t, err, ErrNothingToSend)
	require.Equal(t, 0, outboxCount(t, st))
	require.Equal(t, "草稿更多", mgr.mustRoomText(t, testRoomKey), "merged chars survive a rejected fixed_payload")
	require.Equal(t, 2, draftUpdateCount(t, st, testRoomKey))
}

func TestBodyJSONImmutableOnIdempotentRetries(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr := newTestManager(t, st, newConfig(clock))

	seedRoom(t, mgr, testRoomKey, seedSpec{text: "固定正文"})
	in := baseCommitInput("immutable-consume")
	res1, err := mgr.CommitSend(ctx, in)
	require.NoError(t, err)
	raw1 := countString(t, st, `SELECT body_json FROM outbox_prompts WHERE prompt_id = ?`, "immutable-consume")
	require.Equal(t, raw1, string(res1.BodyJSON))

	res2, err := mgr.CommitSend(ctx, in)
	require.NoError(t, err)
	require.True(t, res2.Idempotent)
	require.True(t, bytes.Equal(res1.BodyJSON, res2.BodyJSON))
	raw2 := countString(t, st, `SELECT body_json FROM outbox_prompts WHERE prompt_id = ?`, "immutable-consume")
	require.Equal(t, raw1, raw2)
	bodyRev := countRows(t, st, `SELECT body_rev FROM outbox_prompts WHERE prompt_id = ?`, "immutable-consume")
	require.Equal(t, 1, bodyRev)

	// Fixed payload retry keeps bytes stable too.
	fixed := baseCommitInput("immutable-fixed")
	fixed.PayloadSource = PayloadSourceFixedPayload
	fixed.FixedContent = []map[string]any{{"type": "text", "text": "固定固定"}}
	fr1, err := mgr.CommitSend(ctx, fixed)
	require.NoError(t, err)
	fr2, err := mgr.CommitSend(ctx, fixed)
	require.NoError(t, err)
	require.True(t, fr2.Idempotent)
	require.True(t, bytes.Equal(fr1.BodyJSON, fr2.BodyJSON))
	require.Equal(t, string(fr1.BodyJSON), countString(t, st, `SELECT body_json FROM outbox_prompts WHERE prompt_id = ?`, "immutable-fixed"))
}

func TestWithdrawCASStaysWithdrawn(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr := newTestManager(t, st, newConfig(clock))

	seedRoom(t, mgr, testRoomKey, seedSpec{text: "撤回我"})
	in := baseCommitInput("withdraw-1")
	_, err := mgr.CommitSend(ctx, in)
	require.NoError(t, err)
	rawBefore := countString(t, st, `SELECT body_json FROM outbox_prompts WHERE prompt_id = ?`, "withdraw-1")

	var wr storepkg.WithdrawResult
	runInTx(t, st, func(ctx context.Context, tx bun.Tx) error {
		var err error
		wr, err = storepkg.RequestWithdraw(ctx, tx, "withdraw-1", clock.Now().UnixMilli())
		return err
	})
	require.True(t, wr.Changed)
	require.Equal(t, storepkg.OutboxStateWithdrawn, wr.State)

	// New draft content must not be consumed by the retried prompt_id.
	appendUpdate := clientUpdateAppendText(t, mgr, testRoomKey, 7101, "新草稿")
	require.NoError(t, mgr.ApplySyncUpdate(ctx, testRoomKey, appendUpdate, ""))

	res2, err := mgr.CommitSend(ctx, in)
	require.NoError(t, err)
	require.True(t, res2.Idempotent)
	require.Equal(t, storepkg.OutboxStateWithdrawn, res2.OutboxState)
	require.Equal(t, storepkg.OutboxStateWithdrawn, fetchOutbox(t, st, "withdraw-1").DeliveryState)
	require.Equal(t, 1, outboxCount(t, st), "withdrawn outbox row must not be duplicated or revived")
	require.Equal(t, rawBefore, countString(t, st, `SELECT body_json FROM outbox_prompts WHERE prompt_id = ?`, "withdraw-1"))
	require.Equal(t, "新草稿", mgr.mustRoomText(t, testRoomKey))
}

func TestAttachmentPendingDoesNotConsume(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr := newTestManager(t, st, newConfig(clock))

	seedRoom(t, mgr, testRoomKey, seedSpec{
		text: "看图",
		attachments: map[string]string{
			"a1": attMetaJSON(t, AttachmentMeta{AttID: "a1", Kind: "image", Name: "pic.png"}),
		},
		order: []string{"a1"},
	})
	updatesBefore := draftUpdateCount(t, st, testRoomKey)

	in := baseCommitInput("pending-1")
	in.AttachmentResolver = AttachmentResolverFunc(func(string, AttachmentMeta) (string, bool, error) {
		return "", false, nil
	})
	res, err := mgr.CommitSend(ctx, in)
	require.Nil(t, res)
	require.ErrorIs(t, err, ErrAttachmentPending)
	require.Equal(t, 0, outboxCount(t, st))
	require.Equal(t, updatesBefore, draftUpdateCount(t, st, testRoomKey))
	require.Equal(t, "看图", mgr.mustRoomText(t, testRoomKey))
	require.NoError(t, mgr.WithRoom(ctx, testRoomKey, func(r *Room) error {
		require.Equal(t, []string{"a1"}, r.AttachmentOrderLocked())
		_, ok := r.AttachmentMetaLocked("a1")
		require.True(t, ok)
		return nil
	}))

	// Once the resolver reports ready, the same prompt_id succeeds.
	in.AttachmentResolver = alwaysReadyResolver()
	res, err = mgr.CommitSend(ctx, in)
	require.NoError(t, err)
	require.Equal(t, []string{"a1"}, res.ConsumedAttachments)
	body := decodeJSONMap(t, res.BodyJSON)
	blocks := body["content"].([]any)
	require.Len(t, blocks, 2)
	require.Equal(t, "up-a1", blocks[1].(map[string]any)["source"].(map[string]any)["file_id"])
	require.Equal(t, "", mgr.mustRoomText(t, testRoomKey))
	require.Equal(t, 1, outboxCount(t, st))
}

func TestAttachmentPendingWithClientUpdatePersistsMerge(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr := newTestManager(t, st, newConfig(clock))

	seedRoom(t, mgr, testRoomKey, seedSpec{
		text: "看",
		attachments: map[string]string{
			"a1": attMetaJSON(t, AttachmentMeta{AttID: "a1", Kind: "file", Name: "f.txt"}),
		},
		order: []string{"a1"},
	})
	ch, cancel := mgr.Subscribe(testRoomKey, "c1", 8)
	defer cancel()
	upd := clientUpdateAppendText(t, mgr, testRoomKey, 6201, "这个")

	in := baseCommitInput("pending-merge")
	in.ClientYjsUpdate = upd
	in.AttachmentResolver = AttachmentResolverFunc(func(string, AttachmentMeta) (string, bool, error) {
		return "", false, nil
	})
	res, err := mgr.CommitSend(ctx, in)
	require.Nil(t, res)
	require.ErrorIs(t, err, ErrAttachmentPending)
	require.Equal(t, 0, outboxCount(t, st))
	require.Equal(t, "看这个", mgr.mustRoomText(t, testRoomKey))
	require.Equal(t, 2, draftUpdateCount(t, st, testRoomKey))
	// The merge delta was broadcast even though consumption was refused.
	delta := readOneUpdate(t, ch)
	require.NotEmpty(t, delta)

	// Retry with a new prompt_id and a ready resolver sends the merged text.
	in2 := baseCommitInput("pending-merge-2")
	in2.AttachmentResolver = alwaysReadyResolver()
	res, err = mgr.CommitSend(ctx, in2)
	require.NoError(t, err)
	require.Equal(t, "看这个", res.ConsumedText)
	require.Equal(t, "", mgr.mustRoomText(t, testRoomKey))
}

func TestCommitSendBuiltinAction(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr := newTestManager(t, st, newConfig(clock))

	seedRoom(t, mgr, testRoomKey, seedSpec{
		text: "重点保留数据库迁移",
		attachments: map[string]string{
			"keep": attMetaJSON(t, AttachmentMeta{AttID: "keep", Kind: "file", Name: "keep.txt"}),
		},
		order: []string{"keep"},
		commandState: map[string]string{
			CommandStateKeyMode:                CommandModeBuiltinAction,
			CommandStateKeyActiveBuiltinAction: `{"action":"compact","draft_arg":"保留数据库迁移"}`,
			CommandStateKeyCommandDisplayLabel: "/compact",
		},
	})
	updatesBefore := draftUpdateCount(t, st, testRoomKey)
	ch, cancel := mgr.Subscribe(testRoomKey, "c1", 8)
	defer cancel()

	res, err := mgr.CommitSend(ctx, baseCommitInput("builtin-1"))
	require.NoError(t, err)
	require.Equal(t, PromptKindBuiltinAction, res.Kind)
	require.Equal(t, "compact", res.Action)
	require.Equal(t, "保留数据库迁移", res.ActionArg)
	require.Nil(t, res.BodyJSON)
	require.Equal(t, 0, outboxCount(t, st), "builtin action does not create a prompt outbox row")
	require.Equal(t, updatesBefore+1, draftUpdateCount(t, st, testRoomKey))
	require.NotEmpty(t, res.DeltaUpdate)
	_ = readOneUpdate(t, ch)

	require.NoError(t, mgr.WithRoom(ctx, testRoomKey, func(r *Room) error {
		require.Equal(t, "", r.TextLocked())
		mode, _ := r.CommandStateLocked(CommandStateKeyMode)
		require.Equal(t, CommandModeNormal, mode)
		skills, _ := r.CommandStateLocked(CommandStateKeySelectedSkills)
		require.Equal(t, "[]", skills)
		_, hasAction := r.CommandStateLocked(CommandStateKeyActiveBuiltinAction)
		require.False(t, hasAction)
		// Builtin actions do not send attachments, so the attachment remains.
		require.Equal(t, []string{"keep"}, r.AttachmentOrderLocked())
		_, ok := r.AttachmentMetaLocked("keep")
		require.True(t, ok)
		return nil
	}))
}

func TestCommitSendNormalModePreservesCommandLabel(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr := newTestManager(t, st, newConfig(clock))

	seedRoom(t, mgr, testRoomKey, seedSpec{
		text: "hello",
		commandState: map[string]string{
			CommandStateKeyMode:                CommandModeNormal,
			CommandStateKeySelectedSkills:      "[]",
			CommandStateKeyCommandDisplayLabel: "/staged",
		},
	})
	_, err := mgr.CommitSend(ctx, baseCommitInput("normal-cmd"))
	require.NoError(t, err)
	require.NoError(t, mgr.WithRoom(ctx, testRoomKey, func(r *Room) error {
		label, ok := r.CommandStateLocked(CommandStateKeyCommandDisplayLabel)
		require.True(t, ok)
		require.Equal(t, "/staged", label)
		return nil
	}))
}

func TestCommitSendInvalidInputs(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr := newTestManager(t, st, newConfig(clock))

	cases := []struct {
		name string
		mod  func(*CommitInput)
		want error
	}{
		{"missing room", func(in *CommitInput) { in.RoomKey = "" }, ErrRoomKeyRequired},
		{"missing prompt", func(in *CommitInput) { in.PromptID = "  " }, ErrPromptIDRequired},
		{"missing user", func(in *CommitInput) { in.UserID = "" }, ErrUserIDRequired},
		{"missing session", func(in *CommitInput) { in.SessionID = "" }, ErrSessionIDRequired},
		{"bad source", func(in *CommitInput) { in.PayloadSource = "magic" }, ErrInvalidPayloadSource},
		{"bad delivery", func(in *CommitInput) { in.Delivery = "sprint" }, ErrInvalidDelivery},
		{"oversized", func(in *CommitInput) { in.ClientYjsUpdate = make([]byte, MaxClientUpdateBytes+1) }, ErrUpdateTooLarge},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := baseCommitInput("invalid-" + tc.name)
			tc.mod(&in)
			res, err := mgr.CommitSend(ctx, in)
			require.Nil(t, res)
			require.ErrorIs(t, err, tc.want)
		})
	}
	require.Equal(t, 0, outboxCount(t, st))

	// Invalid CRDT update bytes fail cleanly and roll back.
	in := baseCommitInput("invalid-update")
	in.ClientYjsUpdate = []byte{0xff, 0xff, 0xff, 0xff}
	res, err := mgr.CommitSend(ctx, in)
	require.Nil(t, res)
	require.ErrorIs(t, err, ErrInvalidClientUpdate)
	require.Equal(t, 0, outboxCount(t, st))

	// Defaults are applied.
	in = CommitInput{RoomKey: testRoomKey, PromptID: "defaults", UserID: testUserID, SessionID: testSessionID}
	var normalized = in
	require.NoError(t, normalizeCommitInput(&normalized))
	require.Equal(t, DefaultAgentID, normalized.AgentID)
	require.Equal(t, PayloadSourceConsumeRoom, normalized.PayloadSource)
	require.Equal(t, DefaultIntentTTLMs, normalized.IntentTTLMs)
	require.Equal(t, "defaults", normalized.UpstreamPromptID)
}

func TestApplySyncUpdatePersistsAndBroadcastsExcludingSender(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr := newTestManager(t, st, newConfig(clock))

	ch1, cancel1 := mgr.Subscribe(testRoomKey, "client-1", 16)
	defer cancel1()
	ch2, cancel2 := mgr.Subscribe(testRoomKey, "client-2", 16)
	defer cancel2()

	seedRoom(t, mgr, testRoomKey, seedSpec{text: "hello"})
	require.Equal(t, "hello", mgr.mustRoomText(t, testRoomKey))
	require.True(t, bytes.Equal(readOneUpdate(t, ch1), readOneUpdate(t, ch2)))

	peer := syncPeerFromRoom(t, mgr, testRoomKey, 7302)
	defer peer.Destroy()
	require.Equal(t, "hello", peer.Text())

	// Second update excludes sender client-1.
	upd := clientUpdateAppendText(t, mgr, testRoomKey, 7301, " world")
	require.NoError(t, mgr.ApplySyncUpdate(ctx, testRoomKey, upd, "client-1"))
	require.Equal(t, "hello world", mgr.mustRoomText(t, testRoomKey))
	require.Equal(t, 2, draftUpdateCount(t, st, testRoomKey))
	expectNoUpdate(t, ch1)
	got := readOneUpdate(t, ch2)

	require.NoError(t, crdt.ApplyUpdateV1(peer.doc, got, "sync-delta"))
	require.Equal(t, "hello world", peer.Text())
}

func TestApplySyncUpdateValidation(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr := newTestManager(t, st, newConfig(clock))

	ch, cancel := mgr.Subscribe(testRoomKey, "c1", 4)
	defer cancel()

	require.ErrorIs(t, mgr.ApplySyncUpdate(ctx, "", []byte{1}, ""), ErrRoomKeyRequired)
	require.ErrorIs(t, mgr.ApplySyncUpdate(ctx, testRoomKey, nil, ""), ErrEmptyUpdate)
	require.ErrorIs(t, mgr.ApplySyncUpdate(ctx, testRoomKey, make([]byte, MaxClientUpdateBytes+1), ""), ErrUpdateTooLarge)
	require.ErrorIs(t, mgr.ApplySyncUpdate(ctx, testRoomKey, []byte{0xff, 0xff, 0xff}, ""), ErrInvalidClientUpdate)
	require.Equal(t, 0, draftUpdateCount(t, st, testRoomKey))
	expectNoUpdate(t, ch)
}

func TestApplySyncUpdateRollbackOnDBError(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr := newTestManager(t, st, newConfig(clock))

	seedRoom(t, mgr, testRoomKey, seedSpec{text: "abc"})
	ch, cancel := mgr.Subscribe(testRoomKey, "c1", 8)
	defer cancel()
	updatesBefore := draftUpdateCount(t, st, testRoomKey)
	peer := syncPeerFromRoom(t, mgr, testRoomKey, 7402)
	defer peer.Destroy()

	upd := clientUpdateAppendText(t, mgr, testRoomKey, 7401, "def")
	execTrigger(t, st, `CREATE TRIGGER fail_draft_updates BEFORE INSERT ON draft_updates
		BEGIN SELECT RAISE(ABORT, 'boom'); END;`)

	err := mgr.ApplySyncUpdate(ctx, testRoomKey, upd, "")
	require.Error(t, err)
	require.Contains(t, err.Error(), "boom")
	require.Equal(t, "abc", mgr.mustRoomText(t, testRoomKey), "in-memory doc must roll back to DB state")
	require.Equal(t, updatesBefore, draftUpdateCount(t, st, testRoomKey))
	expectNoUpdate(t, ch)

	execTrigger(t, st, `DROP TRIGGER fail_draft_updates;`)
	require.NoError(t, mgr.ApplySyncUpdate(ctx, testRoomKey, upd, ""))
	require.Equal(t, "abcdef", mgr.mustRoomText(t, testRoomKey))
	require.Equal(t, updatesBefore+1, draftUpdateCount(t, st, testRoomKey))
	delta := readOneUpdate(t, ch)
	require.NoError(t, crdt.ApplyUpdateV1(peer.doc, delta, "delta"))
	require.Equal(t, "abcdef", peer.Text())
}

func TestCommitSendRollbackOnDraftUpdateDBError(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr := newTestManager(t, st, newConfig(clock))

	seedRoom(t, mgr, testRoomKey, seedSpec{text: "保留"})
	ch, cancel := mgr.Subscribe(testRoomKey, "c1", 8)
	defer cancel()
	updatesBefore := draftUpdateCount(t, st, testRoomKey)

	execTrigger(t, st, `CREATE TRIGGER fail_draft_updates BEFORE INSERT ON draft_updates
		BEGIN SELECT RAISE(ABORT, 'boom'); END;`)
	res, err := mgr.CommitSend(ctx, baseCommitInput("rollback-1"))
	require.Nil(t, res)
	require.Error(t, err)
	require.Contains(t, err.Error(), "boom")
	require.Equal(t, "保留", mgr.mustRoomText(t, testRoomKey))
	require.Equal(t, 0, outboxCount(t, st))
	require.Equal(t, updatesBefore, draftUpdateCount(t, st, testRoomKey))
	expectNoUpdate(t, ch)

	execTrigger(t, st, `DROP TRIGGER fail_draft_updates;`)
	res, err = mgr.CommitSend(ctx, baseCommitInput("rollback-1"))
	require.NoError(t, err)
	require.Equal(t, "保留", res.ConsumedText)
	require.Equal(t, "", mgr.mustRoomText(t, testRoomKey))
	require.Equal(t, 1, outboxCount(t, st))
	require.Equal(t, updatesBefore+1, draftUpdateCount(t, st, testRoomKey))
	require.NotEmpty(t, readOneUpdate(t, ch))
}

func TestCommitSendRollbackWhenOutboxInsertFails(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr := newTestManager(t, st, newConfig(clock))

	seedRoom(t, mgr, testRoomKey, seedSpec{text: "回滚"})
	updatesBefore := draftUpdateCount(t, st, testRoomKey)

	execTrigger(t, st, `CREATE TRIGGER fail_outbox BEFORE INSERT ON outbox_prompts
		BEGIN SELECT RAISE(ABORT, 'outbox boom'); END;`)
	res, err := mgr.CommitSend(ctx, baseCommitInput("rollback-outbox"))
	require.Nil(t, res)
	require.Error(t, err)
	require.Contains(t, err.Error(), "outbox boom")
	require.Equal(t, "回滚", mgr.mustRoomText(t, testRoomKey))
	require.Equal(t, 0, outboxCount(t, st))
	require.Equal(t, updatesBefore, draftUpdateCount(t, st, testRoomKey), "draft_updates insert must roll back with outbox insert")

	execTrigger(t, st, `DROP TRIGGER fail_outbox;`)
	res, err = mgr.CommitSend(ctx, baseCommitInput("rollback-outbox"))
	require.NoError(t, err)
	require.Equal(t, "回滚", res.ConsumedText)
	require.Equal(t, 1, outboxCount(t, st))
}

func TestSubscribeReplaceAndCancelIdempotent(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr := newTestManager(t, st, newConfig(clock))

	oldCh, cancelOld := mgr.Subscribe(testRoomKey, "c1", 2)
	// Replacing the same clientID closes the old channel.
	newCh, cancel, err := mgr.SubscribeContext(ctx, testRoomKey, "c1", 2)
	require.NoError(t, err)
	defer cancel()
	select {
	case _, ok := <-oldCh:
		require.False(t, ok, "old channel must be closed when replaced")
	case <-time.After(2 * time.Second):
		t.Fatal("old channel not closed")
	}
	cancelOld() // idempotent no-op on the already replaced entry

	upd := buildSeedUpdate(t, seedSpec{text: "hi"})
	require.NoError(t, mgr.ApplySyncUpdate(ctx, testRoomKey, upd, ""))
	got := readOneUpdate(t, newCh)
	require.NotEmpty(t, got)

	cancel()
	cancel() // idempotent
	// After cancel the channel is closed and subscriber count drops to zero.
	select {
	case _, ok := <-newCh:
		require.False(t, ok)
	case <-time.After(2 * time.Second):
		t.Fatal("channel not closed after cancel")
	}
	require.NoError(t, mgr.WithRoom(ctx, testRoomKey, func(r *Room) error {
		require.Equal(t, int32(0), r.subscriberCount.Load())
		return nil
	}))

	// Re-subscribing after cancel works again.
	again, cancel2 := mgr.Subscribe(testRoomKey, "c1", 2)
	defer cancel2()
	upd2 := buildSeedUpdate(t, seedSpec{text: "again"})
	require.NoError(t, mgr.ApplySyncUpdate(ctx, testRoomKey, upd2, ""))
	require.NotEmpty(t, readOneUpdate(t, again))
}

func TestWithRoomErrorPropagationAndAccessors(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	clock := newFakeClock()
	mgr := newTestManager(t, st, newConfig(clock))

	require.ErrorIs(t, mgr.WithRoom(ctx, testRoomKey, nil), ErrNilRoomCallback)
	boom := errors.New("callback boom")
	require.ErrorIs(t, mgr.WithRoom(ctx, testRoomKey, func(r *Room) error { return boom }), boom)

	// Lock was released after the error: another WithRoom and the locking
	// accessors work.
	require.NoError(t, mgr.WithRoom(ctx, testRoomKey, func(r *Room) error {
		meta, ok := r.MetaLocked("schema_version")
		require.True(t, ok)
		require.Equal(t, SchemaVersion, meta)
		require.Equal(t, "", r.TextLocked())
		require.NotNil(t, r.FullStateLocked())
		return nil
	}))

	var room *Room
	require.NoError(t, mgr.WithRoom(ctx, testRoomKey, func(r *Room) error {
		room = r
		return nil
	}))
	require.Equal(t, testRoomKey, room.Key())
	require.Equal(t, "", room.Text())
	require.NotNil(t, room.FullState())

	// Acquire/Release idempotence.
	lease, err := mgr.AcquireRoom(ctx, testRoomKey)
	require.NoError(t, err)
	require.NotNil(t, lease.Room())
	lease.Release()
	lease.Release()
	var inflightAfter int64 = -1
	require.NoError(t, mgr.WithRoom(ctx, testRoomKey, func(r *Room) error {
		inflightAfter = r.inflight.Load()
		return nil
	}))
	require.Equal(t, int64(1), inflightAfter, "inside WithRoom the callback holds one lease")
	require.Equal(t, int64(0), room.inflight.Load(), "lease released after WithRoom returns")
}
