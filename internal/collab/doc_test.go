package collab

import (
	"bytes"
	"encoding/json"
	"errors"
	"testing"

	"github.com/reearth/ygo/crdt"
	"github.com/stretchr/testify/require"
)

func newRoomFromSpec(t *testing.T, spec seedSpec) *Room {
	t.Helper()
	upd := buildSeedUpdate(t, spec)
	r, err := NewRoom("test:room", upd, nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		r.mu.Lock()
		r.destroyLocked()
		r.mu.Unlock()
	})
	return r
}

func snapshotOf(t *testing.T, r *Room) *ConsumeSnapshot {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	snap, err := extractSnapshotLocked(r)
	require.NoError(t, err)
	return snap
}

func TestNewRoomInitializesSharedTypesAndMeta(t *testing.T) {
	r, err := NewRoom("personal:u1:s:sid:a:main", nil, nil)
	require.NoError(t, err)
	defer func() {
		r.mu.Lock()
		r.destroyLocked()
		r.mu.Unlock()
	}()
	require.Equal(t, "personal:u1:s:sid:a:main", r.Key())

	r.mu.Lock()
	defer r.mu.Unlock()
	require.NotNil(t, r.doc)
	require.NotNil(t, r.text)
	require.NotNil(t, r.order)
	require.NotNil(t, r.atts)
	require.NotNil(t, r.cmd)
	require.NotNil(t, r.meta)

	sv, ok := r.MetaLocked("schema_version")
	require.True(t, ok)
	require.Equal(t, SchemaVersion, sv, "schema_version is stored as the Y.Map<string> value \"1\"")
	var parsed int
	require.NoError(t, json.Unmarshal([]byte(sv), &parsed))
	require.Equal(t, 1, parsed)

	require.Equal(t, "", r.TextLocked())
	require.Equal(t, 0, r.TextLenLocked())
	require.Empty(t, r.AttachmentOrderLocked())
	require.NotEmpty(t, r.FullStateLocked())
}

func TestNewRoomRejectsEmptyKey(t *testing.T) {
	_, err := NewRoom("", nil, nil)
	require.ErrorIs(t, err, ErrRoomKeyRequired)
}

func TestNewRoomReplaysSnapshotAndUpdates(t *testing.T) {
	p := newPeerDoc(11)
	p.doc.Transact(func(txn *crdt.Transaction) {
		p.text.Insert(txn, 0, "hello", nil)
	}, "a")
	snapshot := p.FullState()
	sv := p.doc.StateVector()
	p.doc.Transact(func(txn *crdt.Transaction) {
		p.text.Insert(txn, p.text.Len(), " world", nil)
	}, "b")
	full := p.FullState()
	// Extract only the second update as a diff against the snapshot state.
	secondDelta, err := crdt.DiffUpdateV1(full, sv)
	require.NoError(t, err)
	p.Destroy()

	r, err := NewRoom("k", snapshot, [][]byte{secondDelta})
	require.NoError(t, err)
	defer func() {
		r.mu.Lock()
		r.destroyLocked()
		r.mu.Unlock()
	}()
	require.Equal(t, "hello world", r.Text())

	// Corrupt snapshot returns an error and does not leak a usable Room.
	_, err = NewRoom("k", []byte{0xff, 0xff, 0xff}, nil)
	require.ErrorIs(t, err, ErrSnapshotLoad)
}

func TestUTF16LengthAndDeleteChineseEmoji(t *testing.T) {
	text := "你好👨‍👩‍👧世界"
	require.Equal(t, len(utf16Decode(text)), utf16Length(text))
	require.NotEqual(t, len(text), utf16Length(text))

	r := newRoomFromSpec(t, seedSpec{text: text})
	r.mu.Lock()
	require.Equal(t, utf16Length(text), r.TextLenLocked(), "ygo Len is UTF-16 code units")
	snap, err := extractSnapshotLocked(r)
	require.NoError(t, err)
	require.Equal(t, text, snap.WireText)
	require.Equal(t, utf16Length(text), snap.ConsumedChars)
	r.mu.Unlock()

	// Deleting the full UTF-16 length clears the text.
	r.mu.Lock()
	r.doc.Transact(func(txn *crdt.Transaction) {
		r.text.Delete(txn, 0, r.text.Len())
	}, originConsume)
	require.Equal(t, "", r.TextLocked())
	require.Equal(t, 0, r.TextLenLocked())
	r.mu.Unlock()
}

func TestUTF16OffsetToByteIndex(t *testing.T) {
	s := "a中文😀b"
	require.Equal(t, 0, utf16OffsetToByteIndex(s, 0))
	require.Equal(t, 1, utf16OffsetToByteIndex(s, 1))
	// '中' is 1 UTF-16 unit and 3 UTF-8 bytes.
	require.Equal(t, 4, utf16OffsetToByteIndex(s, 2))
	// '😀' occupies UTF-16 units 3 and 4 (byte offset 7..11); an offset inside
	// the surrogate pair snaps forward to the next character boundary.
	bytesBeforeEmoji := len("a中文")
	require.Equal(t, bytesBeforeEmoji, utf16OffsetToByteIndex(s, 3))
	require.Equal(t, bytesBeforeEmoji+4, utf16OffsetToByteIndex(s, 4))
	require.Equal(t, bytesBeforeEmoji+4, utf16OffsetToByteIndex(s, 5))
	require.Equal(t, len(s), utf16OffsetToByteIndex(s, 100))
	require.Equal(t, 0, utf16OffsetToByteIndex(s, -5))
}

func TestExtractInlineAttachmentIDsOrderAndDedup(t *testing.T) {
	wire := "先看 [图一](kimi-code-composer://attachments/att_1)，再看 " +
		"[同名](kimi-code-composer://attachments/att_2) 和 [重复](kimi-code-composer://attachments/att_1)，" +
		"最后 [普通链接](https://example.com/attachments/x) 不算。"
	ids := extractInlineAttachmentIDs(wire)
	require.Equal(t, []string{"att_1", "att_2", "att_1"}, ids)
	require.Nil(t, extractInlineAttachmentIDs("没有附件"))
}

func TestExtractSnapshotAttachmentsOrderAndInline(t *testing.T) {
	spec := seedSpec{
		text: "看 [图](kimi-code-composer://attachments/a1) 和 [另一个](kimi-code-composer://attachments/a3)",
		attachments: map[string]string{
			"a1": attMetaJSON(t, AttachmentMeta{AttID: "a1", Kind: "image", Name: "pic.png"}),
			"a2": attMetaJSON(t, AttachmentMeta{AttID: "a2", Kind: "file", Name: "doc.pdf"}),
			"a3": attMetaJSON(t, AttachmentMeta{AttID: "a3", Kind: "file", Name: "notes.txt"}),
			"a4": attMetaJSON(t, AttachmentMeta{AttID: "a4", Kind: "file", Name: "orphan.txt"}),
		},
		order: []string{"a2", "a1", "missing-meta"},
		commandState: map[string]string{
			CommandStateKeyMode: CommandModeSkill,
			CommandStateKeySelectedSkills: `[{"name":"review","path":"skills/review",` +
				`"sourceKind":"project","args":"src/"}]`,
		},
	}
	r := newRoomFromSpec(t, spec)
	snap := snapshotOf(t, r)
	require.Equal(t, spec.text, snap.WireText)
	require.Equal(t, utf16Length(spec.text), snap.ConsumedChars)
	// attachment_order first (missing metadata skipped), then inline extras deduped.
	require.Equal(t, []string{"a2", "a1", "a3"}, snap.AttachmentIDs)
	require.Len(t, snap.Attachments, 3)
	require.Equal(t, "image", snap.Attachments["a1"].Kind)
	require.Equal(t, CommandModeSkill, snap.Mode)
	require.Equal(t, []SkillItem{{Name: "review", Path: strPtr("skills/review"), SourceKind: "project", Args: strPtr("src/")}}, snap.Skills)
	require.Nil(t, snap.ActiveBuiltinAction)
}

func strPtr(s string) *string { return &s }

func TestExtractSnapshotCommandStateBuiltinAction(t *testing.T) {
	r := newRoomFromSpec(t, seedSpec{
		text: "压缩重点",
		commandState: map[string]string{
			CommandStateKeyMode:                CommandModeBuiltinAction,
			CommandStateKeyActiveBuiltinAction: `{"action":"compact","draft_arg":"保留迁移"}`,
			CommandStateKeyCommandDisplayLabel: "/compact",
		},
	})
	snap := snapshotOf(t, r)
	require.Equal(t, CommandModeBuiltinAction, snap.Mode)
	require.NotNil(t, snap.ActiveBuiltinAction)
	require.Equal(t, "compact", snap.ActiveBuiltinAction.Action)
	require.Equal(t, "保留迁移", snap.ActiveBuiltinAction.DraftArg)
	require.Contains(t, snap.ActiveBuiltinActionJSON, `"compact"`)
}

func TestExtractSnapshotInvalidCommandStateAndAttachmentJSON(t *testing.T) {
	r := newRoomFromSpec(t, seedSpec{
		commandState: map[string]string{CommandStateKeySelectedSkills: `[{bad`},
	})
	r.mu.Lock()
	_, err := extractSnapshotLocked(r)
	r.mu.Unlock()
	require.ErrorIs(t, err, ErrInvalidCommandState)

	r2 := newRoomFromSpec(t, seedSpec{
		commandState: map[string]string{CommandStateKeyMode: "weird_mode"},
	})
	r2.mu.Lock()
	_, err = extractSnapshotLocked(r2)
	r2.mu.Unlock()
	require.ErrorIs(t, err, ErrInvalidCommandState)

	r3 := newRoomFromSpec(t, seedSpec{
		attachments: map[string]string{"bad": `{not-json`},
		order:       []string{"bad"},
	})
	r3.mu.Lock()
	_, err = extractSnapshotLocked(r3)
	r3.mu.Unlock()
	require.ErrorIs(t, err, ErrInvalidAttachmentMeta)
}

func TestAssembleBodyTextAndAttachmentRefs(t *testing.T) {
	spec := seedSpec{
		text: "看 [图](kimi-code-composer://attachments/a1)",
		attachments: map[string]string{
			"a1": attMetaJSON(t, AttachmentMeta{AttID: "a1", Kind: "image", Name: "pic.png"}),
			"a2": attMetaJSON(t, AttachmentMeta{AttID: "a2", Kind: "file", Name: "doc.pdf", CustomName: strPtr("自定义.pdf")}),
			"a3": attMetaJSON(t, AttachmentMeta{AttID: "a3", Kind: "file", Name: "host.go", SourcePathOnHost: strPtr("src/host.go")}),
		},
		order: []string{"a2", "a1", "a3"},
	}
	r := newRoomFromSpec(t, spec)
	snap := snapshotOf(t, r)

	var calls []string
	resolver := AttachmentResolverFunc(func(attID string, meta AttachmentMeta) (string, bool, error) {
		calls = append(calls, attID)
		return "up-" + attID, true, nil
	})
	built, err := BuildUpstreamBody(snap, BodyBuildOptions{Resolver: resolver, Delivery: DeliveryQueue, AgentID: "main"})
	require.NoError(t, err)
	require.Equal(t, PromptKindPrompt, built.Kind)
	require.ElementsMatch(t, []string{"a1", "a2"}, calls, "source_path_on_host attachment must not need a resolver call")
	require.Equal(t, []string{"a2", "a1", "a3"}, built.ConsumedAttachmentIDs)
	require.False(t, built.ResetCommandState)
	require.True(t, built.ConsumeAttachments)
	require.Equal(t, snap.WireText, built.ConsumedText)
	require.Equal(t, snap.ConsumedChars, built.ConsumedChars)

	var parsed struct {
		Content  []map[string]any `json:"content"`
		AgentID  string           `json:"agent_id"`
		Delivery string           `json:"delivery"`
		Skills   []map[string]any `json:"skills"`
	}
	require.NoError(t, json.Unmarshal(built.BodyJSON, &parsed))
	require.Len(t, parsed.Content, 4)
	require.Equal(t, "text", parsed.Content[0]["type"])
	require.Equal(t, spec.text, parsed.Content[0]["text"])

	// a2 -> file block with custom display name and resolved file_id.
	require.Equal(t, "file", parsed.Content[1]["type"])
	require.Equal(t, "up-a2", parsed.Content[1]["file_id"])
	require.Equal(t, "自定义.pdf", parsed.Content[1]["name"])

	// a1 -> image block with source {kind:file, file_id}.
	require.Equal(t, "image", parsed.Content[2]["type"])
	src, ok := parsed.Content[2]["source"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, "file", src["kind"])
	require.Equal(t, "up-a1", src["file_id"])

	// a3 -> file block with host path, no file_id.
	require.Equal(t, "file", parsed.Content[3]["type"])
	require.Equal(t, "src/host.go", parsed.Content[3]["path"])
	require.Nil(t, parsed.Content[3]["file_id"])
	require.Equal(t, "queue", parsed.Delivery)
	require.Empty(t, parsed.AgentID, "agent_id omitted for main")
	require.Empty(t, parsed.Skills)
}

func TestAssembleBodyAgentIDAndDelivery(t *testing.T) {
	r := newRoomFromSpec(t, seedSpec{text: "hi"})
	snap := snapshotOf(t, r)
	built, err := BuildUpstreamBody(snap, BodyBuildOptions{AgentID: "btw-1", Delivery: DeliverySteer})
	require.NoError(t, err)
	body := decodeJSONMap(t, built.BodyJSON)
	require.Equal(t, "btw-1", body["agent_id"])
	require.Equal(t, "steer", body["delivery"])
	require.Equal(t, "prompt", built.Kind)
}

func TestAssembleSkillsAndCommandReset(t *testing.T) {
	r := newRoomFromSpec(t, seedSpec{
		text: "审查 src/auth",
		commandState: map[string]string{
			CommandStateKeyMode: CommandModeSkill,
			CommandStateKeySelectedSkills: `[{"name":"review","path":"skills/review","args":"src/auth"},` +
				`{"name":"security-check","skill_path_ref":"ref-1"}]`,
			CommandStateKeyCommandDisplayLabel: "/skill:review",
		},
	})
	snap := snapshotOf(t, r)
	built, err := BuildUpstreamBody(snap, BodyBuildOptions{})
	require.NoError(t, err)
	require.True(t, built.ResetCommandState)
	require.Len(t, built.ConsumedSkills, 2)
	require.Equal(t, "review", built.ConsumedSkills[0].Name)
	require.NotNil(t, built.ConsumedSkills[0].Path)
	require.Equal(t, "skills/review", *built.ConsumedSkills[0].Path)
	require.NotNil(t, built.ConsumedSkills[0].Args)
	require.Equal(t, "src/auth", *built.ConsumedSkills[0].Args)
	require.Equal(t, "security-check", built.ConsumedSkills[1].Name)
	require.Nil(t, built.ConsumedSkills[1].Args, "empty args omitted")

	body := decodeJSONMap(t, built.BodyJSON)
	rawSkills, ok := body["skills"].([]any)
	require.True(t, ok)
	require.Len(t, rawSkills, 2)
	first := rawSkills[0].(map[string]any)
	require.Equal(t, "review", first["name"])
	require.Equal(t, "src/auth", first["args"])
	require.NotContains(t, first, "skill_path_ref", "upstream skill body only carries name/path/args")
	require.NotContains(t, first, "sourceKind")
}

func TestAssembleNormalModeSkipsCommandReset(t *testing.T) {
	r := newRoomFromSpec(t, seedSpec{
		text: "hello",
		commandState: map[string]string{
			CommandStateKeyMode:           CommandModeNormal,
			CommandStateKeySelectedSkills: "[]",
		},
	})
	snap := snapshotOf(t, r)
	built, err := BuildUpstreamBody(snap, BodyBuildOptions{})
	require.NoError(t, err)
	require.False(t, built.ResetCommandState)
	body := decodeJSONMap(t, built.BodyJSON)
	require.NotContains(t, body, "skills")
}

func TestAssembleBuiltinAction(t *testing.T) {
	r := newRoomFromSpec(t, seedSpec{
		text: "重点保留迁移",
		commandState: map[string]string{
			CommandStateKeyMode:                CommandModeBuiltinAction,
			CommandStateKeyActiveBuiltinAction: `{"action":"compact","draft_arg":"保留迁移"}`,
		},
	})
	snap := snapshotOf(t, r)
	built, err := BuildUpstreamBody(snap, BodyBuildOptions{})
	require.NoError(t, err)
	require.Equal(t, PromptKindBuiltinAction, built.Kind)
	require.Equal(t, "compact", built.Action)
	require.Equal(t, "保留迁移", built.ActionArg)
	require.Nil(t, built.BodyJSON)
	require.True(t, built.ResetCommandState)
	require.False(t, built.ConsumeAttachments)
}

func TestAssembleBuiltinActionMissingAction(t *testing.T) {
	r := newRoomFromSpec(t, seedSpec{
		commandState: map[string]string{
			CommandStateKeyMode:                CommandModeBuiltinAction,
			CommandStateKeyActiveBuiltinAction: `{}`,
		},
	})
	snap := snapshotOf(t, r)
	_, err := BuildUpstreamBody(snap, BodyBuildOptions{})
	require.ErrorIs(t, err, ErrInvalidBuiltinAction)
}

func TestAssembleNothingToSend(t *testing.T) {
	r := newRoomFromSpec(t, seedSpec{text: "   \n\t "})
	snap := snapshotOf(t, r)
	_, err := BuildUpstreamBody(snap, BodyBuildOptions{})
	require.ErrorIs(t, err, ErrNothingToSend)

	empty := &ConsumeSnapshot{WireText: "", Attachments: map[string]AttachmentMeta{}, Mode: CommandModeNormal}
	_, err = BuildUpstreamBody(empty, BodyBuildOptions{})
	require.ErrorIs(t, err, ErrNothingToSend)

	skillOnly := &ConsumeSnapshot{WireText: "  ", Attachments: map[string]AttachmentMeta{}, Mode: CommandModeSkill}
	_, err = BuildUpstreamBody(skillOnly, BodyBuildOptions{})
	require.ErrorIs(t, err, ErrNothingToSend)

	// Attachments alone count as something to send.
	r2 := newRoomFromSpec(t, seedSpec{
		attachments: map[string]string{"a1": attMetaJSON(t, AttachmentMeta{AttID: "a1", Kind: "file", Name: "f.txt"})},
		order:       []string{"a1"},
	})
	built, err := BuildUpstreamBody(snapshotOf(t, r2), BodyBuildOptions{
		Resolver: AttachmentResolverFunc(func(string, AttachmentMeta) (string, bool, error) { return "fid-1", true, nil }),
	})
	require.NoError(t, err)
	body := decodeJSONMap(t, built.BodyJSON)
	require.Empty(t, contentTexts(t, body))
	blocks := body["content"].([]any)
	require.Len(t, blocks, 1)
	require.Equal(t, "fid-1", blocks[0].(map[string]any)["file_id"])
}

func TestAssembleAttachmentPendingAndErrors(t *testing.T) {
	r := newRoomFromSpec(t, seedSpec{
		text: "看图",
		attachments: map[string]string{
			"a1": attMetaJSON(t, AttachmentMeta{AttID: "a1", Kind: "image", Name: "x.png"}),
		},
		order: []string{"a1"},
	})
	snap := snapshotOf(t, r)

	_, err := BuildUpstreamBody(snap, BodyBuildOptions{
		Resolver: AttachmentResolverFunc(func(string, AttachmentMeta) (string, bool, error) {
			return "", false, nil
		}),
	})
	require.ErrorIs(t, err, ErrAttachmentPending)

	_, err = BuildUpstreamBody(snap, BodyBuildOptions{
		Resolver: AttachmentResolverFunc(func(string, AttachmentMeta) (string, bool, error) {
			return "", true, nil
		}),
	})
	require.ErrorIs(t, err, ErrAttachmentPending)

	_, err = BuildUpstreamBody(snap, BodyBuildOptions{
		Resolver: AttachmentResolverFunc(func(string, AttachmentMeta) (string, bool, error) {
			return "", false, errors.New("boom")
		}),
	})
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrAttachmentPending)
	require.Contains(t, err.Error(), "boom")

	// UpstreamFileID embedded in the shared metadata works without a resolver.
	r2 := newRoomFromSpec(t, seedSpec{
		text: "看图",
		attachments: map[string]string{
			"a1": attMetaJSON(t, AttachmentMeta{AttID: "a1", Kind: "image", Name: "x.png", UpstreamFileID: "meta-fid"}),
		},
		order: []string{"a1"},
	})
	built, err := BuildUpstreamBody(snapshotOf(t, r2), BodyBuildOptions{})
	require.NoError(t, err)
	require.Contains(t, string(built.BodyJSON), "meta-fid")
}

func TestBuildFixedBody(t *testing.T) {
	content := []map[string]any{{"type": "text", "text": "离线旧消息"}}
	_, b1, skills, err := buildFixedBody(content, nil, DeliveryQueue, "main")
	require.NoError(t, err)
	require.Nil(t, skills)
	m := decodeJSONMap(t, b1)
	require.Equal(t, []string{"离线旧消息"}, contentTexts(t, m))
	require.Equal(t, "queue", m["delivery"])
	require.NotContains(t, m, "agent_id")

	_, b2, skills2, err := buildFixedBody(content, []SkillItem{{Name: "review", Args: strPtr("x")}}, "", "btw")
	require.NoError(t, err)
	require.Len(t, skills2, 1)
	m2 := decodeJSONMap(t, b2)
	require.Equal(t, "btw", m2["agent_id"])
	require.Contains(t, m2, "skills")

	_, _, _, err = buildFixedBody(nil, nil, "", "")
	require.ErrorIs(t, err, ErrNothingToSend)
}

func TestBuildFixedBodyDeterministic(t *testing.T) {
	content := []map[string]any{
		{"type": "text", "text": "hi"},
		{"type": "file", "file_id": "f1", "name": "a.txt"},
	}
	_, b1, _, err := buildFixedBody(content, []SkillItem{{Name: "s"}}, DeliverySteer, "main")
	require.NoError(t, err)
	_, b2, _, err := buildFixedBody(content, []SkillItem{{Name: "s"}}, DeliverySteer, "main")
	require.NoError(t, err)
	require.True(t, bytes.Equal(b1, b2), "fixed body bytes must be byte-identical")
}
