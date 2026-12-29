package prompting

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/simiooo/kimimi-gateway/internal/collab"
	"github.com/simiooo/kimimi-gateway/internal/delivery"
	"github.com/simiooo/kimimi-gateway/internal/store"
)

type draftRestorer interface {
	RestoreDraftContent(ctx context.Context, roomKey string, item collab.DraftRestore) error
}

// CRDTDraftCompensator implements delivery.DraftCompensator by appending the
// failed/expired/withdrawn prompt text back to the initiator's personal draft
// room as a new paragraph (never overwriting current typing). For shared drafts
// it also emits a gateway.notice so the initiator can explicitly restore to
// shared or copy original text.
type CRDTDraftCompensator struct {
	Rooms interface {
		draftRestorer
	}
	OnNotice func(userID, sessionID string, notice map[string]any)
}

func NewCRDTDraftCompensator(rm *collab.RoomManager) *CRDTDraftCompensator {
	return &CRDTDraftCompensator{Rooms: rm}
}

func (c *CRDTDraftCompensator) Compensate(ctx context.Context, row *store.OutboxPrompt, reason string) error {
	if row == nil || c.Rooms == nil {
		return nil
	}
	text := extractTextFromBody([]byte(row.BodyJSON))
	roomKey := defaultRoomKey(row.UserID, scopeKeyForSession(row.SessionID, nonEmptyAgent(row.AgentID)), "personal")
	trimmed := strings.TrimSpace(text)
	if trimmed != "" {
		if err := c.Rooms.RestoreDraftContent(ctx, roomKey, collab.DraftRestore{Text: text}); err != nil {
			return err
		}
	}
	if c.OnNotice != nil {
		notice := map[string]any{
			"code":            0,
			"severity":        map[bool]string{true: "warning", false: "info"}[reason == delivery.CompensateReasonFailed],
			"message":         "消息未送达已退回草稿：" + previewRunes(trimmed, 120),
			"action":          "restore_or_copy",
			"at_ms":           time.Now().UnixMilli(),
			"prompt_id":       row.PromptID,
			"agent_id":        row.AgentID,
			"reason":          reason,
			"content_preview": previewRunes(trimmed, 200),
			"restored_at_ms":  time.Now().UnixMilli(),
		}
		if reason == delivery.CompensateReasonExpiredToDraft {
			notice["type"] = "draft.expired_restored"
		}
		c.OnNotice(row.UserID, row.SessionID, notice)
	}
	return nil
}

func nonEmptyAgent(a string) string {
	if a == "" {
		return "main"
	}
	return a
}

func extractTextFromBody(body []byte) string {
	var parsed struct {
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
	}
	if json.Unmarshal(body, &parsed) != nil {
		return ""
	}
	parts := make([]string, 0, len(parsed.Content))
	for _, b := range parsed.Content {
		if b.Type == "text" && strings.TrimSpace(b.Text) != "" {
			parts = append(parts, b.Text)
		}
	}
	return strings.Join(parts, "\n")
}

func previewRunes(s string, max int) string {
	r := []rune(s)
	if len(r) <= max {
		return s
	}
	return string(r[:max]) + "…"
}
