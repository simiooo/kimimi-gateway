package collab

import (
	"context"
	"errors"
	"sort"
	"strings"

	"github.com/reearth/ygo/crdt"
)

// DraftRestore holds items appended back to a draft room by compensation.
type DraftRestore struct {
	Text            string
	AttachmentMetas map[string]string // att_id -> AttachmentMeta JSON string
	AttachmentOrder []string
}

// RestoreDraftContent appends text and attachment metadata back into the
// authoritative draft room (never overwriting existing text), persists the
// delta in one DB tx, and broadcasts it to subscribers. Safe to call on a
// personal room key such as personal:{userID}:{scopeKey} or shared:{scopeKey}.
func (m *RoomManager) RestoreDraftContent(ctx context.Context, roomKey string, item DraftRestore) error {
	if m == nil || m.st == nil {
		return ErrNilStore
	}
	if strings.TrimSpace(roomKey) == "" {
		return ErrRoomKeyRequired
	}
	if item.Text == "" && len(item.AttachmentOrder) == 0 && len(item.AttachmentMetas) == 0 {
		return nil
	}
	lease, err := m.AcquireRoom(ctx, roomKey)
	if err != nil {
		return err
	}
	defer lease.Release()
	room := lease.Room()

	// Precompute attachments outside Transact.
	metas := make(map[string]string, len(item.AttachmentMetas))
	keys := make([]string, 0, len(item.AttachmentMetas))
	for k, v := range item.AttachmentMetas {
		if k != "" {
			metas[k] = v
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	orderCopy := append([]string(nil), item.AttachmentOrder...)
	for _, id := range keys {
		found := false
		for _, existing := range orderCopy {
			if existing == id {
				found = true
				break
			}
		}
		if !found {
			orderCopy = append(orderCopy, id)
		}
	}

	room.mu.Lock()
	if room.destroyed {
		room.mu.Unlock()
		return ErrManagerClosed
	}
	svBefore := room.doc.StateVector()
	existingIDs := make(map[string]bool)
	for _, v := range room.order.ToSlice() {
		if s, ok := v.(string); ok {
			existingIDs[s] = true
		}
	}
	toAppend := make([]string, 0, len(orderCopy))
	for _, id := range orderCopy {
		if !existingIDs[id] {
			toAppend = append(toAppend, id)
		}
	}
	textToInsert := item.Text
	needSpace := textToInsert != "" && room.text.Len() > 0 && !strings.HasSuffix(room.text.ToString(), " ") && !strings.HasSuffix(room.text.ToString(), "\n")

	room.doc.Transact(func(txn *crdt.Transaction) {
		if textToInsert != "" {
			if needSpace {
				room.text.Insert(txn, room.text.Len(), " ", nil)
			}
			room.text.Insert(txn, room.text.Len(), textToInsert, nil)
		}
		for _, k := range keys {
			room.atts.Set(txn, k, metas[k])
		}
		if len(toAppend) > 0 {
			vals := make([]any, len(toAppend))
			for i, id := range toAppend {
				vals[i] = id
			}
			room.order.Push(txn, vals)
		}
	}, originConsume)

	delta := crdt.EncodeStateAsUpdateV1(room.doc, svBefore)
	if len(delta) == 0 {
		room.mu.Unlock()
		return nil
	}
	_, slow, perr := m.persistDraftDeltaLocked(ctx, room, delta, m.now())
	room.mu.Unlock()
	m.notifySlow(room.key, slow)
	if perr != nil && !errors.Is(perr, context.Canceled) {
		return perr
	}
	return perr
}
