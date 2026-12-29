package collab

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/reearth/ygo/crdt"
	ysync "github.com/reearth/ygo/sync"
)

// ErrViewerWriteForbidden is returned when a read-only (viewer) client attempts
// to send a SyncStep2/Update (mutating) message to a draft room.
var ErrViewerWriteForbidden = errors.New("collab: viewer cannot write draft sync")

// YjsSyncResult holds outputs of handling a y-protocols Sync message in a room.
type YjsSyncResult struct {
	// Reply is a sync-protocol reply frame to send directly to the requester
	// (e.g. SyncStep2 answer to a SyncStep1); nil when none.
	Reply []byte
	// Delta is a sync-encoded Update message (ysync.EncodeUpdate output) carrying
	// the new persisted changes, to broadcast to OTHER room peers. Nil when the
	// message produced no new changes.
	Delta []byte
	// FullState is Y.encodeStateAsUpdate equivalent for the whole room after apply.
	FullState []byte
}

// HandleYjsSync processes one standard y-protocols Sync message from a client.
// bin is the inner sync message (starting with varuint msgType 0/1/2, matching
// yjs_dart writeSyncStep1/writeSyncStep2/writeUpdate output).
// viewer (canWrite=false) clients may only send SyncStep1 (read-only handshake);
// mutating messages return ErrViewerWriteForbidden without touching the doc.
func (m *RoomManager) HandleYjsSync(ctx context.Context, roomKey string, bin []byte, canWrite bool) (*YjsSyncResult, error) {
	if m == nil || m.st == nil {
		return nil, ErrNilStore
	}
	if roomKey == "" {
		return nil, ErrRoomKeyRequired
	}
	if len(bin) == 0 {
		return nil, ErrEmptyUpdate
	}
	if len(bin) > MaxClientUpdateBytes {
		return nil, ErrUpdateTooLarge
	}
	msgType, _, err := ysync.ReadSyncMessage(bin)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidClientUpdate, err)
	}
	if !canWrite && msgType != ysync.MsgSyncStep1 {
		return nil, ErrViewerWriteForbidden
	}

	lease, err := m.AcquireRoom(ctx, roomKey)
	if err != nil {
		return nil, err
	}
	defer lease.Release()
	room := lease.Room()

	room.mu.Lock()
	if room.destroyed {
		room.mu.Unlock()
		return nil, ErrManagerClosed
	}
	svBeforeEnc := crdt.EncodeStateVectorV1(room.doc)
	svBefore := room.doc.StateVector()
	reply, applyErr := ysync.ApplySyncMessage(room.doc, bin, originRemote)
	if applyErr != nil {
		rerr := m.reloadRoomDocLocked(ctx, room)
		room.mu.Unlock()
		if rerr != nil {
			return nil, errors.Join(fmt.Errorf("%w: %v", ErrInvalidClientUpdate, applyErr), rerr)
		}
		return nil, fmt.Errorf("%w: %v", ErrInvalidClientUpdate, applyErr)
	}

	var deltaSync []byte
	if msgType != ysync.MsgSyncStep1 {
		rawDelta := crdt.EncodeStateAsUpdateV1(room.doc, svBefore)
		if !bytes.Equal(svBeforeEnc, crdt.EncodeStateVectorV1(room.doc)) {
			_, slow, perr := m.persistDraftDeltaLocked(ctx, room, rawDelta, time.UnixMilli(m.now().UnixMilli()))
			if perr != nil {
				room.mu.Unlock()
				m.notifySlow(room.key, slow)
				return nil, perr
			}
			// persistDraftDeltaLocked persists rawDelta and broadcasts rawDelta to internal
			// subscribers once; WS peers receive deltaSync via gatewayws collab.sync envelopes.
			_ = slow
			deltaSync = ysync.EncodeUpdate(rawDelta)
		}
	}
	full := room.fullStateLocked()
	room.mu.Unlock()
	return &YjsSyncResult{Reply: reply, Delta: deltaSync, FullState: full}, nil
}

// HeadStateVector returns EncodeStateVectorV1 of the authoritative room doc for
// client convergence checks (PLAN §22.17(B) 铁律四).
func (m *RoomManager) HeadStateVector(ctx context.Context, roomKey string) ([]byte, error) {
	lease, err := m.AcquireRoom(ctx, roomKey)
	if err != nil {
		return nil, err
	}
	defer lease.Release()
	room := lease.Room()
	room.mu.Lock()
	defer room.mu.Unlock()
	if room.destroyed {
		return nil, ErrManagerClosed
	}
	return crdt.EncodeStateVectorV1(room.doc), nil
}
