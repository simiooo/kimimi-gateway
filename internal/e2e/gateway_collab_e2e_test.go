package e2e

import (
	"context"
	"testing"
	"time"

	"github.com/reearth/ygo/crdt"
	ysync "github.com/reearth/ygo/sync"
)

func TestGatewayCollabDraftMergeE2E(t *testing.T) {
	requireKIME2E(t)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	env := startGatewayEnv(t, ctx)
	wsID := env.createUpstreamWorkspace("collab-e2e")
	sid := env.createGatewaySession(wsID, "draft_collab_0001", "collab e2e")

	const roomKey = "shared:e2e-room-1"
	roomPayload := func() map[string]any {
		return map[string]any{"room_key": roomKey, "session_id": sid, "agent_id": "main"}
	}

	x := env.dialWS(env.adminToken, "X")
	y := env.dialWS(env.adminToken, "Y")

	docX := crdt.New()
	defer docX.Destroy()
	textX := docX.GetText("text")
	docY := crdt.New()
	defer docY.Destroy()
	textY := docY.GetText("text")

	handshake := func(c *wsClient, doc *crdt.Doc, reqID string) {
		t.Helper()
		step1 := ysync.EncodeSyncStep1(doc)
		c.send(wsOut{Type: "collab.sync", Channel: "collab", RequestID: reqID, Payload: roomPayload(), Bin: step1})
		reply := env.mustWaitFrame(c, 15*time.Second, "collab sync.step2 reply "+reqID, func(f wsFrame) bool {
			return f.Type == "collab.sync" && f.RequestID == reqID && len(f.Bin) > 0
		})
		msgType, _, err := ysync.ReadSyncMessage(reply.Bin)
		if err != nil {
			t.Fatalf("%s handshake reply not a sync message: %v", reqID, err)
		}
		if msgType != ysync.MsgSyncStep2 {
			t.Fatalf("%s handshake reply type=%d, want SyncStep2(%d)", reqID, msgType, ysync.MsgSyncStep2)
		}
		if _, err := ysync.ApplySyncMessage(doc, reply.Bin, "server-step2"); err != nil {
			t.Fatalf("%s apply step2: %v", reqID, err)
		}
	}

	// Both peers complete the initial SyncStep1/SyncStep2 handshake, joining the room.
	handshake(x, docX, "x-step1-1")
	handshake(y, docY, "y-step1-1")

	// Concurrent local edits computed independently before any peer update is applied.
	svX := docX.StateVector()
	docX.Transact(func(txn *crdt.Transaction) {
		textX.Insert(txn, 0, "X-共享段", nil)
	}, "local-x")
	rawX := crdt.EncodeStateAsUpdateV1(docX, svX)
	binX := ysync.EncodeUpdate(rawX)
	if len(rawX) == 0 || len(binX) == 0 {
		t.Fatalf("empty local X update (raw=%d bin=%d)", len(rawX), len(binX))
	}

	svY := docY.StateVector()
	docY.Transact(func(txn *crdt.Transaction) {
		textY.Insert(txn, textY.Len(), "Y-并发段", nil)
	}, "local-y")
	rawY := crdt.EncodeStateAsUpdateV1(docY, svY)
	binY := ysync.EncodeUpdate(rawY)
	if len(rawY) == 0 || len(binY) == 0 {
		t.Fatalf("empty local Y update (raw=%d bin=%d)", len(rawY), len(binY))
	}

	// Send both updates back-to-back before reading peer broadcasts.
	if err := x.write(wsOut{Type: "collab.sync", Channel: "collab", RequestID: "x-upd-1", Payload: roomPayload(), Bin: binX}); err != nil {
		t.Fatalf("send X update: %v", err)
	}
	if err := y.write(wsOut{Type: "collab.sync", Channel: "collab", RequestID: "y-upd-1", Payload: roomPayload(), Bin: binY}); err != nil {
		t.Fatalf("send Y update: %v", err)
	}

	applyPeerUpdate := func(c *wsClient, doc *crdt.Doc, peer string) {
		t.Helper()
		f := env.mustWaitFrame(c, 15*time.Second, "broadcast update from "+peer, func(f wsFrame) bool {
			return f.Type == "collab.sync" && f.RequestID == "" && len(f.Bin) > 0
		})
		msgType, _, err := ysync.ReadSyncMessage(f.Bin)
		if err != nil {
			t.Fatalf("peer %s broadcast not a sync message: %v", peer, err)
		}
		if msgType != ysync.MsgUpdate {
			t.Fatalf("peer %s broadcast type=%d, want Update(%d)", peer, msgType, ysync.MsgUpdate)
		}
		if _, err := ysync.ApplySyncMessage(doc, f.Bin, "peer-"+peer); err != nil {
			t.Fatalf("apply peer %s update: %v", peer, err)
		}
	}
	applyPeerUpdate(x, docX, "Y")
	applyPeerUpdate(y, docY, "X")

	// Fallback convergence round: both request missing state again.
	handshake(x, docX, "x-step1-2")
	handshake(y, docY, "y-step1-2")

	tx := textX.ToString()
	ty := textY.ToString()
	t.Logf("after merge: X=%q Y=%q", tx, ty)
	if tx != ty {
		t.Fatalf("X and Y texts diverged after merge: X=%q Y=%q", tx, ty)
	}
	for _, want := range []string{"X-共享段", "Y-并发段"} {
		if !containsAny(tx, want) {
			t.Fatalf("merged X text missing %q: %q", want, tx)
		}
		if !containsAny(ty, want) {
			t.Fatalf("merged Y text missing %q: %q", want, ty)
		}
	}

	// A brand-new reader fetches the authoritative room state from the server.
	z := env.dialWS(env.adminToken, "Z-reader")
	docZ := crdt.New()
	defer docZ.Destroy()
	_ = docZ.GetText("text")
	handshake(z, docZ, "z-step1-1")
	tz := docZ.GetText("text").ToString()
	t.Logf("fresh reader Z authoritative text: %q", tz)
	if tz != tx {
		t.Fatalf("fresh reader authoritative text %q != merged text %q", tz, tx)
	}
	for _, want := range []string{"X-共享段", "Y-并发段"} {
		if !containsAny(tz, want) {
			t.Fatalf("fresh reader authoritative text missing %q: %q", want, tz)
		}
	}

	env.close()
}
