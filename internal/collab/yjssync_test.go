package collab

import (
	"context"
	"errors"
	"testing"

	"github.com/reearth/ygo/crdt"
	ysync "github.com/reearth/ygo/sync"
	"github.com/simiooo/kimimi-gateway/internal/store"
)

func TestHandleYjsSyncStepHandshakeAndViewerGuard(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := store.Open(ctx, store.Config{Driver: "sqlite", DataDir: dir, DSN: "file:" + dir + "/ys.sqlite"})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if err := store.RunMigrations(ctx, st); err != nil {
		t.Fatal(err)
	}
	rm, err := NewRoomManager(st, nil, Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer rm.Close()

	roomKey := "personal:u1:s:sy:a:main"
	// Simulate a client doc with text and a SyncStep1 handshake to server.
	clientDoc := crdt.New()
	ct := clientDoc.GetText("text")
	clientDoc.Transact(func(txn *crdt.Transaction) { ct.Insert(txn, 0, "hello-collab", nil) }, nil)
	_ = ct

	step1 := ysync.EncodeSyncStep1(clientDoc)
	// viewer can do SyncStep1
	res, err := rm.HandleYjsSync(ctx, roomKey, step1, false)
	if err != nil {
		t.Fatalf("viewer step1 failed: %v", err)
	}
	if len(res.Reply) == 0 {
		t.Fatalf("expected SyncStep2 reply")
	}
	// Apply server step2 into client doc -> both have converged? Client sent its update? No, step1 only asks server->client.
	// Now client sends Update (write) with its text.
	upd := crdt.EncodeStateAsUpdateV1(clientDoc, crdt.StateVector{})
	updateMsg := ysync.EncodeUpdate(upd)
	// Viewer cannot write update:
	if _, err := rm.HandleYjsSync(ctx, roomKey, updateMsg, false); !errors.Is(err, ErrViewerWriteForbidden) {
		t.Fatalf("viewer update should be forbidden, got %v", err)
	}
	// Editor can write update:
	wres, err := rm.HandleYjsSync(ctx, roomKey, updateMsg, true)
	if err != nil {
		t.Fatalf("writer update failed: %v", err)
	}
	if len(wres.Delta) == 0 {
		t.Fatalf("expected non-empty delta for new text update")
	}
	sv1, err := rm.HeadStateVector(ctx, roomKey)
	if err != nil {
		t.Fatal(err)
	}
	// Re-applying same update must produce no new delta (idempotent / no echo loop).
	wres2, err := rm.HandleYjsSync(ctx, roomKey, updateMsg, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(wres2.Delta) != 0 {
		t.Fatalf("duplicate update should produce zero delta, got %d bytes", len(wres2.Delta))
	}
	sv2, _ := rm.HeadStateVector(ctx, roomKey)
	if string(sv1) != string(sv2) {
		t.Fatalf("state vector changed after idempotent duplicate update")
	}
	// Malformed bin rejected cleanly.
	if _, err := rm.HandleYjsSync(ctx, roomKey, []byte{0xFF, 0xFF, 0x01}, true); err == nil {
		t.Fatalf("malformed update should return error")
	}
}
