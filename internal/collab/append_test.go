package collab

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/simiooo/kimimi-gateway/internal/store"
)

func TestRestoreDraftContentAppendsWithoutOverwriting(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := store.Open(ctx, store.Config{Driver: "sqlite", DataDir: dir, DSN: "file:" + dir + "/t.sqlite"})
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

	roomKey := "personal:u1:s:s1:a:main"
	err = rm.RestoreDraftContent(ctx, roomKey, DraftRestore{Text: "failed prompt text", AttachmentOrder: []string{"a1"}})
	if err != nil {
		t.Fatalf("restore 1: %v", err)
	}
	// Second restore appends rather than overwriting.
	attJSON, _ := json.Marshal(AttachmentMeta{AttID: "a2", Kind: "file", Name: "a.txt"})
	err = rm.RestoreDraftContent(ctx, roomKey, DraftRestore{
		Text: "second retry note", AttachmentMetas: map[string]string{"a2": string(attJSON)}, AttachmentOrder: []string{"a2", "a2"},
	})
	if err != nil {
		t.Fatalf("restore 2: %v", err)
	}
	var gotText string
	err = rm.WithRoom(ctx, roomKey, func(r *Room) error {
		gotText = r.TextLocked()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if gotText != "failed prompt text\n\nsecond retry note" {
		t.Fatalf("unexpected restored text %q", gotText)
	}
}
