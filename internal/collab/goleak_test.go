package collab

import (
	"context"
	"testing"
	"time"

	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestGoleakManagerLifecycle(t *testing.T) {
	baseline := goleak.IgnoreCurrent()
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{Driver: "sqlite", DataDir: t.TempDir()})
	require.NoError(t, err)
	require.NoError(t, store.RunMigrations(ctx, st))

	clock := newFakeClock()
	mgr, err := NewRoomManager(st, nil, Config{
		Now:                 clock.Now,
		IdleTTL:             10 * time.Minute,
		MaintenanceInterval: 5 * time.Millisecond,
	})
	require.NoError(t, err)
	mgr.RunMaintenance(ctx)

	ch, cancel, err := mgr.SubscribeContext(ctx, "leak-room", "c1", 4)
	require.NoError(t, err)
	upd := buildSeedUpdate(t, seedSpec{text: "leak check"})
	require.NoError(t, mgr.ApplySyncUpdate(ctx, "leak-room", upd, ""))
	res, err := mgr.CommitSend(ctx, CommitInput{
		RoomKey:       "leak-room",
		PromptID:      "leak-p1",
		UserID:        "u1",
		SessionID:     "sess-leak",
		PayloadSource: PayloadSourceConsumeRoom,
	})
	require.NoError(t, err)
	require.Equal(t, PromptKindPrompt, res.Kind)
	select {
	case _, ok := <-ch:
		require.True(t, ok)
	case <-time.After(2 * time.Second):
		t.Fatal("no broadcast received")
	}
	cancel()

	// Let the maintenance goroutine unload the idle room.
	clock.Advance(11 * time.Minute)
	deadline := time.Now().Add(3 * time.Second)
	for {
		if _, ok := roomInMap(mgr, "leak-room"); !ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for maintenance unload")
		}
		time.Sleep(25 * time.Millisecond)
	}

	require.NoError(t, mgr.Close())
	require.NoError(t, mgr.Close())
	require.NoError(t, st.Close())

	goleak.VerifyNone(t, baseline)
}
