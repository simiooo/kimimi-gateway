package autorecover

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/stretchr/testify/require"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{t: time.UnixMilli(1_700_000_000_000).UTC()}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func openTestStore(t *testing.T) *store.Store {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{Driver: "sqlite", DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, st.Close())
	})
	require.NoError(t, store.RunMigrations(ctx, st))
	return st
}

type fakeBridge struct {
	mu sync.Mutex

	snapshot      RuntimeSnapshot
	snapshotErr   error
	snapshotCalls int

	continueCalls int
	continueFn    func(ctx context.Context, sessionID string) (int, int, error)

	putCalls     int
	putPromptIDs []string
	putSessions  []string
	putBodies    [][]byte
	putFn        func(ctx context.Context, sessionID, upstreamPromptID string, body []byte) (int, int, error)

	compactCalls        int
	compactPromptIDs    []string
	compactSessions     []string
	compactInstructions []string
	compactFn           func(ctx context.Context, sessionID, promptID, instruction string) (int, int, string, error)
}

func newFakeBridge() *fakeBridge {
	return &fakeBridge{snapshot: RuntimeSnapshot{Writable: true}}
}

func (f *fakeBridge) setSnapshot(s RuntimeSnapshot) {
	f.mu.Lock()
	f.snapshot = s
	f.mu.Unlock()
}

func (f *fakeBridge) setSnapshotErr(err error) {
	f.mu.Lock()
	f.snapshotErr = err
	f.mu.Unlock()
}

func (f *fakeBridge) setContinueFn(fn func(ctx context.Context, sessionID string) (int, int, error)) {
	f.mu.Lock()
	f.continueFn = fn
	f.mu.Unlock()
}

func (f *fakeBridge) setPutFn(fn func(ctx context.Context, sessionID, upstreamPromptID string, body []byte) (int, int, error)) {
	f.mu.Lock()
	f.putFn = fn
	f.mu.Unlock()
}

func (f *fakeBridge) setCompactFn(fn func(ctx context.Context, sessionID, promptID, instruction string) (int, int, string, error)) {
	f.mu.Lock()
	f.compactFn = fn
	f.mu.Unlock()
}

func (f *fakeBridge) ContinueSession(ctx context.Context, sessionID string) (int, int, error) {
	f.mu.Lock()
	f.continueCalls++
	fn := f.continueFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, sessionID)
	}
	return 200, 0, nil
}

func (f *fakeBridge) PutPrompt(ctx context.Context, sessionID, upstreamPromptID string, bodyJSON []byte) (int, int, error) {
	cp := append([]byte(nil), bodyJSON...)
	f.mu.Lock()
	f.putCalls++
	f.putPromptIDs = append(f.putPromptIDs, upstreamPromptID)
	f.putSessions = append(f.putSessions, sessionID)
	f.putBodies = append(f.putBodies, cp)
	fn := f.putFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, sessionID, upstreamPromptID, cp)
	}
	return 200, 0, nil
}

func (f *fakeBridge) CompactSession(ctx context.Context, sessionID, promptID, instruction string) (int, int, string, error) {
	f.mu.Lock()
	f.compactCalls++
	f.compactPromptIDs = append(f.compactPromptIDs, promptID)
	f.compactSessions = append(f.compactSessions, sessionID)
	f.compactInstructions = append(f.compactInstructions, instruction)
	fn := f.compactFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, sessionID, promptID, instruction)
	}
	return 200, 0, "ack-" + promptID, nil
}

func (f *fakeBridge) SessionRuntimeSnapshot(ctx context.Context, sessionID string) (RuntimeSnapshot, error) {
	f.mu.Lock()
	f.snapshotCalls++
	snap := f.snapshot
	err := f.snapshotErr
	f.mu.Unlock()
	if err != nil {
		return RuntimeSnapshot{}, err
	}
	return snap, nil
}

func (f *fakeBridge) counts() (continueCalls, putCalls, compactCalls, snapshotCalls int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.continueCalls, f.putCalls, f.compactCalls, f.snapshotCalls
}

func (f *fakeBridge) activeCalls() int {
	c, p, comp, _ := f.counts()
	return c + p + comp
}

func (f *fakeBridge) lastPutBody() []byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.putBodies) == 0 {
		return nil
	}
	return append([]byte(nil), f.putBodies[len(f.putBodies)-1]...)
}

func (f *fakeBridge) lastPutPromptID() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.putPromptIDs) == 0 {
		return ""
	}
	return f.putPromptIDs[len(f.putPromptIDs)-1]
}

func newTestHealer(t *testing.T, st *store.Store, bridge UpstreamBridge, clock *fakeClock, mutate func(*Config)) (*Healer, *NoteService) {
	t.Helper()
	cfg := Config{Clock: clock.Now}
	if mutate != nil {
		mutate(&cfg)
	}
	h, err := NewHealer(st.Bun(), bridge, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { h.Close() })
	return h, h.notes
}

func transientErr(msg string) BridgeError {
	return BridgeError{
		Layer:      "model_provider",
		Category:   CategoryTransientNetwork,
		Message:    msg,
		Retryable:  true,
		SideEffect: SideEffectNone,
		AgentID:    "main",
	}
}

func eventually(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("condition not met within %s: %s", timeout, msg)
		}
		time.Sleep(2 * time.Millisecond)
	}
}
