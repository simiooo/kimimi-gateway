package sync

import (
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

const testTimeout = 5 * time.Second
const pollInterval = 25 * time.Millisecond

func waitFor(t *testing.T, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(testTimeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", desc)
		}
		time.Sleep(pollInterval)
	}
}

type testClock struct {
	ms atomic.Int64
}

func newTestClock() *testClock {
	c := &testClock{}
	c.ms.Store(1700000000000)
	return c
}

func (c *testClock) Now() time.Time {
	return time.UnixMilli(c.ms.Load())
}

func (c *testClock) AdvanceMs(delta int64) {
	c.ms.Add(delta)
}

type fakeBridge struct {
	mu    sync.Mutex
	calls []bridgeCall
}

type bridgeCall struct {
	op        string
	sessionID string
	clientID  string
	agentIDs  []string
}

func (f *fakeBridge) SubscribeDownstream(sessionID string, agentIDs []string, clientID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := append([]string(nil), agentIDs...)
	f.calls = append(f.calls, bridgeCall{op: "sub", sessionID: sessionID, clientID: clientID, agentIDs: cp})
	return nil
}

func (f *fakeBridge) UnsubscribeDownstream(sessionID string, agentIDs []string, clientID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := append([]string(nil), agentIDs...)
	f.calls = append(f.calls, bridgeCall{op: "unsub", sessionID: sessionID, clientID: clientID, agentIDs: cp})
	return nil
}

func (f *fakeBridge) snapshotCalls() []bridgeCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]bridgeCall(nil), f.calls...)
}

func (f *fakeBridge) count(op, clientID string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.calls {
		if c.op == op && (clientID == "" || c.clientID == clientID) {
			n++
		}
	}
	return n
}

type deliverRecorder struct {
	mu     sync.Mutex
	frames map[string][]Frame
	calls  map[string]int
	fail   map[string]bool
}

func newDeliverRecorder() *deliverRecorder {
	return &deliverRecorder{
		frames: make(map[string][]Frame),
		calls:  make(map[string]int),
		fail:   make(map[string]bool),
	}
}

func (d *deliverRecorder) Deliver(clientID string, frame Frame) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls[clientID]++
	if d.fail[clientID] {
		return false
	}
	d.frames[clientID] = append(d.frames[clientID], frame)
	return true
}

func (d *deliverRecorder) SetFail(clientID string, fail bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.fail[clientID] = fail
}

func (d *deliverRecorder) Frames(clientID string) []Frame {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]Frame(nil), d.frames[clientID]...)
}

func (d *deliverRecorder) FramesOfType(clientID, typ string) []Frame {
	var out []Frame
	for _, f := range d.Frames(clientID) {
		if f.Type == typ {
			out = append(out, f)
		}
	}
	return out
}

func (d *deliverRecorder) CallCount(clientID string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.calls[clientID]
}

type fakeSnapshotLoader struct {
	mu   sync.Mutex
	data SnapshotData
	hook func(ctx context.Context, sessionID, agentID string) error
}

func (f *fakeSnapshotLoader) Load(ctx context.Context, sessionID, agentID string) (SnapshotData, error) {
	f.mu.Lock()
	hook := f.hook
	data := f.data
	f.mu.Unlock()
	if hook != nil {
		if err := hook(ctx, sessionID, agentID); err != nil {
			return SnapshotData{}, err
		}
	}
	f.mu.Lock()
	data = f.data
	f.mu.Unlock()
	if data.Turns == nil {
		data.Turns = []map[string]any{}
	}
	if data.States == nil {
		data.States = map[string]any{}
	}
	return data, nil
}

func (f *fakeSnapshotLoader) SetHook(hook func(ctx context.Context, sessionID, agentID string) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hook = hook
}

func (f *fakeSnapshotLoader) SetData(data SnapshotData) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.data = data
}

type testEnv struct {
	t        *testing.T
	store    *store.Store
	engine   *Engine
	acl      *tenancy.FakeACLStore
	resolver *tenancy.Resolver
	bridge   *fakeBridge
	snap     *fakeSnapshotLoader
	deliver  *deliverRecorder
	clock    *testClock
}

func newTestEnv(t *testing.T, mutate func(cfg *Config)) *testEnv {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{Driver: "sqlite", DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	require.NoError(t, store.RunMigrations(ctx, st))

	acl := tenancy.NewFakeACLStore()
	resolver, err := tenancy.NewResolver(acl, tenancy.PolicyConfig{UnclaimedPolicy: "admin_only"})
	require.NoError(t, err)

	clk := newTestClock()
	bridge := &fakeBridge{}
	snap := &fakeSnapshotLoader{
		data: SnapshotData{
			Turns:   []map[string]any{{"turn_id": "t0", "kind": "agent"}},
			States:  map[string]any{"agent": map[string]any{"status": "idle"}},
			HasMore: false,
		},
	}
	deliver := newDeliverRecorder()

	cfg := Config{
		Store:          st,
		ACLResolver:    resolver,
		Upstream:       bridge,
		SnapshotLoader: snap.Load,
		Deliver:        deliver.Deliver,
		Clock:          clk.Now,
		MaxSubBuffer:   defaultMaxSubBuffer,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	eng, err := NewEngine(cfg)
	require.NoError(t, err)
	require.NoError(t, eng.Start(ctx))
	t.Cleanup(func() { _ = eng.Close() })

	return &testEnv{
		t:        t,
		store:    st,
		engine:   eng,
		acl:      acl,
		resolver: resolver,
		bridge:   bridge,
		snap:     snap,
		deliver:  deliver,
		clock:    clk,
	}
}

func adminPrincipal() tenancy.Principal {
	return tenancy.Principal{UserID: "admin", SystemRole: tenancy.SystemRoleAdmin}
}

func memberPrincipal(userID string) tenancy.Principal {
	return tenancy.Principal{UserID: userID, SystemRole: tenancy.SystemRoleMember}
}

func flatFrame(t *testing.T, fields map[string]any) []byte {
	t.Helper()
	raw, err := json.Marshal(fields)
	require.NoError(t, err)
	return raw
}
