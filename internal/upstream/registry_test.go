package upstream

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type recordedCommand struct {
	Kind      string
	Shard     int
	SessionID string
	AgentIDs  []string
}

type mockSender struct {
	mu         sync.Mutex
	cmds       []recordedCommand
	subErr     error
	unsubErr   error
	curGen     uint64
	genByShard map[int]uint64
}

func newMockSender() *mockSender {
	return &mockSender{genByShard: map[int]uint64{}}
}

func (m *mockSender) SendSubscribe(ctx context.Context, shard int, sessionID string, agentIDs []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cmds = append(m.cmds, recordedCommand{Kind: "subscribe", Shard: shard, SessionID: sessionID, AgentIDs: append([]string(nil), agentIDs...)})
	return m.subErr
}

func (m *mockSender) SendUnsubscribe(ctx context.Context, shard int, sessionID string, agentIDs []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cmds = append(m.cmds, recordedCommand{Kind: "unsubscribe", Shard: shard, SessionID: sessionID, AgentIDs: append([]string(nil), agentIDs...)})
	return m.unsubErr
}

func (m *mockSender) ShardGeneration(shard int) uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.genByShard != nil {
		if g, ok := m.genByShard[shard]; ok {
			return g
		}
	}
	return m.curGen
}

func (m *mockSender) snapshot() []recordedCommand {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]recordedCommand(nil), m.cmds...)
}

func (m *mockSender) reset() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cmds = nil
}

func (m *mockSender) count(kind, sessionID string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, c := range m.cmds {
		if c.Kind == kind && (sessionID == "" || c.SessionID == sessionID) {
			n++
		}
	}
	return n
}

func (m *mockSender) last(kind string) (recordedCommand, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i := len(m.cmds) - 1; i >= 0; i-- {
		if m.cmds[i].Kind == kind {
			return m.cmds[i], true
		}
	}
	return recordedCommand{}, false
}

func newTestRegistry(t *testing.T, sender CommandSender, grace time.Duration, shardFor func(string) int) *SubscriptionRegistry {
	t.Helper()
	reg, err := NewSubscriptionRegistry(RegistryConfig{
		ShardForSession: shardFor,
		UnsubGrace:      grace,
		Sender:          sender,
		Logger:          discardLogger(),
	})
	require.NoError(t, err)
	t.Cleanup(reg.Close)
	return reg
}

func TestRegistry_SubscribeBatchesAgentsAndDeduplicatesClients(t *testing.T) {
	sender := newMockSender()
	reg := newTestRegistry(t, sender, 50*time.Millisecond, func(string) int { return 0 })

	require.NoError(t, reg.Subscribe("s1", []string{"main", "child"}, "clientA"))
	cmds := sender.snapshot()
	require.Len(t, cmds, 1)
	require.Equal(t, "subscribe", cmds[0].Kind)
	require.Equal(t, "s1", cmds[0].SessionID)
	require.Equal(t, []string{"main", "child"}, cmds[0].AgentIDs)

	// Existing clients / already-subscribed agents never trigger another subscribe.
	require.NoError(t, reg.Subscribe("s1", []string{"main"}, "clientB"))
	require.NoError(t, reg.Subscribe("s1", []string{"child"}, "clientB"))
	require.NoError(t, reg.Subscribe("s1", []string{"main"}, "clientA"))
	require.Equal(t, 1, sender.count("subscribe", "s1"))
}

func TestRegistry_MultiClientReuseAndGraceUnsubscribe(t *testing.T) {
	sender := newMockSender()
	grace := 70 * time.Millisecond
	reg := newTestRegistry(t, sender, grace, func(string) int { return 1 })

	require.NoError(t, reg.Subscribe("s1", []string{"main"}, "A"))
	require.NoError(t, reg.Subscribe("s1", []string{"main"}, "B"))
	require.Equal(t, 1, sender.count("subscribe", "s1"))

	// A leaves while B remains: no upstream unsubscribe.
	require.NoError(t, reg.Unsubscribe("s1", []string{"main"}, "A"))
	never(t, 3*grace, func() bool { return sender.count("unsubscribe", "s1") > 0 }, "no unsub while B remains")

	// B leaves: exactly one unsubscribe after grace.
	require.NoError(t, reg.Unsubscribe("s1", []string{"main"}, "B"))
	eventually(t, 2*time.Second, func() bool { return sender.count("unsubscribe", "s1") == 1 }, "unsubscribe after grace")
	cmd, ok := sender.last("unsubscribe")
	require.True(t, ok)
	require.Equal(t, []string{"main"}, cmd.AgentIDs)
	require.Equal(t, 1, sender.count("unsubscribe", "s1"))
}

func TestRegistry_StrictModeJitterNoOscillation(t *testing.T) {
	sender := newMockSender()
	grace := 80 * time.Millisecond
	reg := newTestRegistry(t, sender, grace, func(string) int { return 0 })

	require.NoError(t, reg.Subscribe("s1", []string{"main"}, "A"))
	require.Equal(t, 1, sender.count("subscribe", "s1"))

	// Unsubscribe then resubscribe 10ms later (< grace): timer cancelled, zero frames.
	require.NoError(t, reg.Unsubscribe("s1", []string{"main"}, "A"))
	time.Sleep(10 * time.Millisecond)
	require.NoError(t, reg.Subscribe("s1", []string{"main"}, "A"))

	never(t, 3*grace, func() bool {
		return sender.count("unsubscribe", "s1") > 0 || sender.count("subscribe", "s1") > 1
	}, "jitter must not emit subscribe/unsubscribe")

	// Another client joining during subscription also emits nothing.
	require.NoError(t, reg.Subscribe("s1", []string{"main"}, "B"))
	require.Equal(t, 1, sender.count("subscribe", "s1"))
}

func TestRegistry_ReleaseClientHardDisconnect(t *testing.T) {
	sender := newMockSender()
	grace := 60 * time.Millisecond
	reg := newTestRegistry(t, sender, grace, func(string) int { return 0 })

	require.NoError(t, reg.Subscribe("s1", []string{"main", "child"}, "A"))
	require.NoError(t, reg.Subscribe("s1", []string{"main", "child"}, "B"))
	require.Equal(t, 1, sender.count("subscribe", "s1"))

	// A hard-disconnects; B still watches main and child.
	reg.ReleaseClient("A")
	never(t, 3*grace, func() bool { return sender.count("unsubscribe", "") > 0 }, "B keeps main and child alive")

	// B hard-disconnects; both main and child have no clients -> one batched unsub.
	reg.ReleaseClient("B")
	eventually(t, 2*time.Second, func() bool { return sender.count("unsubscribe", "s1") == 1 }, "batched unsubscribe")
	cmd, ok := sender.last("unsubscribe")
	require.True(t, ok)
	require.Equal(t, []string{"child", "main"}, cmd.AgentIDs)
}

func TestRegistry_EmptyAgentIDsUnsubscribesAllClientAgents(t *testing.T) {
	sender := newMockSender()
	grace := 50 * time.Millisecond
	reg := newTestRegistry(t, sender, grace, func(string) int { return 0 })

	require.NoError(t, reg.Subscribe("s1", []string{"main", "child"}, "A"))
	require.NoError(t, reg.Unsubscribe("s1", nil, "A"))
	eventually(t, 2*time.Second, func() bool { return sender.count("unsubscribe", "s1") == 1 }, "unsubscribe all")
	cmd, ok := sender.last("unsubscribe")
	require.True(t, ok)
	require.ElementsMatch(t, []string{"main", "child"}, cmd.AgentIDs)
}

func TestRegistry_OnShardReconnectResubscribesActiveOnly(t *testing.T) {
	sender := newMockSender()
	grace := 50 * time.Millisecond
	shardFor := func(sid string) int {
		if sid == "sB" {
			return 1
		}
		return 0
	}
	reg := newTestRegistry(t, sender, grace, shardFor)

	require.NoError(t, reg.Subscribe("sA", []string{"main", "child"}, "clientA"))
	require.NoError(t, reg.Subscribe("sB", []string{"main"}, "clientB"))
	require.Equal(t, 1, sender.count("subscribe", "sA"))
	require.Equal(t, 1, sender.count("subscribe", "sB"))
	sender.reset()

	// Reconnect shard 1 only: only sB is resubscribed.
	active, err := reg.OnShardReconnect(1)
	require.NoError(t, err)
	require.Equal(t, []string{"sB"}, active)
	require.Equal(t, 0, sender.count("subscribe", "sA"))
	require.Equal(t, 1, sender.count("subscribe", "sB"))
	cmd, _ := sender.last("subscribe")
	require.Equal(t, 1, cmd.Shard)
	require.Equal(t, []string{"main"}, cmd.AgentIDs)

	// Shard 0 reconnect resubscribes sA as one batched subscribe even though it
	// was already marked upstreamSubscribed before disconnect.
	sender.reset()
	active, err = reg.OnShardReconnect(0)
	require.NoError(t, err)
	require.Equal(t, []string{"sA"}, active)
	require.Equal(t, 1, sender.count("subscribe", "sA"))
	cmd, _ = sender.last("subscribe")
	require.ElementsMatch(t, []string{"main", "child"}, cmd.AgentIDs)
}

func TestRegistry_OnShardReconnectDropsPendingGraceWithoutUnsubscribe(t *testing.T) {
	sender := newMockSender()
	grace := 60 * time.Millisecond
	reg := newTestRegistry(t, sender, grace, func(string) int { return 0 })

	require.NoError(t, reg.Subscribe("s1", []string{"main"}, "A"))
	require.NoError(t, reg.Unsubscribe("s1", []string{"main"}, "A"))
	sender.reset()

	active, err := reg.OnShardReconnect(0)
	require.NoError(t, err)
	require.Empty(t, active)
	require.Equal(t, 0, sender.count("subscribe", "s1"))
	never(t, 3*grace, func() bool { return sender.count("unsubscribe", "s1") > 0 }, "reconnect dropped pending grace")
}

func TestRegistry_GenerationSkipsDuplicateResubscribe(t *testing.T) {
	sender := newMockSender()
	sender.genByShard[0] = 1
	grace := 50 * time.Millisecond
	reg := newTestRegistry(t, sender, grace, func(string) int { return 0 })

	require.NoError(t, reg.Subscribe("s1", []string{"main"}, "A"))
	require.Equal(t, 1, sender.count("subscribe", "s1"))
	sender.reset()

	// Same connection generation: already subscribed on this conn, no resend.
	active, err := reg.OnShardReconnect(0)
	require.NoError(t, err)
	require.Equal(t, []string{"s1"}, active)
	require.Equal(t, 0, sender.count("subscribe", "s1"))

	// New connection generation: must resubscribe.
	sender.genByShard[0] = 2
	active, err = reg.OnShardReconnect(0)
	require.NoError(t, err)
	require.Equal(t, []string{"s1"}, active)
	require.Equal(t, 1, sender.count("subscribe", "s1"))
}

func TestRegistry_CloseCancelsTimersAndRejectsOps(t *testing.T) {
	sender := newMockSender()
	grace := 50 * time.Millisecond
	reg, err := NewSubscriptionRegistry(RegistryConfig{
		ShardForSession: func(string) int { return 0 },
		UnsubGrace:      grace,
		Sender:          sender,
		Logger:          discardLogger(),
	})
	require.NoError(t, err)

	require.NoError(t, reg.Subscribe("s1", []string{"main"}, "A"))
	require.NoError(t, reg.Unsubscribe("s1", []string{"main"}, "A"))
	reg.Close()
	never(t, 3*grace, func() bool { return sender.count("unsubscribe", "s1") > 0 }, "closed registry timer cancelled")
	require.ErrorIs(t, reg.Subscribe("s1", []string{"main"}, "B"), ErrRegistryClosed)
}

func TestRegistry_SenderErrorRetriesOnNextSubscribe(t *testing.T) {
	sender := newMockSender()
	sender.subErr = errors.New("boom")
	reg := newTestRegistry(t, sender, 50*time.Millisecond, func(string) int { return 0 })

	err := reg.Subscribe("s1", []string{"main"}, "A")
	require.ErrorContains(t, err, "boom")
	require.Equal(t, 1, sender.count("subscribe", "s1"))

	sender.mu.Lock()
	sender.subErr = nil
	sender.mu.Unlock()
	require.NoError(t, reg.Subscribe("s1", []string{"main"}, "A"))
	require.Equal(t, 2, sender.count("subscribe", "s1"))
	// Once subscribed, a new client does not trigger more frames.
	require.NoError(t, reg.Subscribe("s1", []string{"main"}, "B"))
	require.Equal(t, 2, sender.count("subscribe", "s1"))
}
