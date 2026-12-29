package sync

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type listFrameCollector struct {
	mu     sync.Mutex
	frames []Frame
}

func collectListFrames(t *testing.T, env *testEnv) *listFrameCollector {
	t.Helper()
	ch, cancel := env.engine.SubscribeListSummary(256)
	col := &listFrameCollector{}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for f := range ch {
			col.mu.Lock()
			col.frames = append(col.frames, f)
			col.mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(testTimeout):
		}
	})
	return col
}

func (c *listFrameCollector) snapshot() []Frame {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]Frame(nil), c.frames...)
}

func (c *listFrameCollector) byType(typ string) []Frame {
	var out []Frame
	for _, f := range c.snapshot() {
		if f.Type == typ {
			out = append(out, f)
		}
	}
	return out
}

func summaryFromFrame(t *testing.T, f Frame) map[string]any {
	t.Helper()
	require.Equal(t, "session_summary.updated", f.Type)
	require.Equal(t, "sync", f.Channel)
	require.NotEmpty(t, f.Payload["session_id"])
	m, ok := f.Payload["summary"].(map[string]any)
	require.True(t, ok)
	return m
}

func latestSummaryFor(t *testing.T, col *listFrameCollector, sessionID string) map[string]any {
	t.Helper()
	frames := col.byType("session_summary.updated")
	var last map[string]any
	for _, f := range frames {
		if stringVal(f.Payload["session_id"]) == sessionID {
			last = summaryFromFrame(t, f)
		}
	}
	require.NotNilf(t, last, "no session_summary.updated frame for %s", sessionID)
	return last
}

func TestSessionSummaryAggregationAndReadState(t *testing.T) {
	env := newTestEnv(t, nil)
	col := collectListFrames(t, env)
	ctx := context.Background()

	require.NoError(t, env.engine.IngestUpstreamFrame("", "", flatFrame(t, map[string]any{
		"type":   "session",
		"change": "updated",
		"session": map[string]any{
			"id": "s1", "workspace_id": "w1", "title": "Hello",
			"activity": "idle", "pending_interaction": "none",
		},
	})))
	waitFor(t, "initial session_summary.updated", func() bool {
		return len(col.byType("session_summary.updated")) >= 1
	})
	sm := latestSummaryFor(t, col, "s1")
	require.Equal(t, "s1", sm["id"])
	require.Equal(t, "w1", sm["workspace_id"])
	require.Equal(t, "Hello", sm["title"])
	require.Equal(t, "idle", sm["activity"])
	require.Equal(t, false, sm["busy"])
	require.Equal(t, "none", sm["pending_interaction"])

	baseList, err := env.engine.SyncList(ctx, adminPrincipal(), 0)
	require.NoError(t, err)
	rev0 := baseList.NextRev
	require.Greater(t, rev0, int64(0))

	// Agent running -> busy/activity turn, new list_rev + broadcast.
	env.clock.AdvanceMs(100)
	require.NoError(t, env.engine.IngestUpstreamFrame("", "", flatFrame(t, map[string]any{
		"type": "agent", "session_id": "s1", "agent_id": "main",
		"status": "running", "compacting": false,
	})))
	waitFor(t, "summary busy/turn", func() bool {
		sm := latestSummaryFor(t, col, "s1")
		return sm["busy"] == true && sm["activity"] == "turn"
	})
	afterBusy, err := env.engine.SyncList(ctx, adminPrincipal(), 0)
	require.NoError(t, err)
	require.Greater(t, afterBusy.NextRev, rev0)
	require.Equal(t, "s1", afterBusy.Changes[0].ID)
	require.Equal(t, true, afterBusy.Changes[0].Data["busy"])
	require.Equal(t, "turn", afterBusy.Changes[0].Data["activity"])
	require.Equal(t, "Hello", afterBusy.Changes[0].Data["title"])
	require.Equal(t, "w1", afterBusy.Changes[0].Data["workspace_id"])

	// Interaction pending approval -> question -> approvals ended -> questions ended.
	env.clock.AdvanceMs(100)
	require.NoError(t, env.engine.IngestUpstreamFrame("", "", flatFrame(t, map[string]any{
		"type": "interaction", "session_id": "s1", "agent_id": "main",
		"interaction_id": "i1", "kind": "approval", "status": "pending",
	})))
	waitFor(t, "approval pending count 1", func() bool {
		sm := latestSummaryFor(t, col, "s1")
		n, _ := intVal(sm["pending_approval_count"])
		return sm["pending_interaction"] == "approval" && n == 1
	})
	env.clock.AdvanceMs(100)
	require.NoError(t, env.engine.IngestUpstreamFrame("", "", flatFrame(t, map[string]any{
		"type": "interaction", "session_id": "s1", "agent_id": "main",
		"interaction_id": "i2", "kind": "question", "status": "pending",
	})))
	waitFor(t, "question pending count 1", func() bool {
		sm := latestSummaryFor(t, col, "s1")
		q, _ := intVal(sm["pending_question_count"])
		a, _ := intVal(sm["pending_approval_count"])
		return a == 1 && q == 1 && sm["pending_interaction"] == "approval"
	})
	env.clock.AdvanceMs(100)
	require.NoError(t, env.engine.IngestUpstreamFrame("", "", flatFrame(t, map[string]any{
		"type": "interaction", "session_id": "s1", "agent_id": "main",
		"interaction_id": "i1", "kind": "approval", "status": "ended", "outcome": "approved",
	})))
	waitFor(t, "approval ended", func() bool {
		sm := latestSummaryFor(t, col, "s1")
		a, _ := intVal(sm["pending_approval_count"])
		q, _ := intVal(sm["pending_question_count"])
		return a == 0 && q == 1 && sm["pending_interaction"] == "question"
	})
	env.clock.AdvanceMs(100)
	require.NoError(t, env.engine.IngestUpstreamFrame("", "", flatFrame(t, map[string]any{
		"type": "interaction", "session_id": "s1", "agent_id": "main",
		"interaction_id": "i2", "kind": "question", "status": "ended", "outcome": "answered",
	})))
	waitFor(t, "question ended", func() bool {
		sm := latestSummaryFor(t, col, "s1")
		q, _ := intVal(sm["pending_question_count"])
		return q == 0 && sm["pending_interaction"] == "none"
	})

	// Agent idle -> idle, then task.list drives background/side subagent count.
	env.clock.AdvanceMs(100)
	require.NoError(t, env.engine.IngestUpstreamFrame("", "", flatFrame(t, map[string]any{
		"type": "agent", "session_id": "s1", "agent_id": "main", "status": "idle", "compacting": false,
	})))
	waitFor(t, "agent idle", func() bool {
		sm := latestSummaryFor(t, col, "s1")
		return sm["activity"] == "idle" && sm["busy"] == false
	})
	env.clock.AdvanceMs(100)
	require.NoError(t, env.engine.IngestUpstreamFrame("", "", flatFrame(t, map[string]any{
		"type": "task.list", "session_id": "s1", "agent_id": "main",
		"tasks": []any{
			map[string]any{"task_id": "t1", "kind": "subagent", "status": "running", "child_agent_id": "sub1"},
			map[string]any{"task_id": "t2", "kind": "shell", "status": "ended"},
		},
	})))
	waitFor(t, "task.list subagent count 1 background", func() bool {
		sm := latestSummaryFor(t, col, "s1")
		n, _ := intVal(sm["running_subagent_count"])
		return n == 1 && sm["activity"] == "background"
	})
	// Subagent agent frames update the parent session and keep count stable.
	env.clock.AdvanceMs(100)
	require.NoError(t, env.engine.IngestUpstreamFrame("", "", flatFrame(t, map[string]any{
		"type": "agent", "session_id": "s1", "agent_id": "sub1", "status": "running",
	})))
	waitFor(t, "subagent frame journaled on sub1 channel", func() bool {
		ch := env.engine.getChannel("s1", "sub1")
		if ch == nil {
			return false
		}
		ch.mu.Lock()
		defer ch.mu.Unlock()
		return ch.currentSeq == 1
	})
	smSub := latestSummaryFor(t, col, "s1")
	n, _ := intVal(smSub["running_subagent_count"])
	require.Equal(t, int64(1), n)

	// Subagent ends while its task is still running -> count stays 1.
	env.clock.AdvanceMs(100)
	require.NoError(t, env.engine.IngestUpstreamFrame("", "", flatFrame(t, map[string]any{
		"type": "agent", "session_id": "s1", "agent_id": "sub1", "status": "ended",
	})))
	waitFor(t, "subagent channel seq 2", func() bool {
		ch := env.engine.getChannel("s1", "sub1")
		if ch == nil {
			return false
		}
		ch.mu.Lock()
		defer ch.mu.Unlock()
		return ch.currentSeq == 2
	})
	smSub = latestSummaryFor(t, col, "s1")
	n, _ = intVal(smSub["running_subagent_count"])
	require.Equal(t, int64(1), n)

	env.clock.AdvanceMs(100)
	require.NoError(t, env.engine.IngestUpstreamFrame("", "", flatFrame(t, map[string]any{
		"type": "task.list", "session_id": "s1", "agent_id": "main", "tasks": []any{},
	})))
	waitFor(t, "task.list cleared subagent count", func() bool {
		sm := latestSummaryFor(t, col, "s1")
		cnt, _ := intVal(sm["running_subagent_count"])
		return cnt == 0
	})

	// MarkSessionRead clears unread, bumps list_rev and emits read_state.
	beforeReadList, err := env.engine.SyncList(ctx, adminPrincipal(), 0)
	require.NoError(t, err)
	readAt := env.clock.Now().UnixMilli()
	require.NoError(t, env.engine.MarkSessionRead(ctx, "alice", "s1", readAt))
	waitFor(t, "read_state emitted", func() bool {
		return len(col.byType("read_state")) >= 1
	})
	rs := col.byType("read_state")[0]
	require.Equal(t, "s1", rs.Payload["session_id"])
	require.Equal(t, false, rs.Payload["unread"])
	require.Equal(t, readAt, int64Val(t, rs.Payload["last_read_at_ms"]))
	sm = latestSummaryFor(t, col, "s1")
	require.Equal(t, false, sm["unread"])
	unreadCount, _ := intVal(sm["unread_count"])
	require.Equal(t, int64(0), unreadCount)

	afterReadList, err := env.engine.SyncList(ctx, adminPrincipal(), 0)
	require.NoError(t, err)
	require.Greater(t, afterReadList.NextRev, beforeReadList.NextRev)

	readStates, err := env.engine.journal.ReadStatesForUser(ctx, "alice")
	require.NoError(t, err)
	require.Equal(t, readAt, readStates["s1"])

	// A later turn marks unread again; MarkSessionRead clears it.
	env.clock.AdvanceMs(5000)
	require.NoError(t, env.engine.IngestUpstreamFrame("", "", flatFrame(t, map[string]any{
		"type": "turn.started", "session_id": "s1", "agent_id": "main", "turn_id": "t2",
	})))
	waitFor(t, "turn marks unread", func() bool {
		sm := latestSummaryFor(t, col, "s1")
		return sm["unread"] == true && sm["activity"] == "turn"
	})
	env.clock.AdvanceMs(5000)
	require.NoError(t, env.engine.MarkSessionRead(ctx, "alice", "s1", env.clock.Now().UnixMilli()))
	waitFor(t, "unread cleared again", func() bool {
		sm := latestSummaryFor(t, col, "s1")
		return sm["unread"] == false
	})
}

func TestUpsertAndRemoveSessionSummary(t *testing.T) {
	env := newTestEnv(t, nil)
	col := collectListFrames(t, env)
	ctx := context.Background()

	require.NoError(t, env.engine.UpsertSessionSummary(ctx, map[string]any{
		"id":                     "s-manual",
		"workspace_id":           "w1",
		"title":                  "Manual",
		"activity":               "background",
		"busy":                   true,
		"pending_approval_count": 2,
		"pending_interaction":    "approval",
		"unread":                 true,
	}))
	waitFor(t, "manual summary broadcast", func() bool {
		return len(col.byType("session_summary.updated")) == 1
	})
	sm := summaryFromFrame(t, col.byType("session_summary.updated")[0])
	require.Equal(t, "s-manual", sm["id"])
	require.Equal(t, "Manual", sm["title"])
	require.Equal(t, "background", sm["activity"])
	require.Equal(t, true, sm["busy"])
	require.Equal(t, true, sm["unread"])
	require.Equal(t, "approval", sm["pending_interaction"])

	full, err := env.engine.SyncList(ctx, adminPrincipal(), 0)
	require.NoError(t, err)
	require.Len(t, full.Changes, 1)
	require.Equal(t, "s-manual", full.Changes[0].ID)
	require.Equal(t, "Manual", full.Changes[0].Data["title"])
	revBeforeDelete := full.NextRev

	require.NoError(t, env.engine.RemoveSessionSummary(ctx, "s-manual"))
	inc, err := env.engine.SyncList(ctx, adminPrincipal(), revBeforeDelete)
	require.NoError(t, err)
	require.Len(t, inc.Changes, 1)
	require.Equal(t, "session", inc.Changes[0].Entity)
	require.Equal(t, "delete", inc.Changes[0].Op)
	require.Equal(t, "s-manual", inc.Changes[0].ID)
	require.True(t, inc.Changes[0].Tombstone)

	after, err := env.engine.SyncList(ctx, adminPrincipal(), 0)
	require.NoError(t, err)
	require.Len(t, after.Changes, 0)
}
