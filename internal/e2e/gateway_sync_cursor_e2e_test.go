package e2e

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"
)

func TestGatewaySyncCursorRecoveryE2E(t *testing.T) {
	requireKIME2E(t)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	env := startGatewayEnv(t, ctx)
	wsID := env.createUpstreamWorkspace("sync-cursor-e2e")
	sid := env.createGatewaySession(wsID, "draft_sync_0001", "sync cursor e2e")

	// Client A subscribes without a cursor to establish the baseline.
	a := env.dialWS(env.adminToken, "A")
	a.send(wsOut{
		Type: "sub.sync", Channel: "sync", RequestID: "sub-A-1",
		Payload: map[string]any{"session_id": sid, "agent_id": "main"},
	})
	readyA := env.mustWaitFrame(a, 15*time.Second, "A sync.ready", func(f wsFrame) bool { return f.Type == "sync.ready" })
	rp := readyA.payloadMap()
	cursorA, _ := rp["cursor"].(string)
	if cursorA == "" {
		t.Fatalf("A sync.ready missing cursor: %s", readyA.summary())
	}
	if mode, _ := rp["mode"].(string); mode != "snapshot" {
		t.Fatalf("A initial handshake mode = %q, want snapshot (%s)", mode, readyA.summary())
	}
	seqA := int64(rp["current_seq"].(float64))
	t.Logf("A initial handshake: cursor=%s current_seq=%d epoch=%v", cursorA, seqA, rp["epoch"])

	snapA := env.mustWaitFrame(a, 15*time.Second, "A sync.snapshot", func(f wsFrame) bool {
		return f.Type == "sync.snapshot" || f.Type == "sync.catchup"
	})
	if snapA.Type != "sync.snapshot" {
		t.Fatalf("A initial handshake expected sync.snapshot, got %s", snapA.summary())
	}
	if bs, ok := snapA.payloadMap()["base_seq"].(float64); ok && int64(bs) != seqA {
		t.Fatalf("snapshot base_seq=%d != ready current_seq=%d", int64(bs), seqA)
	}

	// Hard-disconnect TCP.
	a.closeNow()

	// Trigger a normal prompt while A is offline and wait until it finishes.
	env.commitPrompt(sid, "SyncPrompt0001", "sync-during-disconnect", "")
	env.waitFauxRequests(1, 15*time.Second)
	env.waitTurnCountDone(sid, 1, 20*time.Second)

	// Wait until the gateway sync ingest pipeline persisted the resulting events.
	pollUntil(t, 15*time.Second, 50*time.Millisecond, "sync journal to advance past disconnect baseline", func() bool {
		return env.syncChannelSeq(sid, "main") > seqA
	})

	// Client B reconnects with the saved cursor and must receive a delta catchup.
	b := env.dialWS(env.adminToken, "B")
	b.send(wsOut{
		Type: "sub.sync", Channel: "sync", RequestID: "sub-B-1",
		Payload: map[string]any{"session_id": sid, "agent_id": "main", "cursor": cursorA},
	})
	readyB := env.mustWaitFrame(b, 15*time.Second, "B sync.ready", func(f wsFrame) bool { return f.Type == "sync.ready" })
	rb := readyB.payloadMap()
	if mode, _ := rb["mode"].(string); mode != "delta" {
		t.Fatalf("B reconnect handshake mode = %q, want delta (%s)", mode, readyB.summary())
	}
	cursorB, _ := rb["cursor"].(string)
	seqB := int64(rb["current_seq"].(float64))
	if seqB <= seqA {
		t.Fatalf("B reconnect current_seq=%d did not advance past baseline %d", seqB, seqA)
	}
	if cursorB == "" || cursorB == cursorA {
		t.Fatalf("B reconnect cursor did not advance: old=%q new=%q", cursorA, cursorB)
	}
	t.Logf("B reconnect handshake: cursor=%s current_seq=%d (baseline %d)", cursorB, seqB, seqA)

	catchup := env.mustWaitFrame(b, 15*time.Second, "B sync.catchup", func(f wsFrame) bool { return f.Type == "sync.catchup" })
	cp := catchup.payloadMap()
	rawEvents, ok := cp["events"].([]any)
	if !ok {
		t.Fatalf("sync.catchup events missing/not array: %s", catchup.summary())
	}
	if len(rawEvents) == 0 {
		t.Fatalf("sync.catchup returned zero events after disconnect prompt (baseline=%d head=%d)", seqA, seqB)
	}
	wantCount := int(seqB - seqA)
	if len(rawEvents) != wantCount {
		t.Fatalf("sync.catchup events count = %d, want %d (contiguous seq %d..%d)", len(rawEvents), wantCount, seqA+1, seqB)
	}
	var eventTypes []string
	sawPromptText := false
	for i, raw := range rawEvents {
		ev, ok := raw.(map[string]any)
		if !ok {
			t.Fatalf("catchup event[%d] not object: %#v", i, raw)
		}
		seq := int64(ev["seq"].(float64))
		wantSeq := seqA + 1 + int64(i)
		if seq != wantSeq {
			t.Fatalf("catchup event[%d] seq=%d, want %d (no gaps allowed)", i, seq, wantSeq)
		}
		if cur, _ := ev["cursor"].(string); cur == "" {
			t.Fatalf("catchup event[%d] missing cursor", i)
		}
		eType, _ := ev["type"].(string)
		if eType == "" {
			t.Fatalf("catchup event[%d] missing type", i)
		}
		eventTypes = append(eventTypes, eType)
		payload, _ := ev["payload"].(map[string]any)
		if payload == nil || payload["type"] == nil {
			t.Fatalf("catchup event[%d] missing upstream payload frame: %#v", i, ev)
		}
		pb, _ := json.Marshal(payload)
		if containsAny(string(pb), "sync-during-disconnect", "FAUX_REPLY:") {
			sawPromptText = true
		}
	}
	if !sawPromptText {
		// User prompt text may still travel as an upstream input echo; the
		// assistant reply delta definitely carries FAUX_REPLY:. Require at least
		// one of the catchup events to reflect this turn.
		t.Logf("catchup event types: %v", eventTypes)
		t.Fatalf("sync.catchup did not replay any event containing the disconnected prompt/reply; types=%v", eventTypes)
	}
	t.Logf("sync.catchup replayed %d events: %v", len(rawEvents), eventTypes)

	// The connection is live after catchup: a new prompt must stream realtime ev
	// frames with contiguous channel_seq starting at seqB+1.
	env.commitPrompt(sid, "SyncPrompt0002", "sync-live-after-catchup", "")
	ev := env.mustWaitFrame(b, 20*time.Second, "B live ev", func(f wsFrame) bool {
		if f.Type != "ev" {
			return false
		}
		p := f.payloadMap()
		sidp, _ := p["session_id"].(string)
		return sidp == sid
	})
	evp := ev.payloadMap()
	channelSeq := int64(evp["channel_seq"].(float64))
	if channelSeq != seqB+1 {
		t.Fatalf("first live ev channel_seq=%d, want %d (contiguous with catchup head)", channelSeq, seqB+1)
	}
	if lc, _ := evp["last_cursor"].(string); lc == "" || lc == cursorB {
		t.Fatalf("live ev last_cursor did not advance: %q (ready cursor %q)", lc, cursorB)
	}
	if _, ok := evp["payload"].(map[string]any); !ok {
		t.Fatalf("live ev missing nested upstream payload: %s", ev.summary())
	}
	t.Logf("live ev after catchup: channel_seq=%d last_cursor=%v", channelSeq, evp["last_cursor"])

	env.waitFauxRequests(2, 15*time.Second)
	env.waitTurnCountDone(sid, 2, 20*time.Second)

	// No duplicate prompt submission: each unique prompt appears exactly once in
	// the model-visible user message history of the latest LLM request.
	lastUsers := env.h.Faux.LastRequestUserPrompts()
	for _, needle := range []string{"sync-during-disconnect", "sync-live-after-catchup"} {
		count := 0
		for _, m := range lastUsers {
			if containsAny(m, needle) {
				count++
			}
		}
		if count != 1 {
			t.Fatalf("prompt %q appears %d times in latest model user history, want exactly 1; history=%v", needle, count, lastUsers)
		}
	}
	all := env.h.Faux.AllUserPrompts()
	for _, needle := range []string{"sync-during-disconnect", "sync-live-after-catchup"} {
		found := false
		for _, m := range all {
			if containsAny(m, needle) {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("prompt %q not found in all faux user messages: %v", needle, all)
		}
	}
	if env.h.Faux.TotalUserMessages() == 0 {
		t.Fatal("faux TotalUserMessages() = 0")
	}

	// Verify session still accessible and pong works on the reconnected socket.
	b.send(wsOut{Type: "ping", Channel: "system", RequestID: "ping-B-1", Payload: map[string]any{"ts_ms": 42}})
	env.mustWaitFrame(b, 8*time.Second, "B pong", func(f wsFrame) bool { return f.Type == "pong" && f.RequestID == "ping-B-1" })

	st, raw, _ := env.do(http.MethodGet, "/api/v1/sessions/"+sid, env.adminToken, nil, nil)
	if st != http.StatusOK {
		t.Fatalf("get session after sync recovery: status=%d body=%s", st, raw)
	}

	env.close()
}
