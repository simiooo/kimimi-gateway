package e2e

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"
)

func TestGatewayStopAndQueueE2E(t *testing.T) {
	requireKIME2E(t)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	env := startGatewayEnv(t, ctx)
	wsID := env.createUpstreamWorkspace("stop-queue-e2e")
	sid := env.createGatewaySession(wsID, "draft_stop_0001", "stop queue e2e")

	waitActiveRunning := func(timeout time.Duration) map[string]any {
		t.Helper()
		var active map[string]any
		pollUntil(t, timeout, 25*time.Millisecond, "upstream active prompt running", func() bool {
			a, _ := env.upstreamPrompts(sid)
			if a == nil {
				return false
			}
			status, _ := a["status"].(string)
			active = a
			return status == "running"
		})
		return active
	}

	// --- Part 1: :stop cancels an active slow stream ---
	env.commitPrompt(sid, "StopSlow0001", "FAUX_SLOW stop-me", "")
	env.waitFauxRequests(1, 15*time.Second)
	active := waitActiveRunning(10 * time.Second)
	t.Logf("active slow prompt before stop: prompt_id=%v status=%v", active["prompt_id"], active["status"])

	stopStart := time.Now()
	st, raw, resp := env.do(http.MethodPost, "/api/v1/sessions/"+sid+":stop", env.adminToken,
		map[string]string{"Idempotency-Key": "stop-active-1"},
		map[string]any{"scope": "active", "include_background": true})
	if st != http.StatusOK || resp.Code != 0 {
		t.Fatalf(":stop active: status=%d code=%d body=%s\nlogs:\n%s", st, resp.Code, raw, env.h.Logs())
	}
	if cancelled, _ := resp.Data["cancelled"].(bool); !cancelled {
		t.Fatalf(":stop active data.cancelled=%v, want true; body=%s", resp.Data["cancelled"], raw)
	}
	t.Logf(":stop active response: %s", raw)

	// Upstream active prompt must disappear and session must return to idle.
	var activity string
	idleDeadline := time.Now().Add(5 * time.Second)
	for {
		a, _ := env.upstreamPrompts(sid)
		sessRaw, err := env.h.DoJSON(ctx, http.MethodGet, "/sessions/"+sid, nil)
		if err == nil {
			var sess struct {
				Activity string `json:"activity"`
			}
			if json.Unmarshal(sessRaw, &sess) == nil {
				activity = sess.Activity
			}
		}
		if a == nil && (activity == "" || activity == "idle") {
			break
		}
		if time.Now().After(idleDeadline) {
			t.Fatalf("session did not become idle within 5s after :stop: active=%v activity=%q\nlogs:\n%s", a, activity, env.h.Logs())
		}
		time.Sleep(25 * time.Millisecond)
	}
	stopElapsed := time.Since(stopStart)
	t.Logf("session idle after :stop in %v (activity=%s)", stopElapsed, activity)
	if stopElapsed > 4*time.Second {
		t.Fatalf(":stop took %v to reach idle, slow stream was likely not cancelled promptly", stopElapsed)
	}

	turns := env.waitTurnCountDone(sid, 1, 10*time.Second)
	lastTurnJSON, _ := json.Marshal(turns[len(turns)-1])
	if containsAny(string(lastTurnJSON), "chunk-80") {
		t.Fatalf("slow stream ran to completion (chunk-80 present) despite :stop: %s", string(lastTurnJSON))
	}
	t.Logf("cancelled turn summary (len=%d, contains chunk-80=false): %.200s", len(lastTurnJSON), string(lastTurnJSON))

	// --- Part 2: queue both prompt items, reorder, abort one ---
	beforeFaux := env.h.Faux.RequestCount()
	env.commitPrompt(sid, "QueueBase0001", "FAUX_SLOW queue-base", "")
	env.waitFauxRequests(beforeFaux+1, 15*time.Second)
	baseActive := waitActiveRunning(10 * time.Second)
	t.Logf("queue base active: prompt_id=%v", baseActive["prompt_id"])

	env.commitPrompt(sid, "QueueItemA0001", "queue-item-A", "queue")
	env.commitPrompt(sid, "QueueItemB0001", "queue-item-B", "queue")

	queueIDs := func() []string {
		_, queued := env.upstreamPrompts(sid)
		ids := make([]string, 0, len(queued))
		for _, q := range queued {
			if pid, _ := q["prompt_id"].(string); pid != "" {
				ids = append(ids, pid)
			}
		}
		return ids
	}
	pollUntil(t, 10*time.Second, 50*time.Millisecond, "upstream queue contains A and B", func() bool {
		ids := queueIDs()
		hasA, hasB := false, false
		for _, id := range ids {
			if id == "QueueItemA0001" {
				hasA = true
			}
			if id == "QueueItemB0001" {
				hasB = true
			}
		}
		return hasA && hasB
	})
	initialQueue := queueIDs()
	t.Logf("upstream queued prompts before reorder: %v", initialQueue)
	_, queuedRaw := env.upstreamPrompts(sid)
	_ = queuedRaw

	// Reorder to [B, A] via Gateway queue:order.
	orderBody := map[string]any{
		"mode":               "reorder",
		"ordered_prompt_ids": []string{"QueueItemB0001", "QueueItemA0001"},
		"base_queue_rev":     0,
	}
	st, raw, resp = env.do(http.MethodPost, "/api/v1/sessions/"+sid+"/agents/main/queue:order", env.adminToken,
		map[string]string{"Idempotency-Key": "queue-order-1"}, orderBody)
	if st != http.StatusOK || resp.Code != 0 {
		t.Fatalf("queue:order: status=%d code=%d body=%s\nlogs:\n%s", st, resp.Code, raw, env.h.Logs())
	}
	applied, _ := resp.Data["applied"].(bool)
	if !applied {
		reason, _ := resp.Data["reason"].(string)
		t.Fatalf("queue:order applied=false reason=%q body=%s (upstream queue=%v)", reason, raw, initialQueue)
	}
	snapOrder := snapshotQueuePromptIDs(resp.Data)
	t.Logf("queue:order applied=true moved_count=%v queue=%v", resp.Data["moved_count"], snapOrder)
	if len(snapOrder) < 2 || snapOrder[0] != "QueueItemB0001" || snapOrder[1] != "QueueItemA0001" {
		t.Fatalf("queue:order snapshot order = %v, want [QueueItemB0001 QueueItemA0001]", snapOrder)
	}

	var finalOrder []string
	pollUntil(t, 5*time.Second, 50*time.Millisecond, "upstream queue reordered to [B, A]", func() bool {
		finalOrder = queueIDs()
		return len(finalOrder) >= 2 && finalOrder[0] == "QueueItemB0001" && finalOrder[1] == "QueueItemA0001"
	})
	t.Logf("upstream queued prompts after reorder: %v", finalOrder)

	// Abort queued prompt A (the second entry) through Gateway.
	st, raw, resp = env.do(http.MethodPost, "/api/v1/sessions/"+sid+"/agents/main/queue/QueueItemA0001:abort", env.adminToken,
		map[string]string{"Idempotency-Key": "queue-abort-1"}, map[string]any{})
	if st != http.StatusOK || resp.Code != 0 {
		t.Fatalf("queue abort A: status=%d code=%d body=%s\nlogs:\n%s", st, resp.Code, raw, env.h.Logs())
	}
	if aborted, ok := resp.Data["aborted"].(bool); ok && !aborted {
		t.Fatalf("queue abort A returned aborted=false: %s", raw)
	}
	pollUntil(t, 5*time.Second, 50*time.Millisecond, "queue no longer contains A", func() bool {
		for _, id := range queueIDs() {
			if id == "QueueItemA0001" {
				return false
			}
		}
		return true
	})
	afterAbort := queueIDs()
	t.Logf("upstream queued prompts after aborting A: %v", afterAbort)
	for _, id := range afterAbort {
		if id == "QueueItemA0001" {
			t.Fatalf("aborted prompt A still present in upstream queue: %v", afterAbort)
		}
	}

	// Cleanup all pending including the active slow turn.
	st, raw, resp = env.do(http.MethodPost, "/api/v1/sessions/"+sid+":stop", env.adminToken,
		map[string]string{"Idempotency-Key": "stop-all-1"},
		map[string]any{"scope": "all_pending", "include_background": true})
	if st != http.StatusOK || resp.Code != 0 {
		t.Fatalf(":stop all_pending: status=%d code=%d body=%s", st, resp.Code, raw)
	}
	pollUntil(t, 5*time.Second, 25*time.Millisecond, "session clean after stop all_pending", func() bool {
		a, queued := env.upstreamPrompts(sid)
		return a == nil && len(queued) == 0
	})

	env.close()
}

func snapshotQueuePromptIDs(data map[string]any) []string {
	q, _ := data["queue"].(map[string]any)
	if q == nil {
		return nil
	}
	inputs, _ := q["inputs"].([]any)
	out := make([]string, 0, len(inputs))
	for _, raw := range inputs {
		m, _ := raw.(map[string]any)
		if m == nil {
			continue
		}
		if pid, _ := m["prompt_id"].(string); pid != "" {
			out = append(out, pid)
		}
	}
	return out
}
