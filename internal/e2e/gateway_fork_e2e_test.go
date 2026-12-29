package e2e

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"testing"
	"time"
)

func TestGatewayForkThreeModesE2E(t *testing.T) {
	requireKIME2E(t)
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()

	env := startGatewayEnv(t, ctx)
	wsID := env.createUpstreamWorkspace("fork-e2e")
	sid := env.createGatewaySession(wsID, "draft_fork_0001", "fork source e2e")

	// Produce two real turns.
	env.commitPrompt(sid, "ForkPrompt0001", "fork-turn-one", "")
	env.waitFauxRequests(1, 15*time.Second)
	env.waitTurnCountDone(sid, 1, 20*time.Second)

	env.commitPrompt(sid, "ForkPrompt0002", "fork-turn-two", "")
	env.waitFauxRequests(2, 15*time.Second)
	turns := env.waitTurnCountDone(sid, 2, 20*time.Second)
	if len(turns) < 2 {
		t.Fatalf("expected >=2 turns, got %d: %v", len(turns), turns)
	}
	var agentTurnIDs []string
	for _, tn := range turns {
		kind, _ := tn["kind"].(string)
		tid, _ := tn["turn_id"].(string)
		if tid != "" && (kind == "" || kind == "agent") {
			agentTurnIDs = append(agentTurnIDs, tid)
		}
	}
	if len(agentTurnIDs) < 2 {
		t.Fatalf("expected >=2 agent turn ids, got %v (turns=%v)", agentTurnIDs, turns)
	}
	firstTurnID := agentTurnIDs[0]
	secondTurnID := agentTurnIDs[len(agentTurnIDs)-1]
	t.Logf("source turns=%v first=%s second=%s", agentTurnIDs, firstTurnID, secondTurnID)

	// No duplicate prompt submission across the two turns.
	lastUsers := env.h.Faux.LastRequestUserPrompts()
	for _, needle := range []string{"fork-turn-one", "fork-turn-two"} {
		count := 0
		for _, m := range lastUsers {
			if containsAny(m, needle) {
				count++
			}
		}
		if count != 1 {
			t.Fatalf("prompt %q appears %d times in latest model user history, want 1; history=%v", needle, count, lastUsers)
		}
	}

	forkUntilDone := func(key string, body map[string]any) (string, map[string]any) {
		t.Helper()
		headers := map[string]string{"Idempotency-Key": key}
		deadline := time.Now().Add(25 * time.Second)
		acceptedCount := 0
		var lastStatus int
		var lastRaw []byte
		for {
			st, raw, resp := env.do(http.MethodPost, "/api/v1/sessions/"+sid+":fork", env.adminToken, headers, body)
			lastStatus, lastRaw = st, raw
			if st != http.StatusOK && st != http.StatusAccepted {
				t.Fatalf("fork %s: status=%d body=%s\nlogs:\n%s", key, st, raw, env.h.Logs())
			}
			if st == http.StatusAccepted {
				acceptedCount++
			}
			if st == http.StatusOK {
				nid, _ := resp.Data["new_session_id"].(string)
				if nid == "" {
					t.Fatalf("fork %s 200 response missing new_session_id: %s", key, raw)
				}
				if state, _ := resp.Data["state"].(string); state != "" && state != "completed" {
					t.Fatalf("fork %s 200 state=%q: %s", key, state, raw)
				}
				t.Logf("fork %s completed after %d accepted polls: %s", key, acceptedCount, describeForkData(resp.Data))
				return nid, resp.Data
			}
			if time.Now().After(deadline) {
				t.Fatalf("fork %s timed out (status=%d body=%s)\nlogs:\n%s", key, lastStatus, lastRaw, env.h.Logs())
			}
			time.Sleep(50 * time.Millisecond)
		}
	}

	upstreamSessionCount := func() int {
		t.Helper()
		raw, err := env.h.DoJSON(ctx, http.MethodGet, "/sessions?workspace_id="+url.QueryEscape(wsID)+"&archived=all&page_size=100", nil)
		if err != nil {
			t.Fatalf("list upstream sessions: %v", err)
		}
		var page struct {
			Items []map[string]any `json:"items"`
		}
		if err := json.Unmarshal(raw, &page); err != nil {
			t.Fatalf("decode upstream sessions: %v raw=%s", err, string(raw))
		}
		return len(page.Items)
	}

	assertGatewaySession := func(newID, wantMode string, data map[string]any) {
		t.Helper()
		if newID == "" || newID == sid {
			t.Fatalf("fork new_session_id=%q must differ from source %q", newID, sid)
		}
		if mode, _ := data["mode"].(string); mode != "" && mode != wantMode {
			t.Fatalf("fork mode in response = %q, want %q", mode, wantMode)
		}
		st, raw, resp := env.do(http.MethodGet, "/api/v1/sessions/"+newID, env.adminToken, nil, nil)
		if st != http.StatusOK || resp.Code != 0 {
			t.Fatalf("GET forked session %s: status=%d body=%s", newID, st, raw)
		}
		upRaw, err := env.h.DoJSON(ctx, http.MethodGet, "/sessions/"+newID, nil)
		if err != nil {
			t.Fatalf("upstream GET forked session %s: %v", newID, err)
		}
		var upSess struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(upRaw, &upSess); err != nil || upSess.ID != newID {
			t.Fatalf("upstream forked session id mismatch: err=%v raw=%s", err, string(upRaw))
		}
	}

	// 1) clone
	cloneID, cloneData := forkUntilDone("fork-clone-key-1", map[string]any{"mode": "clone", "title": "fork-clone"})
	assertGatewaySession(cloneID, "clone", cloneData)
	if forkedFrom, _ := cloneData["forked_from_turn_id"].(string); forkedFrom != "" {
		t.Fatalf("clone must not set forked_from_turn_id, got %q", forkedFrom)
	}
	cloneAgain, _ := forkUntilDone("fork-clone-key-1", map[string]any{"mode": "clone", "title": "fork-clone"})
	if cloneAgain != cloneID {
		t.Fatalf("clone idempotent replay returned %q, want %q", cloneAgain, cloneID)
	}

	// 2) fork_after
	afterBody := map[string]any{"mode": "fork_after", "turn_id": firstTurnID, "title": "fork-after"}
	afterID, afterData := forkUntilDone("fork-after-key-1", afterBody)
	assertGatewaySession(afterID, "fork_after", afterData)
	if forkedFrom, _ := afterData["forked_from_turn_id"].(string); forkedFrom != firstTurnID {
		t.Fatalf("fork_after forked_from_turn_id=%q, want %q", forkedFrom, firstTurnID)
	}
	afterAgain, _ := forkUntilDone("fork-after-key-1", afterBody)
	if afterAgain != afterID {
		t.Fatalf("fork_after idempotent replay returned %q, want %q", afterAgain, afterID)
	}

	// 3) fork_to_edit
	editBody := map[string]any{"mode": "fork_to_edit", "turn_id": secondTurnID, "title": "fork-to-edit"}
	editID, editData := forkUntilDone("fork-to-edit-key-1", editBody)
	assertGatewaySession(editID, "fork_to_edit", editData)
	if forkedFrom, _ := editData["forked_from_turn_id"].(string); forkedFrom != secondTurnID {
		t.Fatalf("fork_to_edit forked_from_turn_id=%q, want %q", forkedFrom, secondTurnID)
	}
	editAgain, _ := forkUntilDone("fork-to-edit-key-1", editBody)
	if editAgain != editID {
		t.Fatalf("fork_to_edit idempotent replay returned %q, want %q", editAgain, editID)
	}

	// All forks plus the source must exist exactly once upstream (4 total).
	if got := upstreamSessionCount(); got != 4 {
		t.Fatalf("upstream session count for workspace = %d, want 4 (source + 3 forks, idempotent replays must not create extras)", got)
	}

	env.close()
}

func describeForkData(d map[string]any) string {
	keys := []string{"state", "mode", "new_session_id", "forked_from_turn_id", "trimmed", "job_id"}
	out := map[string]any{}
	for _, k := range keys {
		if v, ok := d[k]; ok {
			out[k] = v
		}
	}
	b, _ := json.Marshal(out)
	return string(b)
}
