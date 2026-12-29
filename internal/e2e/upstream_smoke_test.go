package e2e

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/simiooo/kimimi-gateway/internal/testutil/kapharness"
	"github.com/simiooo/kimimi-gateway/internal/upstream"
)

func TestUpstreamSmokeAgainstRealKapServer(t *testing.T) {
	if os.Getenv("KIMI_E2E") != "1" {
		t.Skip("set KIMI_E2E=1 to run real kap-server E2E")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	h, err := kapharness.Start(ctx, kapharness.Options{})
	if err != nil {
		t.Fatalf("start kap-server harness: %v", err)
	}
	t.Cleanup(func() { _ = h.Close() })

	wsRaw, err := h.DoJSON(ctx, "POST", "/workspaces", map[string]any{
		"root": h.Workspace,
		"name": "e2e-smoke",
	})
	if err != nil {
		t.Fatalf("create workspace: %v\n%s", err, h.Logs())
	}
	var ws struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(wsRaw, &ws); err != nil || ws.ID == "" {
		t.Fatalf("decode workspace id: %v raw=%s", err, string(wsRaw))
	}

	sessRaw, err := h.DoJSON(ctx, "POST", "/sessions", map[string]any{
		"workspace_id": ws.ID,
		"title":        "smoke session",
	})
	if err != nil {
		t.Fatalf("create session: %v", err)
	}
	var sess struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(sessRaw, &sess); err != nil || sess.ID == "" {
		t.Fatalf("decode session id: %v raw=%s", err, string(sessRaw))
	}

	pool, err := upstream.NewPool(upstream.Config{
		BaseURL:       h.BaseURL,
		TokenProvider: h.Tokens,
		Shards:        2,
	})
	if err != nil {
		t.Fatalf("new upstream pool: %v", err)
	}
	defer pool.Close()

	var mu sync.Mutex
	var frames [][]byte
	pool.OnShardEvent(func(shard int, frame []byte) {
		mu.Lock()
		if len(frames) < 2000 {
			cp := append([]byte(nil), frame...)
			frames = append(frames, cp)
		}
		mu.Unlock()
	})
	poolCtx, poolCancel := context.WithCancel(context.Background())
	defer poolCancel()
	if err := pool.Start(poolCtx); err != nil {
		t.Fatalf("start pool: %v", err)
	}

	if err := pool.SubscribeDownstream(sess.ID, []string{"main"}, "smoke-client"); err != nil {
		t.Fatalf("subscribe downstream: %v\n%s", err, h.Logs())
	}

	promptID := "smoke_prompt_001"
	body := `{"content":[{"type":"text","text":"hello-faux-1"}]}`
	putCtx, putCancel := context.WithTimeout(ctx, 20*time.Second)
	defer putCancel()
	resp, err := h.Client.PutPrompt(putCtx, sess.ID, promptID, []byte(body))
	if err != nil {
		t.Fatalf("put prompt: %v", err)
	}
	if resp.Code != 0 {
		t.Fatalf("put prompt code=%d msg=%s raw=%s", resp.Code, resp.Msg, string(resp.RawBody))
	}

	deadline := time.Now().Add(15 * time.Second)
	sawReply := false
	var acc strings.Builder
	for time.Now().Before(deadline) {
		mu.Lock()
		var sb strings.Builder
		for _, f := range frames {
			var m map[string]any
			if json.Unmarshal(f, &m) == nil {
				if m["type"] == "item.delta" {
					if d, ok := m["delta"].(string); ok {
						sb.WriteString(d)
					}
				}
				if m["type"] == "item.ended" {
					b, _ := json.Marshal(m["item"])
					sb.Write(b)
				}
			}
		}
		acc.Reset()
		acc.WriteString(sb.String())
		sawReply = strings.Contains(acc.String(), "FAUX_REPLY:") && strings.Contains(acc.String(), "hello-faux-1")
		mu.Unlock()
		if sawReply {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !sawReply {
		mu.Lock()
		n := len(frames)
		var sample []string
		start := n - 20
		if start < 0 {
			start = 0
		}
		for i := start; i < n; i++ {
			sample = append(sample, string(frames[i]))
		}
		mu.Unlock()
		t.Fatalf("no reply: acc=%q users=%q calls=%d frames=%d\nlast frames:\n%s\nlogs:\n%s",
			acc.String(), h.Faux.LastUserPrompts(), h.Faux.RequestCount(), n, strings.Join(sample, "\n"), h.Logs())
	}
	if got := h.Faux.RequestCount(); got != 1 {
		t.Logf("note: faux request count = %d (includes any auxiliary calls)", got)
	}

	// Cancel a slow turn.
	slowPID := "smoke_prompt_slow"
	_, err = h.Client.PutPrompt(ctx, sess.ID, slowPID, []byte(`{"content":[{"type":"text","text":"FAUX_SLOW cancel-me"}]}`))
	if err != nil {
		t.Fatalf("put slow prompt: %v", err)
	}
	time.Sleep(500 * time.Millisecond)
	cResp, err := h.Client.Do(ctx, "POST", "/sessions/"+sess.ID+":cancel", []byte(`{"include_background":true}`), nil)
	if err != nil || cResp.Code != 0 {
		t.Fatalf("cancel slow turn failed: err=%v resp=%+v", err, cResp)
	}
}
