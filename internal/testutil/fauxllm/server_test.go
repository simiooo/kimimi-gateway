package fauxllm

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestFauxLLMChatCompletionStreamAndNonStream(t *testing.T) {
	s := NewServer()
	defer s.Close()

	post := func(body string) *http.Response {
		resp, err := http.Post(s.BaseURL()+"/chat/completions", "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatalf("post: %v", err)
		}
		return resp
	}

	// Non-stream tool call
	resp := post(`{"model":"faux-test-model","stream":false,"messages":[{"role":"user","content":"FAUX_TOOL: echo hi"}]}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d", resp.StatusCode)
	}
	var body map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&body)
	resp.Body.Close()
	choices := body["choices"].([]any)
	msg := choices[0].(map[string]any)["message"].(map[string]any)
	tcs := msg["tool_calls"].([]any)
	if len(tcs) != 1 || tcs[0].(map[string]any)["function"].(map[string]any)["name"] != "Bash" {
		t.Fatalf("expected Bash tool call, got %v", tcs)
	}

	// Stream thinking + content
	resp2 := post(`{"model":"faux-test-model","stream":true,"messages":[{"role":"user","content":"你好 FAUX_THINK"}]}`)
	sc := bufio.NewScanner(resp2.Body)
	sawDone := false
	sawReasoning := false
	var text strings.Builder
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		payload := strings.TrimPrefix(line, "data: ")
		if payload == "[DONE]" {
			sawDone = true
			break
		}
		var c map[string]any
		_ = json.Unmarshal([]byte(payload), &c)
		delta := c["choices"].([]any)[0].(map[string]any)["delta"].(map[string]any)
		if rc, ok := delta["reasoning_content"].(string); ok && rc != "" {
			sawReasoning = true
		}
		if cc, ok := delta["content"].(string); ok {
			text.WriteString(cc)
		}
	}
	resp2.Body.Close()
	if !sawDone || !sawReasoning || !strings.Contains(text.String(), "FAUX_REPLY:你好 FAUX_THINK") {
		t.Fatalf("unexpected stream: done=%v think=%v text=%q", sawDone, sawReasoning, text.String())
	}

	// Cancellation aborts slow stream early
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "POST", s.BaseURL()+"/chat/completions", bytes.NewBufferString(`{"stream":true,"messages":[{"role":"user","content":"FAUX_SLOW"}]}`))
	r, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("start slow stream: %v", err)
	}
	defer r.Body.Close()
	sc2 := bufio.NewScanner(r.Body)
	chunks := 0
	for sc2.Scan() {
		if strings.HasPrefix(sc2.Text(), "data: {") {
			chunks++
		}
	}
	if chunks >= 80 {
		t.Fatalf("expected stream to abort on context cancellation before all 80 chunks, got %d", chunks)
	}
}
