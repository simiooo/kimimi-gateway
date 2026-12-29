// Package fauxllm provides a local OpenAI-compatible Chat Completions server
// for deterministic E2E tests. It never calls any external LLM service.
package fauxllm

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type Server struct {
	mu           sync.Mutex
	httpServer   *httptest.Server
	calls        atomic.Int64
	lastUsers    []string
	allUsers     []string
	lastReqUsers [][]string
}

func NewServer() *Server {
	s := &Server{}
	mux := http.NewServeMux()
	mux.HandleFunc("/", s.handle)
	s.httpServer = httptest.NewServer(mux)
	return s
}

func (s *Server) URL() string     { return s.httpServer.URL }
func (s *Server) BaseURL() string { return s.httpServer.URL + "/v1" }
func (s *Server) Close()          { s.httpServer.Close() }

func (s *Server) RequestCount() int64 { return s.calls.Load() }

func (s *Server) LastUserPrompts() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.lastUsers...)
}

// AllUserPrompts returns every user message content seen across all chat
// completion requests so far, in request order. Unlike LastUserPrompts (which
// only keeps the final user message of each request), this includes earlier
// conversation history user messages too.
func (s *Server) AllUserPrompts() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.allUsers...)
}

// TotalUserMessages returns the total number of user messages seen across all
// chat completion requests so far.
func (s *Server) TotalUserMessages() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.allUsers)
}

// LastRequestUserPrompts returns all user message contents from the most
// recent chat completion request, in message order.
func (s *Server) LastRequestUserPrompts() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.lastReqUsers) == 0 {
		return nil
	}
	return append([]string(nil), s.lastReqUsers[len(s.lastReqUsers)-1]...)
}

func (s *Server) Reset() {
	s.mu.Lock()
	s.lastUsers = nil
	s.allUsers = nil
	s.lastReqUsers = nil
	s.mu.Unlock()
}

type chatMessage struct {
	Role    string `json:"role"`
	Content any    `json:"content"`
}

func textContent(c any) string {
	switch v := c.(type) {
	case string:
		return v
	case []any:
		var b strings.Builder
		for _, p := range v {
			if m, ok := p.(map[string]any); ok {
				if t, ok := m["text"].(string); ok {
					b.WriteString(t)
				}
			}
		}
		return b.String()
	default:
		return ""
	}
}

func (s *Server) handle(w http.ResponseWriter, r *http.Request) {
	if strings.HasSuffix(r.URL.Path, "/models") {
		writeJSON(w, http.StatusOK, map[string]any{
			"object": "list",
			"data": []map[string]any{{
				"id": "faux-test-model", "object": "model", "created": time.Now().Unix(), "owned_by": "local-faux",
			}},
		})
		return
	}
	if !strings.HasSuffix(r.URL.Path, "/chat/completions") {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": map[string]any{"message": "unknown path"}})
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, 4<<20))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": map[string]any{"message": "read body"}})
		return
	}
	s.calls.Add(1)
	var req struct {
		Model  string        `json:"model"`
		Stream bool          `json:"stream"`
		Tools  []any         `json:"tools"`
		Msgs   []chatMessage `json:"messages"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": map[string]any{"message": "invalid json"}})
		return
	}
	if len(req.Msgs) == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": map[string]any{"message": "messages required"}})
		return
	}
	var lastUser string
	reqUsers := make([]string, 0, len(req.Msgs))
	for i := range req.Msgs {
		if req.Msgs[i].Role == "user" {
			reqUsers = append(reqUsers, textContent(req.Msgs[i].Content))
		}
	}
	if len(reqUsers) > 0 {
		lastUser = reqUsers[len(reqUsers)-1]
	}
	s.mu.Lock()
	s.lastUsers = append(s.lastUsers, lastUser)
	s.allUsers = append(s.allUsers, reqUsers...)
	s.lastReqUsers = append(s.lastReqUsers, reqUsers)
	s.mu.Unlock()

	lastMsg := req.Msgs[len(req.Msgs)-1]
	callID := fmt.Sprintf("call_faux_%d", s.calls.Load())
	model := req.Model
	if model == "" {
		model = "faux-test-model"
	}

	switch {
	case strings.Contains(lastUser, "FAUX_ERROR_500"):
		writeJSON(w, http.StatusInternalServerError, map[string]any{
			"error": map[string]any{"message": "faux simulated upstream error", "type": "server_error"},
		})
		return
	case lastMsg.Role == "tool":
		toolOut := textContent(lastMsg.Content)
		s.writeAssistant(w, r, model, req.Stream, false, "FAUX_AFTER_TOOL:"+truncate(toolOut, 120))
	case strings.Contains(lastUser, "FAUX_TOOL"):
		cmd := extractAfter(lastUser, "FAUX_TOOL")
		if cmd == "" {
			cmd = "echo hello-from-faux"
		}
		argsJSON, _ := json.Marshal(map[string]any{"command": cmd})
		s.writeToolCall(w, r, model, req.Stream, callID, "Bash", string(argsJSON))
	default:
		think := strings.Contains(lastUser, "FAUX_THINK") || strings.Contains(lastUser, "思考")
		slow := strings.Contains(lastUser, "FAUX_SLOW")
		s.writeAssistantMode(w, r, model, req.Stream, think, "FAUX_REPLY:"+lastUser, slow)
	}
}

func (s *Server) writeAssistant(w http.ResponseWriter, r *http.Request, model string, stream bool, think bool, content string) {
	s.writeAssistantMode(w, r, model, stream, think, content, false)
}

func (s *Server) writeAssistantMode(w http.ResponseWriter, r *http.Request, model string, stream bool, think bool, content string, slow bool) {
	if !stream {
		msg := map[string]any{"role": "assistant", "content": content}
		if think {
			msg["reasoning_content"] = "本地 faux 思考过程：分析用户请求中的关键词与目标"
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"id": "chatcmpl-faux", "object": "chat.completion", "created": time.Now().Unix(), "model": model,
			"choices": []map[string]any{{"index": 0, "message": msg, "finish_reason": "stop"}},
			"usage":   map[string]any{"prompt_tokens": 32, "completion_tokens": len([]rune(content)) + 5, "total_tokens": 40 + len([]rune(content))},
		})
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)
	flusher, _ := w.(http.Flusher)
	sendChunk := func(delta map[string]any, finish any) bool {
		payload := map[string]any{
			"id": "chatcmpl-faux", "object": "chat.completion.chunk", "created": time.Now().Unix(), "model": model,
			"choices": []map[string]any{{"index": 0, "delta": delta, "finish_reason": finish}},
		}
		b, _ := json.Marshal(payload)
		if _, err := fmt.Fprintf(w, "data: %s\n\n", b); err != nil {
			return false
		}
		if flusher != nil {
			flusher.Flush()
		}
		return true
	}
	if !sendChunk(map[string]any{"role": "assistant"}, nil) {
		return
	}
	if think {
		if !sendChunk(map[string]any{"reasoning_content": "本地 faux 思考：拆解目标"}, nil) {
			return
		}
		if !sendChunk(map[string]any{"reasoning_content": "，准备执行计划"}, nil) {
			return
		}
	}
	if slow {
		for i := 1; i <= 80; i++ {
			select {
			case <-r.Context().Done():
				return
			case <-time.After(60 * time.Millisecond):
			}
			if !sendChunk(map[string]any{"content": fmt.Sprintf("chunk-%d ", i)}, nil) {
				return
			}
		}
	} else {
		runes := []rune(content)
		for i := 0; i < len(runes); i += 6 {
			end := i + 6
			if end > len(runes) {
				end = len(runes)
			}
			if !sendChunk(map[string]any{"content": string(runes[i:end])}, nil) {
				return
			}
			select {
			case <-r.Context().Done():
				return
			case <-time.After(2 * time.Millisecond):
			}
		}
	}
	_ = sendChunk(map[string]any{}, "stop")
	_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	if flusher != nil {
		flusher.Flush()
	}
}

func (s *Server) writeToolCall(w http.ResponseWriter, r *http.Request, model string, stream bool, callID, toolName, argsJSON string) {
	if !stream {
		msg := map[string]any{
			"role":    "assistant",
			"content": nil,
			"tool_calls": []map[string]any{{
				"id": callID, "type": "function",
				"function": map[string]any{"name": toolName, "arguments": argsJSON},
			}},
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"id": "chatcmpl-faux-tool", "object": "chat.completion", "created": time.Now().Unix(), "model": model,
			"choices": []map[string]any{{"index": 0, "message": msg, "finish_reason": "tool_calls"}},
			"usage":   map[string]any{"prompt_tokens": 40, "completion_tokens": 12, "total_tokens": 52},
		})
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	flusher, _ := w.(http.Flusher)
	send := func(delta map[string]any, finish any) {
		payload := map[string]any{
			"id": "chatcmpl-faux-tool", "object": "chat.completion.chunk", "created": time.Now().Unix(), "model": model,
			"choices": []map[string]any{{"index": 0, "delta": delta, "finish_reason": finish}},
		}
		b, _ := json.Marshal(payload)
		_, _ = fmt.Fprintf(w, "data: %s\n\n", b)
		if flusher != nil {
			flusher.Flush()
		}
	}
	send(map[string]any{
		"role": "assistant",
		"tool_calls": []map[string]any{{
			"index": 0, "id": callID, "type": "function",
			"function": map[string]any{"name": toolName, "arguments": ""},
		}},
	}, nil)
	mid := len(argsJSON) / 2
	if mid == 0 {
		mid = 1
	}
	for _, part := range []string{argsJSON[:mid], argsJSON[mid:]} {
		select {
		case <-r.Context().Done():
			return
		case <-time.After(2 * time.Millisecond):
		}
		send(map[string]any{
			"tool_calls": []map[string]any{{
				"index": 0,
				"function": map[string]any{
					"arguments": part,
				},
			}},
		}, nil)
	}
	send(map[string]any{}, "tool_calls")
	_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	if flusher != nil {
		flusher.Flush()
	}
}

func extractAfter(s, marker string) string {
	idx := strings.Index(s, marker)
	if idx < 0 {
		return ""
	}
	rest := strings.TrimSpace(s[idx+len(marker):])
	rest = strings.TrimPrefix(rest, ":")
	rest = strings.TrimSpace(rest)
	if nl := strings.IndexByte(rest, '\n'); nl >= 0 {
		rest = rest[:nl]
	}
	return strings.TrimSpace(rest)
}

func truncate(s string, maxRunes int) string {
	r := []rune(s)
	if len(r) <= maxRunes {
		return s
	}
	return string(r[:maxRunes])
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
