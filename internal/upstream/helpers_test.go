package upstream

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func eventually(t *testing.T, timeout time.Duration, cond func() bool, msg ...any) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("condition not met within %s: %v", timeout, msg)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func never(t *testing.T, duration time.Duration, cond func() bool, msg ...any) {
	t.Helper()
	deadline := time.Now().Add(duration)
	for time.Now().Before(deadline) {
		if cond() {
			t.Fatalf("condition unexpectedly true within %s: %v", duration, msg)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

type staticToken string

func (s staticToken) Token() (string, error) { return string(s), nil }

type fakeFrame struct {
	ConnID    int
	Type      string
	RequestID string
	SessionID string
	AgentIDs  []string
	Raw       []byte
	Fields    map[string]any
}

type fakeWSConn struct {
	id     int
	srv    *fakeWSServer
	conn   *websocket.Conn
	done   chan struct{}
	once   sync.Once
	wmu    sync.Mutex
	authed bool
	origin bool
}

func (c *fakeWSConn) sendJSON(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	c.wmu.Lock()
	defer c.wmu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return c.conn.Write(ctx, websocket.MessageText, b)
}

func (c *fakeWSConn) sendRaw(data string) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return c.conn.Write(ctx, websocket.MessageText, []byte(data))
}

func (c *fakeWSConn) closeNow() {
	c.once.Do(func() {
		close(c.done)
		if c.conn != nil {
			_ = c.conn.CloseNow()
		}
	})
}

type fakeWSConfig struct {
	Token          string
	SubscribeDelay time.Duration
	SubscribeCode  int
	PingMode       string // "", "once", "periodic"
	PingInterval   time.Duration
	// FrameHandler, when non-nil, handles every inbound frame (including
	// subscribe/unsubscribe); it returns true if it handled the frame.
	FrameHandler func(c *fakeWSConn, frame map[string]any, raw []byte) bool
}

type fakeWSServer struct {
	srv            *httptest.Server
	cfg            fakeWSConfig
	mu             sync.Mutex
	conns          []*fakeWSConn
	frames         []*fakeFrame
	dialCount      int
	authMatches    int
	authMismatches int
	originPresent  int
	pingsSent      int
	closed         bool

	wg        sync.WaitGroup
	closeOnce sync.Once
}

func newFakeWSServer(t *testing.T, cfg fakeWSConfig) *fakeWSServer {
	t.Helper()
	if cfg.PingMode == "periodic" && cfg.PingInterval <= 0 {
		cfg.PingInterval = 50 * time.Millisecond
	}
	s := &fakeWSServer{cfg: cfg}
	s.srv = httptest.NewServer(http.HandlerFunc(s.handleWS))
	t.Cleanup(s.Close)
	return s
}

func (s *fakeWSServer) URL() string { return s.srv.URL }

func (s *fakeWSServer) Close() {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		conns := append([]*fakeWSConn(nil), s.conns...)
		s.mu.Unlock()
		for _, c := range conns {
			c.closeNow()
		}
		s.srv.Close()
		s.wg.Wait()
	})
}

func (s *fakeWSServer) handleWS(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.dialCount++
	s.authMatches++
	if r.Header.Get("Authorization") != "Bearer "+s.cfg.Token {
		s.authMatches--
		s.authMismatches++
	}
	hasOrigin := false
	if _, ok := r.Header["Origin"]; ok {
		hasOrigin = true
	}
	if hasOrigin {
		s.originPresent++
	}
	dialCount := s.dialCount
	s.mu.Unlock()

	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
	if err != nil {
		return
	}
	c := &fakeWSConn{
		id:     dialCount,
		srv:    s,
		conn:   conn,
		done:   make(chan struct{}),
		authed: !hasOrigin && r.Header.Get("Authorization") == "Bearer "+s.cfg.Token,
		origin: hasOrigin,
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		c.closeNow()
		return
	}
	s.wg.Add(1)
	if s.cfg.PingMode != "" {
		s.wg.Add(1)
	}
	s.conns = append(s.conns, c)
	s.mu.Unlock()

	defer s.wg.Done()
	defer c.closeNow()

	if s.cfg.PingMode != "" {
		go func() {
			defer s.wg.Done()
			s.runPing(c)
		}()
	}

	for {
		_, data, err := conn.Read(context.Background())
		if err != nil {
			return
		}
		raw := append([]byte(nil), data...)
		var frame map[string]any
		if err := json.Unmarshal(raw, &frame); err != nil {
			continue
		}
		rec := &fakeFrame{
			ConnID: c.id,
			Raw:    raw,
			Fields: frame,
		}
		if v, ok := frame["type"].(string); ok {
			rec.Type = v
		}
		if v, ok := frame["request_id"].(string); ok {
			rec.RequestID = v
		}
		if v, ok := frame["session_id"].(string); ok {
			rec.SessionID = v
		}
		if arr, ok := frame["agent_ids"].([]any); ok {
			for _, a := range arr {
				if str, ok := a.(string); ok {
					rec.AgentIDs = append(rec.AgentIDs, str)
				}
			}
		}
		s.mu.Lock()
		s.frames = append(s.frames, rec)
		handler := s.cfg.FrameHandler
		s.mu.Unlock()
		if handler != nil {
			if handler(c, frame, raw) {
				continue
			}
		}
		s.defaultHandle(c, frame)
	}
}

func (s *fakeWSServer) runPing(c *fakeWSConn) {
	switch s.cfg.PingMode {
	case "once":
		s.mu.Lock()
		s.pingsSent++
		s.mu.Unlock()
		_ = c.sendRaw(`{"type":"ping"}`)
	case "periodic":
		ticker := time.NewTicker(s.cfg.PingInterval)
		defer ticker.Stop()
		for {
			select {
			case <-c.done:
				return
			case <-ticker.C:
				s.mu.Lock()
				s.pingsSent++
				s.mu.Unlock()
				if err := c.sendRaw(`{"type":"ping"}`); err != nil {
					return
				}
			}
		}
	}
}

func (s *fakeWSServer) defaultHandle(c *fakeWSConn, frame map[string]any) {
	typ, _ := frame["type"].(string)
	switch typ {
	case "ping", "pong":
		return
	}
	reqID, _ := frame["request_id"].(string)
	if reqID == "" {
		return
	}
	if typ == "subscribe" || typ == "unsubscribe" {
		s.mu.Lock()
		delay := s.cfg.SubscribeDelay
		code := s.cfg.SubscribeCode
		s.mu.Unlock()
		if delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-timer.C:
			case <-c.done:
				timer.Stop()
				return
			}
		}
		_ = c.sendJSON(map[string]any{"type": "response", "request_id": reqID, "code": code, "msg": "ok"})
		return
	}
	_ = c.sendJSON(map[string]any{"type": "response", "request_id": reqID, "code": 0, "msg": "ok"})
}

func (s *fakeWSServer) DialCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dialCount
}

func (s *fakeWSServer) HeaderStats() (authMatches, authMismatches, originPresent int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.authMatches, s.authMismatches, s.originPresent
}

func (s *fakeWSServer) Frames() []*fakeFrame {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*fakeFrame(nil), s.frames...)
}

func (s *fakeWSServer) CountFrames(typ, sessionID string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, f := range s.frames {
		if f.Type != typ {
			continue
		}
		if sessionID != "" && f.SessionID != sessionID {
			continue
		}
		n++
	}
	return n
}

func (s *fakeWSServer) ConnIDsForSessionFrame(typ, sessionID string) []int {
	s.mu.Lock()
	defer s.mu.Unlock()
	seen := map[int]struct{}{}
	var ids []int
	for _, f := range s.frames {
		if f.Type != typ || f.SessionID != sessionID {
			continue
		}
		if _, ok := seen[f.ConnID]; ok {
			continue
		}
		seen[f.ConnID] = struct{}{}
		ids = append(ids, f.ConnID)
	}
	return ids
}

func (s *fakeWSServer) FindFrame(typ, sessionID string) *fakeFrame {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, f := range s.frames {
		if f.Type != typ {
			continue
		}
		if sessionID != "" && f.SessionID != sessionID {
			continue
		}
		return f
	}
	return nil
}

func (s *fakeWSServer) ConnByID(id int) *fakeWSConn {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.conns {
		if c.id == id {
			return c
		}
	}
	return nil
}

func (s *fakeWSServer) CloseConn(id int) bool {
	c := s.ConnByID(id)
	if c == nil {
		return false
	}
	c.closeNow()
	return true
}

func (s *fakeWSServer) Pongs() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, f := range s.frames {
		if f.Type == "pong" {
			n++
		}
	}
	return n
}

func (s *fakeWSServer) ConnIDs() []int {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := make([]int, 0, len(s.conns))
	for _, c := range s.conns {
		ids = append(ids, c.id)
	}
	return ids
}

func (s *fakeWSServer) Broadcast(v any) {
	s.mu.Lock()
	conns := append([]*fakeWSConn(nil), s.conns...)
	s.mu.Unlock()
	for _, c := range conns {
		_ = c.sendJSON(v)
	}
}

func (s *fakeWSServer) SendToConn(id int, v any) bool {
	c := s.ConnByID(id)
	if c == nil {
		return false
	}
	return c.sendJSON(v) == nil
}
