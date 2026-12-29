package gatewayws

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"time"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/internal/upstream"
	"github.com/simiooo/kimimi-gateway/protocol"
)

// TaskForwardFromPool adapts *upstream.Pool.CallOnSessionShard to TaskForwarder.
func TaskForwardFromPool(pool *upstream.Pool) TaskForwarder {
	if pool == nil {
		return nil
	}
	return func(ctx context.Context, sessionID string, frame map[string]any, timeout time.Duration) (UpstreamCallResult, error) {
		r, err := pool.CallOnSessionShard(ctx, sessionID, frame, timeout)
		if err != nil {
			return UpstreamCallResult{}, err
		}
		return UpstreamCallResult{RequestID: r.RequestID, Code: r.Code, Msg: r.Msg, Data: r.Data, Task: r.Task, Raw: r.Raw}, nil
	}
}

func payloadMap(raw json.RawMessage) map[string]any {
	m := map[string]any{}
	if len(raw) == 0 {
		return m
	}
	if err := json.Unmarshal(raw, &m); err != nil || m == nil {
		return map[string]any{}
	}
	return m
}

func strField(m map[string]any, key string) string {
	if v, ok := m[key].(string); ok {
		return v
	}
	return ""
}

func codeFromErr(err error) int {
	var gc interface{ GatewayCode() int }
	if errors.As(err, &gc) {
		return gc.GatewayCode()
	}
	var coded interface{ CodeInt() int }
	if errors.As(err, &coded) {
		return coded.CodeInt()
	}
	return 50001
}

func (h *Hub) canSession(ctx context.Context, p tenancy.Principal, sessionID string, write bool) (bool, error) {
	if h.cfg.Resolver == nil {
		return true, nil
	}
	d, err := h.cfg.Resolver.Resolve(ctx, p, tenancy.ResourceRef{SessionID: sessionID})
	if err != nil {
		return false, err
	}
	if write {
		return d.CanWrite, nil
	}
	return d.CanRead, nil
}

func (h *Hub) dispatch(c *ClientConn, env *protocol.Envelope) {
	ctx := c.ctx
	switch env.Type {
	case string(protocol.MsgPing):
		var p struct {
			TsMs int64 `json:"ts_ms"`
		}
		_ = json.Unmarshal(env.Payload, &p)
		if p.TsMs == 0 {
			p.TsMs = time.Now().UnixMilli()
		}
		h.sendOutFrame(c, OutFrame{Type: string(protocol.MsgPong), Channel: protocol.ChannelSystem, RequestID: env.RequestID, Payload: map[string]any{"ts_ms": p.TsMs}})

	case string(protocol.MsgSubSync):
		if h.cfg.Sync == nil {
			h.sendResponse(c, env.RequestID, 50301, "sync engine not configured", nil, nil)
			return
		}
		// Hold the connection outbound lock across HandleSubSync and enqueueing its
		// returned handshake frames so realtime Deliver frames cannot interleave ahead.
		c.sendMu.Lock()
		frames, err := h.cfg.Sync.HandleSubSync(ctx, c.Principal, c.ID, payloadMap(env.Payload))
		if err != nil {
			c.sendMu.Unlock()
			h.sendResponse(c, env.RequestID, codeFromErr(err), err.Error(), nil, nil)
			return
		}
		h.sendOutFramesBatchLocked(c, frames)
		c.sendMu.Unlock()

	case string(protocol.MsgUnsub):
		if h.cfg.Sync != nil {
			if err := h.cfg.Sync.HandleUnsub(c.ID, payloadMap(env.Payload)); err != nil {
				h.sendResponse(c, env.RequestID, codeFromErr(err), err.Error(), nil, nil)
				return
			}
		}
		if env.RequestID != "" {
			h.sendResponse(c, env.RequestID, 0, "ok", map[string]any{"unsubscribed": true}, nil)
		}

	case string(protocol.MsgSyncDigest):
		if h.cfg.Sync == nil {
			h.sendOutFrame(c, OutFrame{Type: string(protocol.MsgDigestAck), Channel: protocol.ChannelSync, RequestID: env.RequestID, Payload: map[string]any{"ok": false}})
			return
		}
		f, err := h.cfg.Sync.HandleDigest(ctx, c.Principal, c.ID, payloadMap(env.Payload))
		if err != nil {
			// Always answer digest_ack so client half-open ack timer is cancelled.
			h.sendOutFrame(c, OutFrame{Type: string(protocol.MsgDigestAck), Channel: protocol.ChannelSync, RequestID: env.RequestID, Payload: map[string]any{"ok": false}})
			return
		}
		if f.Type == "" {
			f.Type = string(protocol.MsgDigestAck)
		}
		f.Channel = protocol.ChannelSync
		h.sendOutFrame(c, f)

	case string(protocol.MsgComposerCommitSend):
		pm := payloadMap(env.Payload)
		sid := strField(pm, "session_id")
		if sid == "" {
			if meta, ok := pm["metadata"].(map[string]any); ok {
				sid = strField(meta, "session_id")
			}
		}
		if sid == "" {
			h.sendResponse(c, env.RequestID, 40001, "session_id is required for composer.commit_send", nil, nil)
			return
		}
		if h.cfg.PromptCommit == nil {
			h.sendResponse(c, env.RequestID, 50301, "prompt commit handler not configured", nil, nil)
			return
		}
		rawBody, _ := json.Marshal(pm)
		st, data, err := h.cfg.PromptCommit(ctx, c.Principal, sid, rawBody)
		if err != nil {
			h.sendResponse(c, env.RequestID, codeFromErr(err), err.Error(), nil, detailsOfErr(err))
			return
		}
		details := map[string]any{}
		if st == 202 || st == 200 {
			if data != nil {
				if s, ok := data["state"].(string); ok {
					details["state"] = s
				}
			}
		}
		if len(details) == 0 {
			details = nil
		}
		h.sendResponse(c, env.RequestID, 0, "ok", data, details)

	case string(protocol.MsgComposerCancelDelivery):
		pm := payloadMap(env.Payload)
		sid := strField(pm, "session_id")
		pid := strField(pm, "prompt_id")
		if pid == "" || h.cfg.CancelDelivery == nil {
			h.sendResponse(c, env.RequestID, 40001, "prompt_id and cancel handler required", nil, nil)
			return
		}
		if sid == "" {
			h.sendResponse(c, env.RequestID, 40001, "session_id is required", nil, nil)
			return
		}
		data, err := h.cfg.CancelDelivery(ctx, c.Principal, sid, pid)
		if err != nil {
			h.sendResponse(c, env.RequestID, codeFromErr(err), err.Error(), nil, detailsOfErr(err))
			return
		}
		h.sendResponse(c, env.RequestID, 0, "ok", data, nil)

	case string(protocol.MsgCollabSync):
		h.handleCollabSync(c, env)
	case string(protocol.MsgCollabAwareness):
		h.handleCollabAwareness(c, env)

	case string(protocol.MsgTaskWatch), string(protocol.MsgTaskUnwatch), string(protocol.MsgTaskStop), string(protocol.MsgTaskBackground):
		pm := payloadMap(env.Payload)
		sid := strField(pm, "session_id")
		if sid == "" {
			h.sendResponse(c, env.RequestID, 40001, "session_id required for task command", nil, nil)
			return
		}
		needWrite := env.Type == string(protocol.MsgTaskStop) || env.Type == string(protocol.MsgTaskBackground)
		ok, err := h.canSession(ctx, c.Principal, sid, needWrite)
		if err != nil {
			h.sendResponse(c, env.RequestID, 50001, "ACL resolution failed", nil, nil)
			return
		}
		if !ok {
			h.sendResponse(c, env.RequestID, protocol.CodeTenantForbidden, "session permission denied", nil, map[string]any{"reason": "TENANT_FORBIDDEN"})
			return
		}
		if h.cfg.TaskForward == nil {
			h.sendResponse(c, env.RequestID, 50301, "upstream task forwarder not configured", nil, nil)
			return
		}
		frame := make(map[string]any, len(pm)+2)
		for k, v := range pm {
			frame[k] = v
		}
		frame["type"] = env.Type
		frame["session_id"] = sid
		aid := strField(pm, "agent_id")
		if aid == "" {
			aid = "main"
		}
		frame["agent_id"] = aid
		up, ferr := h.cfg.TaskForward(ctx, sid, frame, h.cfg.UpstreamTimeout)
		if ferr != nil {
			h.sendResponse(c, env.RequestID, 50201, "upstream task command failed", nil, nil)
			return
		}
		data := map[string]any{}
		if len(up.Data) > 0 {
			var m map[string]any
			if json.Unmarshal(up.Data, &m) == nil && m != nil {
				for k, v := range m {
					data[k] = v
				}
			}
		}
		if len(up.Task) > 0 {
			var t any
			if json.Unmarshal(up.Task, &t) == nil {
				data["task"] = t
			}
		}
		if len(data) == 0 && len(up.Raw) > 0 {
			var rawMap map[string]any
			if json.Unmarshal(up.Raw, &rawMap) == nil {
				if rm, ok := rawMap["data"].(map[string]any); ok {
					for k, v := range rm {
						data[k] = v
					}
				}
			}
		}
		if up.Code != 0 {
			h.sendResponse(c, env.RequestID, up.Code, up.Msg, data, nil)
			return
		}
		if data["task_id"] == nil {
			if tid := strField(pm, "task_id"); tid != "" {
				data["task_id"] = tid
			}
		}
		h.sendResponse(c, env.RequestID, 0, "ok", data, nil)

	case string(protocol.MsgAdminDiagSubscribe):
		if !c.Principal.IsAdmin() {
			h.sendResponse(c, env.RequestID, protocol.CodeTenantForbidden, "system admin required", nil, nil)
			return
		}
		h.startAdminDiag(c)
		if env.RequestID != "" {
			h.sendResponse(c, env.RequestID, 0, "ok", map[string]any{"subscribed": "diag"}, nil)
		}

	case string(protocol.MsgAdminDiagUnsubscribe):
		if !c.Principal.IsAdmin() {
			h.sendResponse(c, env.RequestID, protocol.CodeTenantForbidden, "system admin required", nil, nil)
			return
		}
		c.adminMu.Lock()
		if c.adminDiagCancel != nil {
			c.adminDiagCancel()
			c.adminDiagCancel = nil
		}
		c.adminMu.Unlock()
		if env.RequestID != "" {
			h.sendResponse(c, env.RequestID, 0, "ok", map[string]any{"unsubscribed": "diag"}, nil)
		}

	case string(protocol.MsgAdminLogsSubscribe):
		if !c.Principal.IsAdmin() {
			h.sendResponse(c, env.RequestID, protocol.CodeTenantForbidden, "system admin required", nil, nil)
			return
		}
		pm := payloadMap(env.Payload)
		tail := 100
		if v, ok := pm["tail"].(float64); ok && v > 0 {
			tail = int(v)
		}
		c.adminMu.Lock()
		c.adminLogs = true
		c.adminMu.Unlock()
		var lines []map[string]any
		if h.cfg.LogsTail != nil {
			lines = h.cfg.LogsTail(tail)
		}
		if lines == nil {
			lines = []map[string]any{}
		}
		h.sendResponse(c, env.RequestID, 0, "ok", map[string]any{"lines": lines}, nil)

	case string(protocol.MsgAdminEventsSubscribe):
		if !c.Principal.IsAdmin() {
			h.sendResponse(c, env.RequestID, protocol.CodeTenantForbidden, "system admin required", nil, nil)
			return
		}
		pm := payloadMap(env.Payload)
		since := int64(0)
		if v, ok := pm["since_id"].(float64); ok {
			since = int64(v)
		}
		c.adminMu.Lock()
		c.adminEvents = true
		c.adminMu.Unlock()
		evs := []map[string]any{}
		var nextID int64
		if h.cfg.EventsLister != nil {
			evs, nextID = h.cfg.EventsLister(200, since)
		}
		h.sendResponse(c, env.RequestID, 0, "ok", map[string]any{"events": evs, "next_before_id": nextID}, nil)

	default:
		if env.RequestID != "" {
			h.sendResponse(c, env.RequestID, 40001, "unsupported message type: "+env.Type, nil, nil)
		}
	}
}

func detailsOfErr(err error) map[string]any {
	var d interface{ DetailsMap() map[string]any }
	if errors.As(err, &d) {
		return d.DetailsMap()
	}
	return nil
}

func (h *Hub) startAdminDiag(c *ClientConn) {
	c.adminMu.Lock()
	if c.adminDiagCancel != nil {
		c.adminDiagCancel()
	}
	dctx, cancel := context.WithCancel(c.ctx)
	c.adminDiagCancel = cancel
	c.adminMu.Unlock()

	emit := func() {
		metrics := map[string]any{}
		if h.cfg.DiagMetrics != nil {
			metrics = h.cfg.DiagMetrics()
		}
		online, users, _ := h.Stats()
		metrics["online_connections"] = online
		metrics["online_users"] = users
		h.sendOutFrame(c, OutFrame{Type: string(protocol.MsgAdminDiagSnapshot), Channel: protocol.ChannelAdmin, Payload: map[string]any{"ts_ms": time.Now().UnixMilli(), "metrics": metrics}})
	}
	emit()
	interval := h.cfg.DiagInterval
	h.wg.Add(1)
	go func() {
		defer h.wg.Done()
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-dctx.Done():
				return
			case <-t.C:
				emit()
			}
		}
	}()
}

// PushAdminLog pushes an admin.log.line frame to connections subscribed to logs.
func (h *Hub) PushAdminLog(level, source, line string) {
	for _, c := range h.snapshotConns() {
		c.adminMu.Lock()
		sub := c.adminLogs
		c.adminMu.Unlock()
		if sub {
			h.sendOutFrame(c, OutFrame{Type: string(protocol.MsgAdminLogLine), Channel: protocol.ChannelAdmin, Payload: map[string]any{"ts_ms": time.Now().UnixMilli(), "level": level, "source": source, "line": line}})
		}
	}
}

// PushAdminEvent pushes a governance event notification to connections subscribed to events.
func (h *Hub) PushAdminEvent(ev map[string]any) {
	b, err := json.Marshal(ev)
	if err != nil {
		return
	}
	// URL-safe length bound for line field.
	_ = url.URL{}
	for _, c := range h.snapshotConns() {
		c.adminMu.Lock()
		sub := c.adminEvents
		c.adminMu.Unlock()
		if sub {
			h.sendOutFrame(c, OutFrame{Type: string(protocol.MsgAdminLogLine), Channel: protocol.ChannelAdmin, Payload: map[string]any{"ts_ms": time.Now().UnixMilli(), "level": "info", "source": "governance_event", "line": string(b)}})
		}
	}
}
