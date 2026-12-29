package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/simiooo/kimimi-gateway/internal/adminapi"
	"github.com/simiooo/kimimi-gateway/internal/autorecover"
	"github.com/simiooo/kimimi-gateway/internal/delivery"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/protocol"
)

// deliveryEventPublisher adapts the delivery orchestrator's lifecycle
// notifications to the downstream WS sync channel.
type deliveryEventPublisher struct {
	app *App
}

var _ delivery.DeliveryEventPublisher = (*deliveryEventPublisher)(nil)

func (p *deliveryEventPublisher) PublishPromptDelivery(_ context.Context, event delivery.PromptDeliveryEvent) {
	if p == nil || p.app == nil {
		return
	}
	h := p.app.hubPtr.Load()
	if h == nil {
		return
	}
	state := event.State
	payload := map[string]any{
		"prompt_id":   event.PromptID,
		"session_id":  event.SessionID,
		"agent_id":    event.AgentID,
		"state":       state,
		"accepted_as": event.AcceptedAs,
		// delivery_state mirrors the outbox delivery state; clients use state
		// for the prompt_delivery UI transition.
		"delivery_state": event.State,
	}
	if event.ErrorCode != 0 {
		payload["error"] = map[string]any{
			"code":    event.ErrorCode,
			"message": event.ErrorMessage,
		}
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return
	}
	h.BroadcastSession(event.SessionID, protocol.Envelope{
		Type:    string(protocol.MsgPromptDelivery),
		Channel: protocol.ChannelSync,
		Payload: raw,
	})
}

func (a *App) publishInteractionDecided(sessionID, interactionID, outcome, decidedBy string) {
	h := a.hubPtr.Load()
	if h == nil || sessionID == "" {
		return
	}
	raw, err := json.Marshal(protocol.InteractionDecidedEvent{
		SessionID:     sessionID,
		InteractionID: interactionID,
		Outcome:       outcome,
		DecidedBy:     decidedBy,
		DecidedAtMs:   time.Now().UnixMilli(),
	})
	if err != nil {
		return
	}
	h.BroadcastSession(sessionID, protocol.Envelope{
		Type:    string(protocol.MsgInteractionDecided),
		Channel: protocol.ChannelSync,
		Payload: raw,
	})
}

func (a *App) handleDraftCompensationNotice(userID, sessionID string, notice map[string]any) {
	h := a.hubPtr.Load()
	if h == nil || notice == nil {
		return
	}
	reason, _ := notice["reason"].(string)
	typ, _ := notice["type"].(string)
	if typ == string(protocol.MsgDraftExpiredRestored) || reason == delivery.CompensateReasonExpiredToDraft {
		ev := protocol.DraftExpiredRestoredEvent{
			SessionID:      sessionID,
			UserID:         userID,
			Reason:         reason,
			ContentPreview: stringField(notice, "content_preview"),
			PromptID:       stringField(notice, "prompt_id"),
			AgentID:        stringField(notice, "agent_id"),
			RestoredAtMs:   intField(notice, "restored_at_ms"),
		}
		if ev.RestoredAtMs == 0 {
			ev.RestoredAtMs = time.Now().UnixMilli()
		}
		raw, err := json.Marshal(ev)
		if err != nil {
			return
		}
		env := protocol.Envelope{
			Type:    string(protocol.MsgDraftExpiredRestored),
			Channel: protocol.ChannelSync,
			Payload: raw,
		}
		if userID != "" {
			h.SendToUser(userID, env)
		} else {
			h.BroadcastSession(sessionID, env)
		}
		return
	}
	noticeEv := protocol.GatewayNoticeEvent{
		Code:    int(intField(notice, "code")),
		Message: stringField(notice, "message"),
		Action:  stringField(notice, "action"),
		AtMs:    intField(notice, "at_ms"),
	}
	if sev := stringField(notice, "severity"); sev != "" {
		noticeEv.Severity = sev
	} else {
		noticeEv.Severity = "info"
	}
	if noticeEv.AtMs == 0 {
		noticeEv.AtMs = time.Now().UnixMilli()
	}
	if noticeEv.Message == "" {
		noticeEv.Message = "prompt delivery notice"
	}
	raw, err := json.Marshal(noticeEv)
	if err != nil {
		return
	}
	env := protocol.Envelope{
		Type:    string(protocol.MsgGatewayNotice),
		Channel: protocol.ChannelSync,
		Payload: raw,
	}
	if userID != "" {
		h.SendToUser(userID, env)
	} else {
		h.BroadcastSession(sessionID, env)
	}
}

func (a *App) handleDeliveryNotice(sessionID string, payload map[string]any) {
	h := a.hubPtr.Load()
	if h == nil || payload == nil {
		return
	}
	typ, _ := payload["_type"].(string)
	switch typ {
	case string(protocol.MsgStopCompleted):
		nested, _ := payload["payload"].(map[string]any)
		if nested == nil {
			nested = map[string]any{"session_id": sessionID}
		}
		raw, err := json.Marshal(nested)
		if err != nil {
			return
		}
		h.BroadcastSession(sessionID, protocol.Envelope{
			Type:    string(protocol.MsgStopCompleted),
			Channel: protocol.ChannelSync,
			Payload: raw,
		})
	case "":
		raw, err := json.Marshal(protocol.GatewayNoticeEvent{
			Message:  stringField(payload, "message"),
			Severity: "info",
			AtMs:     time.Now().UnixMilli(),
		})
		if err != nil {
			return
		}
		h.BroadcastSession(sessionID, protocol.Envelope{
			Type:    string(protocol.MsgGatewayNotice),
			Channel: protocol.ChannelSync,
			Payload: raw,
		})
	default:
		body := payload
		if nested, ok := payload["payload"].(map[string]any); ok && nested != nil {
			body = nested
		}
		raw, err := json.Marshal(body)
		if err != nil {
			return
		}
		ch := protocol.ChannelSync
		if typ == string(protocol.MsgGatewayNotice) {
			ch = protocol.ChannelSync
		}
		env := protocol.Envelope{Type: typ, Channel: ch, Payload: raw}
		if userID := stringField(payload, "user_id"); userID != "" {
			h.SendToUser(userID, env)
		} else {
			h.BroadcastSession(sessionID, env)
		}
	}
}

func (a *App) publishRecoveryEvent(ev autorecover.RecoveryEvent) {
	h := a.hubPtr.Load()
	if h == nil || ev.SessionID == "" {
		return
	}
	severity := "info"
	if ev.Outcome == autorecover.StateFailed || ev.Outcome == "blocked" || ev.Outcome == "rejected" {
		severity = "warning"
	}
	msg := fmt.Sprintf("auto recovery %s", ev.Outcome)
	if ev.Reason != "" {
		msg += ": " + ev.Reason
	}
	raw, err := json.Marshal(protocol.GatewayNoticeEvent{
		Code:     ev.Code,
		Severity: severity,
		Message:  msg,
		Action:   "recovery",
		AtMs:     ev.TimestampMs,
	})
	if err != nil {
		return
	}
	h.BroadcastSession(ev.SessionID, protocol.Envelope{
		Type:    string(protocol.MsgGatewayNotice),
		Channel: protocol.ChannelSync,
		Payload: raw,
	})
}

// hubConnections adapts *gatewayws.Hub to adminapi.ConnectionsProvider.
type hubConnections struct {
	app *App
}

var _ adminapi.ConnectionsProvider = hubConnections{}

func (c hubConnections) ListConnections() []adminapi.ConnectionInfo {
	h := c.app.hubPtr.Load()
	if h == nil {
		return []adminapi.ConnectionInfo{}
	}
	recs := h.ConnectionsSnapshot()
	out := make([]adminapi.ConnectionInfo, 0, len(recs))
	for _, r := range recs {
		out = append(out, adminapi.ConnectionInfo{
			ConnID:        r.ConnID,
			UserID:        r.UserID,
			DeviceName:    r.DeviceName,
			RemoteAddr:    r.RemoteAddr,
			ConnectedAtMs: r.ConnectedAtMs,
			Subscriptions: r.Subscriptions,
			Lag:           r.Lag,
		})
	}
	return out
}

func (c hubConnections) Disconnect(connID string, reason string) bool {
	h := c.app.hubPtr.Load()
	if h == nil {
		return false
	}
	return h.KickConnection(connID, reason)
}

func (a *App) diagMetrics() map[string]any {
	out := map[string]any{
		"gateway_version": versionString,
		"instance_id":     a.instanceID,
		"uptime_sec":      int64(time.Since(a.startedAt).Seconds()),
	}
	if h := a.hubPtr.Load(); h != nil {
		online, users, subs := h.Stats()
		out["online_connections"] = online
		out["unique_users"] = users
		out["active_subscriptions"] = subs
	}
	if a.syncEngine != nil {
		st := a.syncEngine.Stats()
		out["sync_queue_depth"] = st.QueueDepth
		out["sync_dropped_frames"] = st.DroppedFrames
		out["sync_resync_needed"] = st.ResyncNeeded
	}
	if a.lockMgr != nil {
		out["lock_leases"] = len(a.lockMgr.ListLeases(""))
	}
	return out
}

func (a *App) eventsLister(limit int, beforeID int64) ([]map[string]any, int64) {
	if a.adminSvc == nil {
		return []map[string]any{}, 0
	}
	evs, next := a.adminSvc.Events().List(limit, beforeID)
	out := make([]map[string]any, 0, len(evs))
	for _, ev := range evs {
		m := map[string]any{
			"id":      ev.ID,
			"type":    ev.Type,
			"at_ms":   ev.AtMs,
			"user_id": ev.UserID,
		}
		if ev.SessionID != "" {
			m["session_id"] = ev.SessionID
		}
		if ev.WorkspaceID != "" {
			m["workspace_id"] = ev.WorkspaceID
		}
		if ev.Summary != "" {
			m["summary"] = ev.Summary
		}
		if ev.Data != nil {
			m["data"] = ev.Data
		}
		out = append(out, m)
	}
	return out, next
}

func (a *App) logsTail(tail int) []map[string]any {
	if a.sup == nil {
		return []map[string]any{}
	}
	lines := a.sup.Logs(tail)
	nowMs := time.Now().UnixMilli()
	out := make([]map[string]any, 0, len(lines))
	for _, l := range lines {
		out = append(out, map[string]any{"ts_ms": nowMs, "level": "info", "source": "process", "line": l})
	}
	return out
}

func (a *App) governanceEventToMap(ev adminapi.GovernanceEvent) map[string]any {
	m := map[string]any{
		"id":    ev.ID,
		"type":  ev.Type,
		"at_ms": ev.AtMs,
	}
	if ev.UserID != "" {
		m["user_id"] = ev.UserID
	}
	if ev.SessionID != "" {
		m["session_id"] = ev.SessionID
	}
	if ev.WorkspaceID != "" {
		m["workspace_id"] = ev.WorkspaceID
	}
	if ev.Summary != "" {
		m["summary"] = ev.Summary
	}
	if ev.Data != nil {
		m["data"] = ev.Data
	}
	return m
}

func (a *App) displayNameFor(ctx context.Context, userID string) string {
	if a.authSvc == nil || strings.TrimSpace(userID) == "" {
		return ""
	}
	user, err := a.authSvc.GetUser(ctx, userID)
	if err != nil || user == nil {
		return ""
	}
	return user.Username
}

func (a *App) revokeProjectAccess(userID, workspaceID string) {
	h := a.hubPtr.Load()
	if h != nil {
		raw, _ := json.Marshal(protocol.AccessRevokedEvent{
			Scope:       "project",
			WorkspaceID: workspaceID,
			Reason:      "access_revoked",
		})
		h.SendToUser(userID, protocol.Envelope{
			Type:    string(protocol.MsgAccessRevoked),
			Channel: protocol.ChannelSync,
			Payload: raw,
		})
	}
	if a.syncEngine != nil {
		a.syncEngine.RevokeAccess(userID, workspaceID, "")
	}
}

func (a *App) resubscribeSession(ctx context.Context, sessionID string) error {
	if a.pool == nil {
		return fmt.Errorf("upstream pool not configured")
	}
	if err := a.pool.SubscribeDownstream(sessionID, []string{"main"}, "admin-resub"); err != nil {
		return err
	}
	if a.syncEngine != nil {
		a.syncEngine.NotifySessionEpoch(sessionID, "admin_resubscribe")
	}
	return nil
}

func (a *App) listSnapshotProvider(ctx context.Context, p tenancy.Principal) ([]map[string]any, error) {
	if a.sessionsSvc == nil {
		return []map[string]any{}, nil
	}
	res, err := a.sessionsSvc.ListSessions(ctx, p, sessionsListOptions())
	if err != nil {
		return nil, err
	}
	if res == nil || res.Items == nil {
		return []map[string]any{}, nil
	}
	return res.Items, nil
}

func stringField(m map[string]any, key string) string {
	if v, ok := m[key].(string); ok {
		return v
	}
	return ""
}

func intField(m map[string]any, key string) int64 {
	switch v := m[key].(type) {
	case int:
		return int64(v)
	case int64:
		return v
	case float64:
		return int64(v)
	case json.Number:
		n, _ := v.Int64()
		return n
	}
	return 0
}
