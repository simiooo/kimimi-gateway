package gatewayws

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/simiooo/kimimi-gateway/internal/collab"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/protocol"
)

type resolvedRoom struct {
	canonical string
	label     string
	sessionID string
	agentID   string
	canRead   bool
	canWrite  bool
}

func (h *Hub) resolveRoom(ctx context.Context, c *ClientConn, pm map[string]any) (*resolvedRoom, error) {
	sid := strField(pm, "session_id")
	aid := strField(pm, "agent_id")
	if aid == "" {
		aid = "main"
	}
	rawRK := strField(pm, "room_key")
	mode := strField(pm, "room_mode")
	if mode == "" {
		mode = strField(pm, "mode")
	}
	wsID := strField(pm, "workspace_id")
	draftULID := strField(pm, "draft_ulid")

	var scopeKey string
	if strings.HasPrefix(rawRK, "personal:") {
		prefix := "personal:" + c.Principal.UserID + ":"
		if !strings.HasPrefix(rawRK, prefix) {
			return nil, &roomErr{code: protocol.CodeTenantForbidden, msg: "cannot access another user's personal draft room"}
		}
		scopeKey = strings.TrimPrefix(rawRK, "personal:")
		scopeKey = strings.TrimPrefix(scopeKey, c.Principal.UserID+":")
		if mode == "" {
			mode = "personal"
		}
	} else if strings.HasPrefix(rawRK, "shared:") {
		scopeKey = strings.TrimPrefix(rawRK, "shared:")
		if mode == "" {
			mode = "shared"
		}
	} else if rawRK != "" {
		scopeKey = rawRK
	} else if sid != "" {
		scopeKey = "s:" + sid + ":a:" + aid
	} else if wsID != "" && draftULID != "" {
		scopeKey = "n:" + wsID + ":" + draftULID
	} else {
		return nil, &roomErr{code: 40001, msg: "room_key or session_id is required for collab.sync"}
	}

	// Derive sessionID from scope key if omitted (`s:{sid}:a:{aid}`).
	if sid == "" && strings.HasPrefix(scopeKey, "s:") {
		rest := strings.TrimPrefix(scopeKey, "s:")
		parts := strings.SplitN(rest, ":a:", 2)
		sid = parts[0]
		if len(parts) == 2 && parts[1] != "" {
			aid = parts[1]
		}
	}
	canonical := ""
	if mode == "shared" {
		canonical = "shared:" + scopeKey
	} else {
		canonical = "personal:" + c.Principal.UserID + ":" + scopeKey
	}
	label := rawRK
	if label == "" {
		label = scopeKey
	}

	rr := &resolvedRoom{canonical: canonical, label: label, sessionID: sid, agentID: aid}
	if sid != "" {
		if h.cfg.Resolver == nil {
			rr.canRead, rr.canWrite = true, true
		} else {
			d, err := h.cfg.Resolver.Resolve(ctx, c.Principal, tenancy.ResourceRef{SessionID: sid})
			if err != nil {
				return nil, err
			}
			rr.canRead = d.CanRead
			rr.canWrite = d.CanWrite
		}
	} else {
		// New-session draft room: personal rooms owned by user; shared rooms require workspace CanRead.
		if mode != "shared" {
			rr.canRead, rr.canWrite = true, true
		} else if wsID != "" && h.cfg.Resolver != nil {
			d, err := h.cfg.Resolver.Resolve(ctx, c.Principal, tenancy.ResourceRef{WorkspaceID: wsID})
			if err != nil {
				return nil, err
			}
			rr.canRead = d.CanRead
			rr.canWrite = d.CanWrite
		} else if mode == "shared" {
			rr.canRead, rr.canWrite = true, true
		}
	}
	return rr, nil
}

type roomErr struct {
	code int
	msg  string
}

func (e *roomErr) Error() string    { return e.msg }
func (e *roomErr) GatewayCode() int { return e.code }

func (h *Hub) handleCollabSync(c *ClientConn, env *protocol.Envelope) {
	if h.cfg.Rooms == nil {
		h.sendResponse(c, env.RequestID, 50301, "collab room manager not configured", nil, nil)
		return
	}
	pm := payloadMap(env.Payload)
	rr, err := h.resolveRoom(c.ctx, c, pm)
	if err != nil {
		h.sendResponse(c, env.RequestID, codeFromErr(err), err.Error(), nil, nil)
		return
	}
	if !rr.canRead {
		h.sendResponse(c, env.RequestID, protocol.CodeTenantForbidden, "session read permission denied", nil, map[string]any{"reason": "TENANT_FORBIDDEN"})
		return
	}
	// Register peer presence in room before handling so live broadcasts find it.
	isNewPeer := h.joinRoom(c, rr)
	if isNewPeer {
		// Send cached awareness snapshots of existing peers so late joiner sees cursors immediately.
		h.roomsMu.Lock()
		var cached []struct {
			from string
			bin  []byte
			rr   resolvedRoom
		}
		if st := h.rooms[rr.canonical]; st != nil {
			for otherID, sub := range st.peers {
				if otherID != c.ID && len(sub.lastAwareness) > 0 {
					cached = append(cached, struct {
						from string
						bin  []byte
						rr   resolvedRoom
					}{from: otherID, bin: append([]byte(nil), sub.lastAwareness...), rr: resolvedRoom{label: rr.label, sessionID: rr.sessionID, agentID: rr.agentID}})
				}
			}
		}
		h.roomsMu.Unlock()
		for _, ca := range cached {
			h.sendEnvelope(c, protocol.Envelope{
				Type:    string(protocol.MsgCollabAwareness),
				Channel: protocol.ChannelCollab,
				Payload: mustRaw(map[string]any{"room_key": ca.rr.label, "session_id": ca.rr.sessionID, "agent_id": ca.rr.agentID, "client_id": ca.from}),
				Bin:     ca.bin,
			})
		}
		h.broadcastPresence(rr.canonical)
	}

	res, err := h.cfg.Rooms.HandleYjsSync(c.ctx, rr.canonical, env.Bin, rr.canWrite)
	if err != nil {
		if errors.Is(err, collab.ErrViewerWriteForbidden) {
			h.sendResponse(c, env.RequestID, protocol.CodeTenantForbidden, "viewer cannot write draft sync", nil, map[string]any{"reason": "VIEWER_READ_ONLY"})
			return
		}
		h.sendResponse(c, env.RequestID, codeFromErr(err), err.Error(), nil, nil)
		return
	}
	basePayload := map[string]any{"room_key": rr.label, "session_id": rr.sessionID, "agent_id": rr.agentID}
	if v, ok := pm["schema_version"]; ok {
		basePayload["schema_version"] = v
	}
	if len(res.Reply) > 0 {
		h.sendEnvelope(c, protocol.Envelope{Type: string(protocol.MsgCollabSync), Channel: protocol.ChannelCollab, RequestID: env.RequestID, Payload: mustRaw(basePayload), Bin: res.Reply})
	}
	if len(res.Delta) > 0 {
		h.broadcastToRoomPeers(rr.canonical, c.ID, func(peerSub *peerRoomSub) protocol.Envelope {
			p := map[string]any{"room_key": peerSub.label, "session_id": peerSub.sessionID, "agent_id": peerSub.agentID}
			if v, ok := pm["schema_version"]; ok {
				p["schema_version"] = v
			}
			return protocol.Envelope{Type: string(protocol.MsgCollabSync), Channel: protocol.ChannelCollab, Payload: mustRaw(p), Bin: res.Delta}
		})
	}
}

func (h *Hub) handleCollabAwareness(c *ClientConn, env *protocol.Envelope) {
	pm := payloadMap(env.Payload)
	rr, err := h.resolveRoom(c.ctx, c, pm)
	if err != nil {
		h.sendResponse(c, env.RequestID, codeFromErr(err), err.Error(), nil, nil)
		return
	}
	// viewer is allowed to send awareness (CanRead required, CanWrite not required).
	if !rr.canRead {
		h.sendResponse(c, env.RequestID, protocol.CodeTenantForbidden, "room read permission denied", nil, nil)
		return
	}
	if len(env.Bin) == 0 || len(env.Bin) > 64<<10 {
		return
	}
	isNewPeer := h.joinRoom(c, rr)

	c.roomsMu.Lock()
	if sub, ok := c.rooms[rr.canonical]; ok {
		sub.lastAwareness = append([]byte(nil), env.Bin...)
		sub.lastEditMs = time.Now().UnixMilli()
	}
	c.roomsMu.Unlock()

	h.roomsMu.Lock()
	nowMs := time.Now().UnixMilli()
	if st := h.rooms[rr.canonical]; st != nil {
		if sub, ok := st.peers[c.ID]; ok {
			sub.lastAwareness = append(sub.lastAwareness[:0], env.Bin...)
			sub.lastEditMs = nowMs
		}
	}
	h.roomsMu.Unlock()

	clientID := strField(pm, "client_id")
	if clientID == "" {
		clientID = c.ID
	}
	h.broadcastToRoomPeers(rr.canonical, c.ID, func(peerSub *peerRoomSub) protocol.Envelope {
		return protocol.Envelope{
			Type:    string(protocol.MsgCollabAwareness),
			Channel: protocol.ChannelCollab,
			Payload: mustRaw(map[string]any{"room_key": peerSub.label, "session_id": peerSub.sessionID, "agent_id": peerSub.agentID, "client_id": clientID}),
			Bin:     env.Bin,
		}
	})
	if isNewPeer {
		h.broadcastPresence(rr.canonical)
	}
}

func (h *Hub) joinRoom(c *ClientConn, rr *resolvedRoom) bool {
	c.roomsMu.Lock()
	_, alreadyInC := c.rooms[rr.canonical]
	if !alreadyInC {
		c.rooms[rr.canonical] = &peerRoomSub{canonicalRoomKey: rr.canonical, label: rr.label, sessionID: rr.sessionID, agentID: rr.agentID}
	}
	c.roomsMu.Unlock()

	h.roomsMu.Lock()
	defer h.roomsMu.Unlock()
	st := h.rooms[rr.canonical]
	if st == nil {
		st = &roomState{peers: make(map[string]*peerRoomSub)}
		h.rooms[rr.canonical] = st
	}
	_, existed := st.peers[c.ID]
	st.peers[c.ID] = &peerRoomSub{canonicalRoomKey: rr.canonical, label: rr.label, sessionID: rr.sessionID, agentID: rr.agentID}
	return !alreadyInC || !existed
}

func (h *Hub) leaveRoom(c *ClientConn, canonicalRoomKey string) {
	h.roomsMu.Lock()
	st := h.rooms[canonicalRoomKey]
	if st == nil {
		h.roomsMu.Unlock()
		return
	}
	delete(st.peers, c.ID)
	empty := len(st.peers) == 0
	if empty {
		delete(h.rooms, canonicalRoomKey)
	}
	h.roomsMu.Unlock()
	if !empty {
		h.broadcastPresence(canonicalRoomKey)
	}
}

func (h *Hub) broadcastToRoomPeers(canonicalRoomKey, exceptConnID string, makeEnv func(*peerRoomSub) protocol.Envelope) {
	type target struct {
		c   *ClientConn
		sub *peerRoomSub
	}
	h.roomsMu.RLock()
	st := h.rooms[canonicalRoomKey]
	var targets []target
	if st != nil {
		h.mu.RLock()
		for connID, sub := range st.peers {
			if connID == exceptConnID {
				continue
			}
			if c := h.conns[connID]; c != nil {
				cp := *sub
				targets = append(targets, target{c: c, sub: &cp})
			}
		}
		h.mu.RUnlock()
	}
	h.roomsMu.RUnlock()
	for _, t := range targets {
		env := makeEnv(t.sub)
		h.sendEnvelope(t.c, env)
	}
}

func (h *Hub) broadcastPresence(canonicalRoomKey string) {
	nowMs := time.Now().UnixMilli()
	h.roomsMu.RLock()
	st := h.rooms[canonicalRoomKey]
	if st == nil {
		h.roomsMu.RUnlock()
		return
	}
	h.roomsMu.RUnlock()

	// Build per-user deduped presence list.
	type userAgg struct {
		p       protocol.PresenceParticipant
		editing bool
	}
	byUser := map[string]*userAgg{}
	var order []string
	var sessID string
	type pair struct {
		id  string
		sub *peerRoomSub
		c   *ClientConn
	}
	h.roomsMu.RLock()
	st = h.rooms[canonicalRoomKey]
	var pairs []pair
	if st != nil {
		h.mu.RLock()
		for id, sub := range st.peers {
			if c := h.conns[id]; c != nil {
				cp := *sub
				pairs = append(pairs, pair{id: id, sub: &cp, c: c})
			}
		}
		h.mu.RUnlock()
	}
	h.roomsMu.RUnlock()
	for _, pr := range pairs {
		if sessID == "" {
			sessID = pr.sub.sessionID
		}
		state := "online"
		isEditing := pr.sub.lastEditMs > 0 && nowMs-pr.sub.lastEditMs < 5000
		if isEditing {
			state = "editing"
		}
		ua, ok := byUser[pr.c.Principal.UserID]
		if !ok {
			name := pr.c.Principal.UserID
			if h.cfg.DisplayNameFor != nil {
				name = h.cfg.DisplayNameFor(context.Background(), pr.c.Principal.UserID)
			}
			ua = &userAgg{p: protocol.PresenceParticipant{UserID: pr.c.Principal.UserID, DisplayName: name, State: state}}
			byUser[pr.c.Principal.UserID] = ua
			order = append(order, pr.c.Principal.UserID)
		}
		if isEditing {
			ua.editing = true
			ua.p.State = "editing"
		} else if !ua.editing {
			ua.p.State = "online"
		}
	}
	users := make([]protocol.PresenceParticipant, 0, len(order))
	for _, uid := range order {
		users = append(users, byUser[uid].p)
	}
	// Build recipients by room label (peers sharing same label can share one payload, but easiest per-peer).
	h.roomsMu.RLock()
	st = h.rooms[canonicalRoomKey]
	if st == nil {
		h.roomsMu.RUnlock()
		return
	}
	h.mu.RLock()
	targets := make([]struct {
		c   *ClientConn
		lbl string
	}, 0, len(st.peers))
	for id, sub := range st.peers {
		if c := h.conns[id]; c != nil {
			targets = append(targets, struct {
				c   *ClientConn
				lbl string
			}{c: c, lbl: sub.label})
		}
	}
	h.mu.RUnlock()
	h.roomsMu.RUnlock()

	for _, t := range targets {
		env := protocol.Envelope{
			Type:    string(protocol.MsgPresenceState),
			Channel: protocol.ChannelPresence,
			Payload: mustRaw(map[string]any{"session_id": sessID, "room_key": t.lbl, "users": users}),
		}
		h.sendEnvelope(t.c, env)
	}
}
