package gatewayws

import (
	"context"

	"github.com/simiooo/kimimi-gateway/internal/sync"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/protocol"
)

type syncBridgeAdapter struct {
	engine *sync.Engine
}

// NewSyncBridgeAdapter wraps *sync.Engine as gatewayws.SyncBridge.
func NewSyncBridgeAdapter(engine *sync.Engine) SyncBridge {
	return &syncBridgeAdapter{engine: engine}
}

func convertSyncFrames(in []sync.Frame) []OutFrame {
	out := make([]OutFrame, 0, len(in))
	for _, f := range in {
		ch := protocol.Channel(f.Channel)
		if ch == "" {
			ch = protocol.ChannelSync
		}
		out = append(out, OutFrame{Type: f.Type, Channel: ch, RequestID: f.RequestID, Payload: f.Payload})
	}
	return out
}

func (a *syncBridgeAdapter) HandleSubSync(ctx context.Context, p tenancy.Principal, clientID string, payload map[string]any) ([]OutFrame, error) {
	frames, err := a.engine.HandleSubSync(ctx, p, clientID, payload)
	if err != nil {
		return nil, err
	}
	return convertSyncFrames(frames), nil
}

func (a *syncBridgeAdapter) HandleUnsub(clientID string, payload map[string]any) error {
	a.engine.HandleUnsub(clientID, payload)
	return nil
}

func (a *syncBridgeAdapter) HandleDigest(ctx context.Context, p tenancy.Principal, clientID string, payload map[string]any) (OutFrame, error) {
	f, err := a.engine.HandleDigest(ctx, p, payload)
	if err != nil {
		return OutFrame{}, err
	}
	list := convertSyncFrames([]sync.Frame{f})
	if len(list) == 0 {
		return OutFrame{Type: "digest_ack", Channel: protocol.ChannelSync, Payload: map[string]any{"ok": true}}, nil
	}
	out := list[0]
	if out.Type == "" {
		out.Type = "digest_ack"
	}
	out.Channel = protocol.ChannelSync
	return out, nil
}

func (a *syncBridgeAdapter) RemoveClient(clientID string) {
	a.engine.RemoveClient(clientID)
}

// RevokeSyncAccess delegates ACL revocation to sync engine.
func (a *syncBridgeAdapter) RevokeSyncAccess(userID, workspaceID, sessionID string) int {
	return a.engine.RevokeAccess(userID, workspaceID, sessionID)
}

// IngestUpstreamFrame forwards upstream frames into the sync engine journal.
func (a *syncBridgeAdapter) IngestUpstreamFrame(sessionID, agentID string, rawFrame []byte) error {
	return a.engine.IngestUpstreamFrame(sessionID, agentID, rawFrame)
}
