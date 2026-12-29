package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"

	"github.com/simiooo/kimimi-gateway/internal/autorecover"
	"github.com/simiooo/kimimi-gateway/internal/upstream"
)

// upstreamAutoRecoverBridge implements autorecover.UpstreamBridge over the
// shared upstream HTTP client.
type upstreamAutoRecoverBridge struct {
	client *upstream.Client
}

var _ autorecover.UpstreamBridge = (*upstreamAutoRecoverBridge)(nil)

func (b *upstreamAutoRecoverBridge) ContinueSession(ctx context.Context, sessionID string) (statusCode int, code int, err error) {
	if b == nil || b.client == nil {
		return 0, 0, errors.New("autorecover bridge: upstream client not configured")
	}
	resp, err := b.client.Do(ctx, http.MethodPost, "/sessions/"+url.PathEscape(sessionID)+":continue", []byte("{}"), nil)
	if err != nil {
		return 0, 0, err
	}
	if resp == nil {
		return 0, 0, errors.New("autorecover bridge: empty continue response")
	}
	return resp.HTTPStatus, resp.Code, nil
}

func (b *upstreamAutoRecoverBridge) PutPrompt(ctx context.Context, sessionID, upstreamPromptID string, bodyJSON []byte) (statusCode int, code int, err error) {
	if b == nil || b.client == nil {
		return 0, 0, errors.New("autorecover bridge: upstream client not configured")
	}
	resp, err := b.client.PutPrompt(ctx, sessionID, upstreamPromptID, bodyJSON)
	if err != nil {
		return 0, 0, err
	}
	if resp == nil {
		return 0, 0, errors.New("autorecover bridge: empty put prompt response")
	}
	return resp.HTTPStatus, resp.Code, nil
}

func (b *upstreamAutoRecoverBridge) CompactSession(ctx context.Context, sessionID, promptID, instruction string) (statusCode int, code int, ackPromptID string, err error) {
	if b == nil || b.client == nil {
		return 0, 0, "", errors.New("autorecover bridge: upstream client not configured")
	}
	body, mErr := json.Marshal(map[string]any{
		"prompt_id":   promptID,
		"instruction": instruction,
	})
	if mErr != nil {
		return 0, 0, "", mErr
	}
	resp, err := b.client.Do(ctx, http.MethodPost, "/sessions/"+url.PathEscape(sessionID)+":compact", body, nil)
	if err != nil {
		return 0, 0, "", err
	}
	if resp == nil {
		return 0, 0, "", errors.New("autorecover bridge: empty compact response")
	}
	if len(resp.Data) > 0 && string(resp.Data) != "null" {
		var data struct {
			AcceptedAs string `json:"accepted_as"`
			PromptID   string `json:"prompt_id"`
		}
		if json.Unmarshal(resp.Data, &data) == nil {
			ackPromptID = data.PromptID
		}
	}
	return resp.HTTPStatus, resp.Code, ackPromptID, nil
}

func (b *upstreamAutoRecoverBridge) SessionRuntimeSnapshot(ctx context.Context, sessionID string) (autorecover.RuntimeSnapshot, error) {
	if b == nil || b.client == nil {
		return autorecover.RuntimeSnapshot{}, errors.New("autorecover bridge: upstream client not configured")
	}
	resp, err := b.client.Do(ctx, http.MethodGet, "/sessions/"+url.PathEscape(sessionID), nil, nil)
	if err != nil {
		return autorecover.RuntimeSnapshot{}, err
	}
	if resp == nil {
		return autorecover.RuntimeSnapshot{}, errors.New("autorecover bridge: empty session response")
	}
	if resp.HTTPStatus < 200 || resp.HTTPStatus >= 300 || resp.Code != 0 {
		return autorecover.RuntimeSnapshot{}, fmt.Errorf("autorecover bridge: session snapshot failed http=%d code=%d msg=%s", resp.HTTPStatus, resp.Code, resp.Msg)
	}
	var data map[string]any
	if len(resp.Data) > 0 && string(resp.Data) != "null" {
		if err := json.Unmarshal(resp.Data, &data); err != nil {
			return autorecover.RuntimeSnapshot{}, fmt.Errorf("autorecover bridge: decode session snapshot: %w", err)
		}
	}
	snap := autorecover.RuntimeSnapshot{Writable: true}
	if data == nil {
		return snap, nil
	}
	if v, ok := data["busy"].(bool); ok {
		snap.Busy = v
	}
	if v, ok := data["compacting"].(bool); ok {
		snap.Compacting = v
	}
	if v, ok := data["pending_compaction"].(bool); ok {
		snap.PendingCompaction = v
	}
	if activity, ok := data["activity"].(string); ok {
		if activity == "turn" || activity == "background" {
			snap.Busy = true
		}
	}
	if v, ok := data["writable"].(bool); ok {
		snap.Writable = v
	}
	if access, ok := data["session_access"].(map[string]any); ok {
		if v, ok := access["writable"].(bool); ok {
			snap.Writable = v
		}
	}
	if v, ok := data["server_id"].(string); ok {
		snap.ServerID = v
	}
	return snap, nil
}
