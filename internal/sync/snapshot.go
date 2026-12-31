package sync

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"

	"github.com/simiooo/kimimi-gateway/internal/upstream"
)

// SnapshotData is the upstream state materialized for a sync.snapshot frame.
type SnapshotData struct {
	Turns      []map[string]any
	States     map[string]any
	LastTurnID string
	HasMore    bool
}

// SnapshotLoader fetches the current turn list and state bundles for a channel.
// Tests inject fakes; production uses NewHTTPSnapshotLoader.
type SnapshotLoader func(ctx context.Context, sessionID, agentID string) (SnapshotData, error)

// UpstreamDoer is the narrow REST boundary used by the default snapshot
// loader (satisfied by *upstream.Client).
type UpstreamDoer interface {
	Do(ctx context.Context, method, path string, body []byte, extraHeaders map[string]string) (*upstream.UpstreamResponse, error)
}

// NewHTTPSnapshotLoader builds the default loader against kap-server REST:
// GET /sessions/{sid}/agents/{aid}/turns?page_size=N plus GET /sessions/{sid}
// for the session state bundle.
func NewHTTPSnapshotLoader(doer UpstreamDoer, pageSize int) SnapshotLoader {
	if pageSize <= 0 {
		pageSize = 50
	}
	if pageSize > 200 {
		pageSize = 200
	}
	return func(ctx context.Context, sessionID, agentID string) (SnapshotData, error) {
		data := SnapshotData{
			Turns:  []map[string]any{},
			States: map[string]any{},
		}
		if doer == nil {
			return data, nil
		}
		turnsPath := "/sessions/" + url.PathEscape(sessionID) + "/agents/" + url.PathEscape(agentID) +
			"/turns?page_size=" + strconv.Itoa(pageSize)
		resp, err := doer.Do(ctx, "GET", turnsPath, nil, nil)
		if err != nil {
			return data, fmt.Errorf("sync: load turns snapshot: %w", err)
		}
		if resp == nil {
			return data, fmt.Errorf("sync: load turns snapshot: empty response")
		}
		if resp.Code != 0 {
			return data, fmt.Errorf("sync: load turns snapshot: upstream code %d: %s", resp.Code, resp.Msg)
		}
		var page struct {
			Turns   []map[string]any `json:"turns"`
			HasMore bool             `json:"has_more"`
		}
		if len(resp.Data) > 0 {
			if err := json.Unmarshal(resp.Data, &page); err != nil {
				return data, fmt.Errorf("sync: decode turns snapshot: %w", err)
			}
		}
		if page.Turns != nil {
			data.Turns = page.Turns
		}
		data.HasMore = page.HasMore
		for i := len(data.Turns) - 1; i >= 0; i-- {
			if id := stringVal(data.Turns[i]["turn_id"]); id != "" {
				data.LastTurnID = id
				break
			}
		}

		// Best-effort session state bundle; failure must not block the snapshot.
		if resp, err := doer.Do(ctx, "GET", "/sessions/"+url.PathEscape(sessionID), nil, nil); err == nil &&
			resp != nil && resp.Code == 0 && len(resp.Data) > 0 {
			var session map[string]any
			if json.Unmarshal(resp.Data, &session) == nil && session != nil {
				data.States["session"] = session
			}
		}

		// Best-effort current context usage and waiting prompt queue so cold-start
		// snapshots recover state that upstream only pushes on change.
		q := url.Values{}
		q.Set("agent_id", agentID)
		if resp, err := doer.Do(ctx, "GET", "/sessions/"+url.PathEscape(sessionID)+"/context/summary?"+q.Encode(), nil, nil); err == nil &&
			resp != nil && resp.Code == 0 && len(resp.Data) > 0 {
			var summary struct {
				Tokens struct {
					Used int64 `json:"used"`
					Max  int64 `json:"max"`
				} `json:"tokens"`
			}
			if json.Unmarshal(resp.Data, &summary) == nil {
				ctxState := map[string]any{"context_tokens": summary.Tokens.Used}
				if summary.Tokens.Max > 0 {
					ctxState["max_context_tokens"] = summary.Tokens.Max
				}
				data.States["context"] = ctxState
			}
		}
		if resp, err := doer.Do(ctx, "GET", "/sessions/"+url.PathEscape(sessionID)+"/prompts", nil, nil); err == nil &&
			resp != nil && resp.Code == 0 && len(resp.Data) > 0 {
			var prompts map[string]any
			if json.Unmarshal(resp.Data, &prompts) == nil && prompts != nil {
				queueState := map[string]any{
					"inputs": prompts["queued"],
				}
				if active, ok := prompts["active"]; ok && active != nil {
					queueState["active_prompt"] = active
				}
				if prompts["queued"] == nil {
					queueState["inputs"] = []any{}
				}
				data.States["queue"] = queueState
			}
		}
		return data, nil
	}
}

func emptySnapshotLoader(_ context.Context, _, _ string) (SnapshotData, error) {
	return SnapshotData{Turns: []map[string]any{}, States: map[string]any{}}, nil
}
