package delivery

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"

	"github.com/simiooo/kimimi-gateway/internal/upstream"
)

type upstreamAdapter struct {
	client *upstream.Client
}

// NewUpstreamAdapter adapts the shipped *upstream.Client to UpstreamPutter. The
// adapter sends raw bodyJSON bytes verbatim for PUT and returns the parsed
// envelope together with HTTP status and raw body so callers can distinguish
// explicit 4xx rejections from transport errors.
func NewUpstreamAdapter(client *upstream.Client) UpstreamPutter {
	return &upstreamAdapter{client: client}
}

func (a *upstreamAdapter) PutPrompt(ctx context.Context, sessionID, upstreamPromptID string, bodyJSON []byte) (UpstreamCallResult, error) {
	if a == nil || a.client == nil {
		return UpstreamCallResult{}, fmt.Errorf("delivery: upstream adapter is nil")
	}
	path := fmt.Sprintf("/sessions/%s/prompts/%s", url.PathEscape(sessionID), url.PathEscape(upstreamPromptID))
	resp, err := a.client.DoWithOptions(ctx, http.MethodPut, path, bodyJSON, nil, upstream.RequestOptions{RetrySafe: false})
	return convertResponse(resp, err)
}

func (a *upstreamAdapter) GetPrompts(ctx context.Context, sessionID string) (UpstreamCallResult, error) {
	if a == nil || a.client == nil {
		return UpstreamCallResult{}, fmt.Errorf("delivery: upstream adapter is nil")
	}
	path := fmt.Sprintf("/sessions/%s/prompts", url.PathEscape(sessionID))
	resp, err := a.client.Do(ctx, http.MethodGet, path, nil, nil)
	return convertResponse(resp, err)
}

func (a *upstreamAdapter) GetRecentTurns(ctx context.Context, sessionID, agentID string, pageSize int) (UpstreamCallResult, error) {
	if a == nil || a.client == nil {
		return UpstreamCallResult{}, fmt.Errorf("delivery: upstream adapter is nil")
	}
	if agentID == "" {
		agentID = "main"
	}
	if pageSize <= 0 {
		pageSize = 20
	}
	path := fmt.Sprintf("/sessions/%s/agents/%s/turns?page_size=%s",
		url.PathEscape(sessionID), url.PathEscape(agentID), strconv.Itoa(pageSize))
	resp, err := a.client.Do(ctx, http.MethodGet, path, nil, nil)
	return convertResponse(resp, err)
}

func (a *upstreamAdapter) AbortPrompt(ctx context.Context, sessionID, upstreamPromptID string) (UpstreamCallResult, error) {
	if a == nil || a.client == nil {
		return UpstreamCallResult{}, fmt.Errorf("delivery: upstream adapter is nil")
	}
	path := fmt.Sprintf("/sessions/%s/prompts/%s:abort", url.PathEscape(sessionID), url.PathEscape(upstreamPromptID))
	resp, err := a.client.Do(ctx, http.MethodPost, path, nil, nil)
	return convertResponse(resp, err)
}

func convertResponse(resp *upstream.UpstreamResponse, err error) (UpstreamCallResult, error) {
	if err != nil {
		return UpstreamCallResult{}, err
	}
	if resp == nil {
		return UpstreamCallResult{}, nil
	}
	out := UpstreamCallResult{
		HTTPStatus: resp.HTTPStatus,
		Code:       resp.Code,
		Msg:        resp.Msg,
		RawBody:    resp.RawBody,
	}
	data := resp.Data
	if len(data) > 0 && !bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		var m map[string]any
		if json.Unmarshal(data, &m) == nil {
			out.Data = m
		}
	}
	return out, nil
}
