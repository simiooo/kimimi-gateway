package upstream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
)

// PromptReconcileResult is the outcome of ReconcilePrompt.
type PromptReconcileResult struct {
	Found            bool
	Location         string // "active" | "queued" | "turn" | "not_found"
	TurnID           string
	AgentID          string
	UpstreamPromptID string
}

const (
	PromptLocationActive   = "active"
	PromptLocationQueued   = "queued"
	PromptLocationTurn     = "turn"
	PromptLocationNotFound = "not_found"
)

// PutPrompt sends PUT /sessions/{sid}/prompts/{pid} using the exact bodyJSON
// bytes provided (never re-marshalled). The upstream prompt_id lives in the
// URL path and can be rotated without changing bodyJSON bytes.
func (c *Client) PutPrompt(ctx context.Context, sessionID, upstreamPromptID string, bodyJSON []byte) (*UpstreamResponse, error) {
	return c.PutPromptWithOptions(ctx, sessionID, upstreamPromptID, bodyJSON, false)
}

// PutPromptWithOptions is PutPrompt with control over RetrySafe (default off:
// the 401 token-refresh self-heal will not blindly replay this write unless the
// caller explicitly opts in).
func (c *Client) PutPromptWithOptions(ctx context.Context, sessionID, upstreamPromptID string, bodyJSON []byte, retrySafe bool) (*UpstreamResponse, error) {
	if sessionID == "" || upstreamPromptID == "" {
		return nil, errors.New("upstream: PutPrompt requires sessionID and upstreamPromptID")
	}
	if bodyJSON == nil {
		return nil, errors.New("upstream: PutPrompt requires fixed bodyJSON bytes")
	}
	path := fmt.Sprintf("/sessions/%s/prompts/%s", url.PathEscape(sessionID), url.PathEscape(upstreamPromptID))
	return c.DoWithOptions(ctx, http.MethodPut, path, bodyJSON, nil, RequestOptions{RetrySafe: retrySafe})
}

// AbortPrompt explicitly aborts an upstream prompt (including un-enqueued
// intake): POST /sessions/{sid}/prompts/{pid}:abort.
func (c *Client) AbortPrompt(ctx context.Context, sessionID, upstreamPromptID string) (*UpstreamResponse, error) {
	if sessionID == "" || upstreamPromptID == "" {
		return nil, errors.New("upstream: AbortPrompt requires sessionID and upstreamPromptID")
	}
	path := fmt.Sprintf("/sessions/%s/prompts/%s:abort", url.PathEscape(sessionID), url.PathEscape(upstreamPromptID))
	return c.Do(ctx, http.MethodPost, path, nil, nil)
}

// ReconcilePrompt checks whether upstreamPromptID is already known to upstream:
// first GET /sessions/{sid}/prompts (active/queued), then the latest turns page
// GET /sessions/{sid}/agents/{aid}/turns?page_size=20 (turn prompt_ids).
// prompAttempts is an in-memory 256-entry cache that resets on restart and
// caches aborted submissions as success, so reconciliation must use durable
// upstream state rather than trusting a blind retry.
func (c *Client) ReconcilePrompt(ctx context.Context, sessionID, agentID, upstreamPromptID string) (*PromptReconcileResult, error) {
	if sessionID == "" || upstreamPromptID == "" {
		return nil, errors.New("upstream: ReconcilePrompt requires sessionID and upstreamPromptID")
	}
	if agentID == "" {
		agentID = "main"
	}
	result := &PromptReconcileResult{
		AgentID:          agentID,
		UpstreamPromptID: upstreamPromptID,
		Location:         PromptLocationNotFound,
	}

	promptsResp, err := c.Do(ctx, http.MethodGet, fmt.Sprintf("/sessions/%s/prompts", url.PathEscape(sessionID)), nil, nil)
	if err != nil {
		return nil, err
	}
	if promptsResp.HTTPStatus < 200 || promptsResp.HTTPStatus >= 300 || promptsResp.Code != 0 {
		return nil, &APIError{HTTPStatus: promptsResp.HTTPStatus, Code: promptsResp.Code, Msg: promptsResp.Msg}
	}
	var promptList struct {
		Active *struct {
			PromptID string `json:"prompt_id"`
		} `json:"active"`
		Queued []struct {
			PromptID string `json:"prompt_id"`
		} `json:"queued"`
	}
	if len(promptsResp.Data) > 0 && string(promptsResp.Data) != "null" {
		if err := json.Unmarshal(promptsResp.Data, &promptList); err != nil {
			return nil, fmt.Errorf("upstream: decode prompt list: %w", err)
		}
	}
	if promptList.Active != nil && promptList.Active.PromptID == upstreamPromptID {
		result.Found = true
		result.Location = PromptLocationActive
		return result, nil
	}
	for _, q := range promptList.Queued {
		if q.PromptID == upstreamPromptID {
			result.Found = true
			result.Location = PromptLocationQueued
			return result, nil
		}
	}

	turnsResp, err := c.Do(ctx, http.MethodGet, fmt.Sprintf("/sessions/%s/agents/%s/turns?page_size=20", url.PathEscape(sessionID), url.PathEscape(agentID)), nil, nil)
	if err != nil {
		return nil, err
	}
	if turnsResp.HTTPStatus < 200 || turnsResp.HTTPStatus >= 300 || turnsResp.Code != 0 {
		return nil, &APIError{HTTPStatus: turnsResp.HTTPStatus, Code: turnsResp.Code, Msg: turnsResp.Msg}
	}
	var page struct {
		Turns []struct {
			TurnID    string   `json:"turn_id"`
			PromptIDs []string `json:"prompt_ids"`
		} `json:"turns"`
	}
	if len(turnsResp.Data) > 0 && string(turnsResp.Data) != "null" {
		if err := json.Unmarshal(turnsResp.Data, &page); err != nil {
			return nil, fmt.Errorf("upstream: decode turns page: %w", err)
		}
	}
	for _, turn := range page.Turns {
		for _, pid := range turn.PromptIDs {
			if pid == upstreamPromptID {
				result.Found = true
				result.Location = PromptLocationTurn
				result.TurnID = turn.TurnID
				return result, nil
			}
		}
	}
	return result, nil
}
