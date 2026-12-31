package sessions

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/internal/upstream"
	"github.com/simiooo/kimimi-gateway/protocol"
)

func rawOrEmpty(resp *upstream.UpstreamResponse) json.RawMessage {
	if resp == nil || len(bytes.TrimSpace(resp.Data)) == 0 {
		return json.RawMessage(`{}`)
	}
	return resp.Data
}

func (s *Service) proxySessionGet(ctx context.Context, p tenancy.Principal, sessionID, upstreamPath string, query url.Values) (json.RawMessage, error) {
	if sessionID == "" {
		return nil, invalidInputf("session_id is required")
	}
	if _, err := s.authorizeSession(ctx, p, sessionID, allowedRead); err != nil {
		return nil, err
	}
	path := upstreamPath
	if enc := query.Encode(); enc != "" {
		path += "?" + enc
	}
	resp, err := s.doUpstream(ctx, http.MethodGet, path, nil, nil)
	if err != nil {
		return nil, err
	}
	return rawOrEmpty(resp), nil
}

// GetContextSummary proxies GET /sessions/{sid}/context/summary.
func (s *Service) GetContextSummary(ctx context.Context, p tenancy.Principal, sessionID, agentID string) (json.RawMessage, error) {
	q := url.Values{}
	if agentID != "" {
		q.Set("agent_id", agentID)
	}
	return s.proxySessionGet(ctx, p, sessionID,
		"/sessions/"+url.PathEscape(sessionID)+"/context/summary", q)
}

// ListPrompts proxies GET /sessions/{sid}/prompts (active + queued prompts).
func (s *Service) ListPrompts(ctx context.Context, p tenancy.Principal, sessionID string) (json.RawMessage, error) {
	return s.proxySessionGet(ctx, p, sessionID,
		"/sessions/"+url.PathEscape(sessionID)+"/prompts", url.Values{})
}

// GetSessionMedia proxies GET /sessions/{sid}/media/{file_id} raw media stream.
func (s *Service) GetSessionMedia(ctx context.Context, p tenancy.Principal, sessionID, fileID, rangeHeader, ifNoneMatch string) (*ExportStream, error) {
	if strings.TrimSpace(fileID) == "" {
		return nil, invalidInputf("file_id is required")
	}
	if _, err := s.authorizeSession(ctx, p, sessionID, allowedRead); err != nil {
		return nil, err
	}
	extra := map[string]string{}
	if strings.TrimSpace(rangeHeader) != "" {
		extra["Range"] = rangeHeader
	}
	if strings.TrimSpace(ifNoneMatch) != "" {
		extra["If-None-Match"] = ifNoneMatch
	}
	resp, err := s.upstream.Do(ctx, http.MethodGet, "/sessions/"+url.PathEscape(sessionID)+"/media/"+url.PathEscape(fileID), nil, extra)
	if err != nil {
		return nil, err
	}
	if resp == nil {
		return nil, errors.New("sessions: upstream returned nil response")
	}
	if resp.HTTPStatus >= http.StatusBadRequest {
		return nil, &UpstreamError{
			HTTPStatus: resp.HTTPStatus,
			Code:       resp.Code,
			Msg:        resp.Msg,
			RequestID:  resp.RequestID,
			Data:       resp.Data,
		}
	}
	status := resp.HTTPStatus
	if status == 0 {
		status = http.StatusOK
	}
	hdr := http.Header{}
	if resp.Header != nil {
		hdr = resp.Header.Clone()
	}
	return &ExportStream{
		StatusCode: status,
		Header:     hdr,
		Body:       io.NopCloser(bytes.NewReader(resp.RawBody)),
	}, nil
}

// GetContextItems proxies GET /sessions/{sid}/context/items.
func (s *Service) GetContextItems(ctx context.Context, p tenancy.Principal, sessionID string, query url.Values) (json.RawMessage, error) {
	return s.proxySessionGet(ctx, p, sessionID,
		"/sessions/"+url.PathEscape(sessionID)+"/context/items", query)
}

// GetAgentTurns proxies GET /sessions/{sid}/agents/{aid}/turns.
func (s *Service) GetAgentTurns(ctx context.Context, p tenancy.Principal, sessionID, agentID string, query url.Values) (json.RawMessage, error) {
	if strings.TrimSpace(agentID) == "" {
		return nil, invalidInputf("agent_id is required")
	}
	return s.proxySessionGet(ctx, p, sessionID,
		"/sessions/"+url.PathEscape(sessionID)+"/agents/"+url.PathEscape(agentID)+"/turns", query)
}

// GetFileHistoryChanges proxies GET /sessions/{sid}/file-history/changes.
func (s *Service) GetFileHistoryChanges(ctx context.Context, p tenancy.Principal, sessionID string, query url.Values) (json.RawMessage, error) {
	return s.proxySessionGet(ctx, p, sessionID,
		"/sessions/"+url.PathEscape(sessionID)+"/file-history/changes", query)
}

// GetFileHistoryContent proxies GET /sessions/{sid}/file-history/content.
func (s *Service) GetFileHistoryContent(ctx context.Context, p tenancy.Principal, sessionID string, query url.Values) (json.RawMessage, error) {
	return s.proxySessionGet(ctx, p, sessionID,
		"/sessions/"+url.PathEscape(sessionID)+"/file-history/content", query)
}

// GetContextItem proxies GET /sessions/{sid}/context/items/{item_id}.
func (s *Service) GetContextItem(ctx context.Context, p tenancy.Principal, sessionID, itemID string, query url.Values) (json.RawMessage, error) {
	if strings.TrimSpace(itemID) == "" {
		return nil, invalidInputf("item_id is required")
	}
	return s.proxySessionGet(ctx, p, sessionID,
		"/sessions/"+url.PathEscape(sessionID)+"/context/items/"+url.PathEscape(itemID), query)
}

// ListSessionSkills proxies GET /sessions/{sid}/skills.
func (s *Service) ListSessionSkills(ctx context.Context, p tenancy.Principal, sessionID string) (json.RawMessage, error) {
	return s.proxySessionGet(ctx, p, sessionID,
		"/sessions/"+url.PathEscape(sessionID)+"/skills", url.Values{})
}

// ListSkills proxies GET /skills.
func (s *Service) ListSkills(ctx context.Context, p tenancy.Principal, query url.Values) (json.RawMessage, error) {
	if strings.TrimSpace(p.UserID) == "" {
		return nil, forbiddenf("unauthenticated")
	}
	path := "/skills"
	if enc := query.Encode(); enc != "" {
		path += "?" + enc
	}
	resp, err := s.doUpstream(ctx, http.MethodGet, path, nil, nil)
	if err != nil {
		return nil, err
	}
	return rawOrEmpty(resp), nil
}

// ListModels proxies GET /models.
func (s *Service) ListModels(ctx context.Context, p tenancy.Principal) (json.RawMessage, error) {
	if strings.TrimSpace(p.UserID) == "" {
		return nil, forbiddenf("unauthenticated")
	}
	resp, err := s.doUpstream(ctx, http.MethodGet, "/models", nil, nil)
	if err != nil {
		return nil, err
	}
	return rawOrEmpty(resp), nil
}

// ExportStream is a binary session export response ready to be streamed.
type ExportStream struct {
	StatusCode int
	Header     http.Header
	Body       io.ReadCloser
}

// ExportSession implements GET /api/v1/sessions/{session_id}/export. Upstream
// exposes POST /sessions/{session_id}/export (sessionExport.ts), so this
// method issues that POST with an empty body and streams the ZIP response.
func (s *Service) ExportSession(ctx context.Context, p tenancy.Principal, sessionID string) (*ExportStream, error) {
	if sessionID == "" {
		return nil, invalidInputf("session_id is required")
	}
	d, err := s.authorizeSession(ctx, p, sessionID, allowedRead)
	if err != nil {
		return nil, err
	}
	if !d.CanWrite {
		return nil, forbiddenf("write permission is required to export")
	}
	flags, found, ferr := s.getFlags(ctx, sessionID)
	if ferr != nil {
		return nil, ferr
	}
	if found && s.preparingActive(flags, s.nowMs()) {
		return nil, &ConflictDetailError{
			Code:   protocol.CodeMutationLocked,
			Status: http.StatusConflict,
			Reason: "SESSION_PREPARING_FORK",
			Msg:    "session is preparing fork and cannot be exported",
			Details: map[string]any{
				"reason": "SESSION_PREPARING_FORK",
			},
		}
	}
	if found && (flags.ArchivedByGateway || flags.UpstreamArchived) {
		return nil, &ConflictDetailError{
			Code:   protocol.CodeMutationLocked,
			Status: http.StatusConflict,
			Reason: "SESSION_ARCHIVED",
			Msg:    "session is archived and cannot be exported",
			Details: map[string]any{
				"reason": "SESSION_ARCHIVED",
			},
		}
	}
	if s.rawExport != nil && strings.TrimSpace(s.rawExport.BaseURL) != "" && s.rawExport.TokenSource != nil {
		return s.rawExportSession(ctx, sessionID)
	}
	resp, err := s.doUpstream(ctx, http.MethodPost, "/sessions/"+url.PathEscape(sessionID)+"/export", map[string]any{}, nil)
	if err != nil {
		return nil, err
	}
	hdr := http.Header{}
	if resp.Header != nil {
		hdr = resp.Header.Clone()
	}
	if hdr.Get("Content-Type") == "" {
		hdr.Set("Content-Type", "application/zip")
	}
	return &ExportStream{
		StatusCode: http.StatusOK,
		Header:     hdr,
		Body:       io.NopCloser(bytes.NewReader(resp.RawBody)),
	}, nil
}

func (s *Service) rawExportSession(ctx context.Context, sessionID string) (*ExportStream, error) {
	token, err := s.rawExport.TokenSource(ctx)
	if err != nil {
		return nil, fmt.Errorf("sessions: export token: %w", err)
	}
	base := strings.TrimRight(strings.TrimSpace(s.rawExport.BaseURL), "/")
	target := base + "/api/v1/sessions/" + url.PathEscape(sessionID) + "/export"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader([]byte("{}")))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	client := s.rawExport.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Minute}
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= http.StatusBadRequest {
		defer resp.Body.Close()
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		var env upstreamErrorEnvelope
		if json.Unmarshal(raw, &env) == nil && (env.Code != 0 || env.Msg != "") {
			return nil, &UpstreamError{
				HTTPStatus: resp.StatusCode,
				Code:       env.Code,
				Msg:        env.Msg,
				RequestID:  env.RequestID,
				Data:       env.Data,
			}
		}
		return nil, &UpstreamError{HTTPStatus: resp.StatusCode, Code: protocol.CodeInternalError, Msg: "export failed"}
	}
	return &ExportStream{StatusCode: resp.StatusCode, Header: resp.Header.Clone(), Body: resp.Body}, nil
}
