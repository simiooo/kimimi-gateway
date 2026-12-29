package sessions

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/simiooo/kimimi-gateway/internal/locks"
	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

// CreateSessionResult carries either the synchronous 200 payload or the async
// 202 payload for POST /api/v1/sessions.
type CreateSessionResult struct {
	Accepted bool
	Data     any
}

func adminDecision() tenancy.Decision {
	return tenancy.Decision{
		Allowed: true, Role: tenancy.RoleOwner, CanRead: true, CanWrite: true,
		CanManageMetadata: true, CanManageACL: true, IsAdminBypass: true,
		Reason: tenancy.ReasonAdminBypass,
	}
}

type upstreamSessionList struct {
	Items  []map[string]any `json:"items"`
	Groups []struct {
		WorkspaceID string           `json:"workspace_id"`
		Sessions    []map[string]any `json:"sessions"`
	} `json:"groups"`
	Total         int    `json:"total"`
	HasMore       bool   `json:"has_more"`
	NextPageToken string `json:"next_page_token"`
	NextBeforeID  string `json:"next_before_id"`
}

func (u *upstreamSessionList) allItems() []map[string]any {
	if len(u.Items) > 0 {
		return u.Items
	}
	var out []map[string]any
	for _, g := range u.Groups {
		for _, s := range g.Sessions {
			if stringField(s, "workspace_id") == "" && g.WorkspaceID != "" {
				s2 := cloneMap(s)
				s2["workspace_id"] = g.WorkspaceID
				out = append(out, s2)
			} else {
				out = append(out, s)
			}
		}
	}
	return out
}

func (s *Service) listCandidateWorkspaces(ctx context.Context) ([]string, error) {
	resp, err := s.doUpstream(ctx, http.MethodGet, "/workspaces", nil, nil)
	if err != nil {
		return nil, err
	}
	var payload struct {
		Items []map[string]any `json:"items"`
	}
	trimmed := strings.TrimSpace(string(resp.Data))
	if trimmed == "" {
		return nil, nil
	}
	if strings.HasPrefix(trimmed, "[") {
		var items []map[string]any
		if err := json.Unmarshal(resp.Data, &items); err != nil {
			return nil, fmt.Errorf("sessions: decode workspaces: %w", err)
		}
		payload.Items = items
	} else if err := json.Unmarshal(resp.Data, &payload); err != nil {
		return nil, fmt.Errorf("sessions: decode workspaces: %w", err)
	}
	ids := make([]string, 0, len(payload.Items))
	for _, it := range payload.Items {
		if id := stringField(it, "id"); id != "" {
			ids = append(ids, id)
		}
	}
	return ids, nil
}

const compositeTokenPrefix = "gw1:"

func encodeCompositeToken(tokens map[string]string) string {
	b, _ := json.Marshal(tokens)
	return compositeTokenPrefix + base64.RawURLEncoding.EncodeToString(b)
}

func decodeCompositeToken(raw string) (map[string]string, bool) {
	if !strings.HasPrefix(raw, compositeTokenPrefix) {
		return nil, false
	}
	b, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(raw, compositeTokenPrefix))
	if err != nil {
		return nil, false
	}
	out := map[string]string{}
	if err := json.Unmarshal(b, &out); err != nil {
		return nil, false
	}
	return out, true
}

func listQueryValues(opts ListOptions, workspaceID, pageToken string) url.Values {
	q := url.Values{}
	if workspaceID != "" {
		q.Set("workspace_id", workspaceID)
	}
	setIf := func(k, v string) {
		if v != "" {
			q.Set(k, v)
		}
	}
	setIf("archived", opts.Archived)
	setIf("archived_only", opts.ArchivedOnly)
	setIf("include_archive", opts.IncludeArchive)
	setIf("has_prompt", opts.HasPrompt)
	setIf("busy", opts.Busy)
	for _, a := range opts.Activity {
		if a != "" {
			q.Add("activity", a)
		}
	}
	setIf("updated_after", opts.UpdatedAfter)
	setIf("updated_before", opts.UpdatedBefore)
	setIf("query", opts.Query)
	setIf("sort", opts.Sort)
	setIf("view", opts.View)
	setIf("before_id", opts.BeforeID)
	setIf("after_id", opts.AfterID)
	setIf("page_size", opts.PageSize)
	setIf("page_token", pageToken)
	return q
}

// ListSessions implements GET /api/v1/sessions: upstream list proxy with
// non-admin visible-project intersection and per-session ACL filtering.
func (s *Service) ListSessions(ctx context.Context, p tenancy.Principal, opts ListOptions) (*SessionList, error) {
	result := &SessionList{Items: []map[string]any{}}
	if opts.WorkspaceID != "" && !p.IsAdmin() {
		visible, err := s.resolver.ShouldQueryUpstream(ctx, p, opts.WorkspaceID)
		if err != nil {
			return nil, err
		}
		if !visible {
			return result, nil
		}
	}

	type queryTarget struct {
		workspaceID string
		pageToken   string
	}
	var targets []queryTarget
	var tokenMap map[string]string
	if opts.WorkspaceID != "" || p.IsAdmin() {
		targets = []queryTarget{{workspaceID: opts.WorkspaceID, pageToken: opts.PageToken}}
	} else {
		candidates, err := s.listCandidateWorkspaces(ctx)
		if err != nil {
			return nil, err
		}
		visible, err := s.resolver.FilterVisibleWorkspaces(ctx, p, nil, candidates)
		if err != nil {
			return nil, err
		}
		if len(visible) == 0 {
			return result, nil
		}
		if opts.PageToken != "" {
			if decoded, ok := decodeCompositeToken(opts.PageToken); ok {
				tokenMap = decoded
			}
		}
		for _, ws := range visible {
			tok := ""
			if tokenMap != nil {
				tok = tokenMap[ws]
			} else if opts.PageToken != "" {
				tok = opts.PageToken
			}
			targets = append(targets, queryTarget{workspaceID: ws, pageToken: tok})
		}
	}

	nextTokens := map[string]string{}
	hasMore := false
	var nextBeforeID string
	seen := map[string]bool{}
	type candidate struct {
		raw map[string]any
		ws  string
	}
	var candidates []candidate
	for _, t := range targets {
		q := listQueryValues(opts, t.workspaceID, t.pageToken)
		path := "/sessions"
		if enc := q.Encode(); enc != "" {
			path += "?" + enc
		}
		resp, err := s.doUpstream(ctx, http.MethodGet, path, nil, nil)
		if err != nil {
			return nil, err
		}
		var page upstreamSessionList
		if err := decodeUpstreamData(resp, &page); err != nil {
			return nil, err
		}
		if page.HasMore {
			hasMore = true
		}
		if page.NextPageToken != "" {
			nextTokens[t.workspaceID] = page.NextPageToken
		}
		if page.NextBeforeID != "" {
			nextBeforeID = page.NextBeforeID
		}
		for _, item := range page.allItems() {
			sid := stringField(item, "id")
			if sid == "" {
				continue
			}
			if seen[sid] {
				continue
			}
			seen[sid] = true
			ws := stringField(item, "workspace_id")
			if ws == "" {
				ws = t.workspaceID
			}
			candidates = append(candidates, candidate{raw: item, ws: ws})
		}
	}

	nowMs := s.nowMs()
	type visibleItem struct {
		raw map[string]any
		id  string
		ws  string
		dec tenancy.Decision
	}
	items := make([]visibleItem, 0, len(candidates))
	for _, c := range candidates {
		if c.ws != "" {
			if err := s.upsertInheritedACL(ctx, stringField(c.raw, "id"), c.ws, nowMs); err != nil {
				return nil, err
			}
		}
		if archived, ok := boolField(c.raw, "archived"); ok {
			if err := s.setUpstreamArchived(ctx, stringField(c.raw, "id"), archived, nowMs); err != nil {
				return nil, err
			}
		}
		var d tenancy.Decision
		if p.IsAdmin() {
			d = adminDecision()
		} else {
			ref := tenancy.ResourceRef{WorkspaceID: c.ws, SessionID: stringField(c.raw, "id")}
			got, err := s.resolver.Resolve(ctx, p, ref)
			if err != nil {
				if errors.Is(err, tenancy.ErrNotFound) {
					continue
				}
				return nil, err
			}
			if !got.CanRead {
				continue
			}
			d = got
		}
		items = append(items, visibleItem{raw: c.raw, id: stringField(c.raw, "id"), ws: c.ws, dec: d})
	}

	ids := make([]string, 0, len(items))
	for _, it := range items {
		ids = append(ids, it.id)
	}
	reads, err := s.batchReadStates(ctx, p.UserID, ids)
	if err != nil {
		return nil, err
	}
	sideCounts, err := s.sideChatCounts(ctx, ids)
	if err != nil {
		return nil, err
	}

	out := make([]map[string]any, 0, len(items))
	for _, it := range items {
		flags, _, err := s.getFlags(ctx, it.id)
		if err != nil {
			return nil, err
		}
		var readPtr *readState
		if st, ok := reads[it.id]; ok {
			stCopy := st
			readPtr = &stCopy
		}
		merged := s.mergeSession(ctx, p, it.raw, &it.dec, readPtr, flags, sideCounts[it.id])
		if it.ws != "" {
			merged["workspace_id"] = it.ws
		}
		merged["visibility"] = s.loadACLVisibility(ctx, it.id, &it.dec)
		out = append(out, merged)
	}
	result.Items = out
	result.HasMore = hasMore
	if len(targets) == 1 && targets[0].pageToken == opts.PageToken && len(candidates) > 0 {
		if tok := nextTokens[targets[0].workspaceID]; tok != "" {
			result.PageToken = tok
		}
	} else if len(nextTokens) > 0 {
		result.PageToken = encodeCompositeToken(nextTokens)
	}
	result.NextBeforeID = nextBeforeID
	return result, nil
}

// GetSession implements GET /api/v1/sessions/{session_id}.
func (s *Service) GetSession(ctx context.Context, p tenancy.Principal, sessionID string) (map[string]any, error) {
	if sessionID == "" {
		return nil, invalidInputf("session_id is required")
	}
	var d tenancy.Decision
	var sess map[string]any
	d, err := s.resolver.Resolve(ctx, p, tenancy.ResourceRef{SessionID: sessionID})
	if err != nil {
		if !errors.Is(err, tenancy.ErrNotFound) {
			return nil, err
		}
		if p.IsAdmin() {
			return nil, fmt.Errorf("%w: %s", ErrSessionNotFound, sessionID)
		}
		sess, err = s.fetchSession(ctx, sessionID)
		if err != nil {
			return nil, err
		}
		ws := stringField(sess, "workspace_id")
		if ws == "" {
			return nil, fmt.Errorf("%w: %s", ErrSessionNotFound, sessionID)
		}
		if uerr := s.upsertInheritedACL(ctx, sessionID, ws, s.nowMs()); uerr != nil {
			return nil, uerr
		}
		d, err = s.resolver.Resolve(ctx, p, tenancy.ResourceRef{SessionID: sessionID, WorkspaceID: ws})
		if err != nil {
			if errors.Is(err, tenancy.ErrNotFound) {
				return nil, fmt.Errorf("%w: %s", ErrSessionNotFound, sessionID)
			}
			return nil, err
		}
		if !d.CanRead {
			return nil, forbiddenf("%s", d.Reason)
		}
	} else if !d.CanRead {
		return nil, forbiddenf("%s", d.Reason)
	}
	if sess == nil {
		sess, err = s.fetchSession(ctx, sessionID)
		if err != nil {
			return nil, err
		}
	}
	nowMs := s.nowMs()
	ws := stringField(sess, "workspace_id")
	if ws != "" {
		if err := s.upsertInheritedACL(ctx, sessionID, ws, nowMs); err != nil {
			return nil, err
		}
	}
	if archived, ok := boolField(sess, "archived"); ok {
		if err := s.setUpstreamArchived(ctx, sessionID, archived, nowMs); err != nil {
			return nil, err
		}
	}
	flags, _, err := s.getFlags(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	st, found, err := s.getReadState(ctx, p.UserID, sessionID)
	if err != nil {
		return nil, err
	}
	var readPtr *readState
	if found {
		readPtr = &st
	}
	counts, err := s.sideChatCounts(ctx, []string{sessionID})
	if err != nil {
		return nil, err
	}
	merged := s.mergeSession(ctx, p, sess, &d, readPtr, flags, counts[sessionID])
	merged["visibility"] = s.loadACLVisibility(ctx, sessionID, &d)
	if parent, forkedFrom, _, found, err := s.getSessionMetaExt(ctx, sessionID); err == nil && found {
		if parent != "" {
			if _, ok := merged["parent_session_id"]; !ok {
				merged["parent_session_id"] = parent
			}
		}
		if forkedFrom != "" {
			if _, ok := merged["forked_from_turn_id"]; !ok {
				merged["forked_from_turn_id"] = forkedFrom
			}
		}
	}
	return merged, nil
}

// CreateSession implements POST /api/v1/sessions with mandatory idempotency
// via draft_session_bindings.
func (s *Service) CreateSession(ctx context.Context, p tenancy.Principal, req CreateSessionRequest, idemKey string) (*CreateSessionResult, error) {
	idemKey = strings.TrimSpace(idemKey)
	draft := strings.TrimSpace(req.DraftULID)
	if draft == "" && idemKey == "" {
		return nil, ErrIdempotencyKeyRequired
	}
	if draft == "" {
		draft = deriveDraftULID(idemKey)
	}
	req.DraftULID = draft
	if req.WorkspaceID != "" {
		if _, err := s.authorizeWorkspace(ctx, p, req.WorkspaceID, allowedWrite); err != nil {
			return nil, err
		}
	} else if !p.IsAdmin() {
		return nil, forbiddenf("workspace_id is required for session creation")
	}
	reqHash := hashJSON(req)

	userID := p.UserID
	var row draftBinding
	isLeader := false
	nowMs := s.nowMs()
	for attempt := 0; attempt < 8; attempt++ {
		foundRow, found := draftBinding{}, false
		byDraft, ok1, err := s.getDraftBindingByDraft(ctx, userID, draft)
		if err != nil {
			return nil, err
		}
		if ok1 {
			foundRow, found = byDraft, true
		}
		if !found && idemKey != "" {
			byKey, ok2, err := s.getDraftBindingByKey(ctx, userID, idemKey)
			if err != nil {
				return nil, err
			}
			if ok2 {
				foundRow, found = byKey, true
			}
		}
		if found {
			if foundRow.RequestHash != "" && foundRow.RequestHash != reqHash {
				return nil, ErrIdempotencyKeyReused
			}
			if foundRow.DraftULID != draft {
				return nil, ErrIdempotencyKeyReused
			}
			row = foundRow
			switch foundRow.State {
			case "ready":
				var data CreateSessionData
				if foundRow.ResponseJSON != "" {
					if err := json.Unmarshal([]byte(foundRow.ResponseJSON), &data); err != nil {
						return nil, fmt.Errorf("sessions: decode stored create response: %w", err)
					}
				}
				if data.DraftULID == "" {
					data.DraftULID = draft
				}
				if data.State == "" {
					data.State = "created"
				}
				if data.SessionID == "" {
					data.SessionID = foundRow.SessionID
				}
				return &CreateSessionResult{Data: data}, nil
			case "failed":
				newJob := newID("job_")
				won, err := s.casDraftRetry(ctx, userID, draft, newJob, nowMs)
				if err != nil {
					return nil, err
				}
				if won {
					row = draftBinding{
						UserID:         userID,
						DraftULID:      draft,
						IdempotencyKey: idemKey,
						RequestHash:    reqHash,
						State:          "creating",
						WorkspaceID:    req.WorkspaceID,
						JobID:          newJob,
						CreatedAtMs:    nowMs,
						UpdatedAtMs:    nowMs,
					}
					isLeader = true
				} else {
					continue
				}
			default: // "creating" — wait for the leader below.
				isLeader = false
			}
			if isLeader {
				break
			}
			break
		}
		newJob := newID("job_")
		newRow := draftBinding{
			UserID:         userID,
			DraftULID:      draft,
			IdempotencyKey: idemKey,
			RequestHash:    reqHash,
			State:          "creating",
			WorkspaceID:    req.WorkspaceID,
			JobID:          newJob,
			CreatedAtMs:    nowMs,
			UpdatedAtMs:    nowMs,
		}
		inserted, err := s.insertDraftBinding(ctx, newRow)
		if err != nil {
			return nil, err
		}
		if inserted {
			row = newRow
			isLeader = true
			break
		}
		// Lost the insert race; loop to re-read the winning row.
	}
	if row.DraftULID == "" && !isLeader {
		// Re-read after races.
		foundRow, ok, err := s.getDraftBindingByDraft(ctx, userID, draft)
		if err != nil {
			return nil, err
		}
		if ok {
			row = foundRow
		}
	}
	if isLeader {
		job := row.JobID
		reqCopy := req
		reqCopy.DraftULID = ""
		started := s.goBackground(func() {
			s.runCreateBinding(userID, draft, job, reqCopy, p)
		})
		if !started {
			return nil, errors.New("sessions: service closed")
		}
	}

	pollErr := s.poll(ctx, s.createSyncWait, func() (bool, error) {
		cur, ok, err := s.getDraftBindingByDraft(ctx, userID, draft)
		if err != nil {
			return false, err
		}
		if !ok {
			return false, nil
		}
		row = cur
		switch cur.State {
		case "ready":
			return true, nil
		case "failed":
			return true, &UpstreamError{Code: cur.ErrorCode, Msg: cur.ErrorMessage}
		default:
			return false, nil
		}
	})
	if errors.Is(pollErr, errPollTimeout) {
		return &CreateSessionResult{
			Accepted: true,
			Data: CreateSessionAcceptedData{
				State:     "creating",
				DraftULID: draft,
				SessionID: row.SessionID,
				JobID:     row.JobID,
			},
		}, nil
	}
	if pollErr != nil {
		return nil, pollErr
	}
	if row.State == "ready" {
		var data CreateSessionData
		if row.ResponseJSON != "" {
			if err := json.Unmarshal([]byte(row.ResponseJSON), &data); err != nil {
				return nil, fmt.Errorf("sessions: decode create response: %w", err)
			}
		}
		if data.State == "" {
			data.State = "created"
		}
		if data.DraftULID == "" {
			data.DraftULID = draft
		}
		if data.SessionID == "" {
			data.SessionID = row.SessionID
		}
		return &CreateSessionResult{Data: data}, nil
	}
	return nil, fmt.Errorf("sessions: unexpected create binding state %q", row.State)
}

func (s *Service) runCreateBinding(userID, draft, jobID string, req CreateSessionRequest, p tenancy.Principal) {
	ctx, cancel := context.WithTimeout(s.bgCtx, 2*time.Minute)
	defer cancel()
	fail := func(err error) {
		if s.bgCtx.Err() != nil {
			return
		}
		code := upstreamCodeOf(err)
		msg := err.Error()
		_ = s.markDraftFailed(context.Background(), userID, draft, code, msg, s.nowMs())
	}
	resp, err := s.doUpstream(ctx, http.MethodPost, "/sessions", req, nil)
	if err != nil {
		fail(err)
		return
	}
	var sess map[string]any
	if err := decodeUpstreamData(resp, &sess); err != nil {
		fail(err)
		return
	}
	if sess == nil {
		sess = map[string]any{}
	}
	sid := stringField(sess, "id")
	if sid == "" {
		fail(errors.New("sessions: upstream create returned no session id"))
		return
	}
	ws := stringField(sess, "workspace_id")
	if ws == "" {
		ws = req.WorkspaceID
	}
	nowMs := s.nowMs()
	if ws != "" {
		_ = s.upsertInheritedACL(context.Background(), sid, ws, nowMs)
	}
	if archived, ok := boolField(sess, "archived"); ok {
		_ = s.setUpstreamArchived(context.Background(), sid, archived, nowMs)
	}
	sess["draft_ulid"] = draft
	sess["archived_by_gateway"] = false
	_ = s.setForkMeta(context.Background(), sid, "", "", nowMs)
	_ = p
	data := CreateSessionData{
		State:     "created",
		DraftULID: draft,
		SessionID: sid,
		Session:   sess,
	}
	raw, merr := json.Marshal(data)
	if merr != nil {
		fail(merr)
		return
	}
	if err := s.markDraftReady(context.Background(), userID, draft, sid, ws, string(raw), s.nowMs()); err != nil {
		if s.logger != nil {
			s.logger.Error("sessions: mark draft binding ready failed", "draft_ulid", draft, "err", err)
		}
	}
}

func canonicalJSON(v any) string {
	if v == nil {
		return "null"
	}
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprintf("%v", v)
	}
	return string(b)
}

func jsonEqual(a, b any) bool {
	return canonicalJSON(a) == canonicalJSON(b)
}

// UpdateProfile implements POST /api/v1/sessions/{session_id}/profile with L3
// field-level and L4 metadata optimistic version checks.
func (s *Service) UpdateProfile(ctx context.Context, p tenancy.Principal, sessionID string, req ProfileUpdateRequest) (*ProfileUpdateData, error) {
	if sessionID == "" {
		return nil, invalidInputf("session_id is required")
	}
	if req.Title != nil && strings.TrimSpace(*req.Title) == "" {
		return nil, invalidInputf("title must not be empty")
	}
	d, err := s.authorizeSession(ctx, p, sessionID, func(d tenancy.Decision) bool {
		return d.CanWrite || d.CanManageMetadata
	})
	if err != nil {
		return nil, err
	}
	unlock, err := s.keyedLock(ctx, "profile:"+sessionID)
	if err != nil {
		return nil, err
	}
	defer unlock()

	sess, err := s.fetchSession(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	nowMs := s.nowMs()
	flags, _, err := s.getFlags(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	currentTitle := stringField(sess, "title")
	currentMetadata := mapField(sess, "metadata")
	titleChanged := false
	if req.Title != nil {
		titleChanged = *req.Title != currentTitle
	}
	var metadataChanged bool
	if req.Metadata != nil {
		normalized := req.Metadata
		if currentMetadata == nil && len(normalized) == 0 {
			metadataChanged = false
		} else {
			metadataChanged = !jsonEqual(currentMetadata, normalized)
		}
	}

	if titleChanged || metadataChanged {
		if req.ExpectedMetadataRev != nil {
			expected := *req.ExpectedMetadataRev
			if titleChanged {
				if conflict := s.locks.CheckMetadataChangeDetailed("session", sessionID, "title", expected, flags.MetadataRev, currentTitle, *req.Title, p.UserID); conflict != nil {
					return nil, conflict
				}
			}
			if metadataChanged {
				if conflict := s.locks.CheckMetadataChangeDetailed("session", sessionID, "metadata", expected, flags.MetadataRev, canonicalJSON(currentMetadata), canonicalJSON(req.Metadata), p.UserID); conflict != nil {
					return nil, conflict
				}
			}
		}
	}

	// L3 agent_config per-field optimistic permits.
	changedAgentConfig := map[string]any{}
	var permits []*locks.FieldWritePermit
	releasePermits := func() {
		for _, pm := range permits {
			pm.Release()
		}
		permits = nil
	}
	if len(req.AgentConfig) > 0 {
		keys := make([]string, 0, len(req.AgentConfig))
		for k := range req.AgentConfig {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, field := range keys {
			val := req.AgentConfig[field]
			target := canonicalJSON(val)
			var expected int64
			if req.ExpectedFieldRev != nil {
				if ev, ok := req.ExpectedFieldRev[field]; ok {
					expected = ev
				} else {
					expected, _ = s.locks.GetFieldRev(sessionID, field)
				}
			} else {
				expected, _ = s.locks.GetFieldRev(sessionID, field)
			}
			permit, conflict, cerr := s.locks.CheckAndAcquireFieldWrite(ctx, sessionID, field, expected, target, p.UserID)
			if cerr != nil {
				releasePermits()
				return nil, cerr
			}
			if conflict != nil {
				releasePermits()
				return nil, conflict
			}
			if permit.AlreadyApplied {
				permit.Release()
				continue
			}
			permits = append(permits, permit)
			changedAgentConfig[field] = val
		}
	}

	buildResult := func(sessionMap, agentMap map[string]any) (*ProfileUpdateData, error) {
		if sessionMap == nil {
			sessionMap = map[string]any{"id": sessionID}
		}
		flagsFresh, _, ferr := s.getFlags(ctx, sessionID)
		if ferr != nil {
			return nil, ferr
		}
		st, found, rerr := s.getReadState(ctx, p.UserID, sessionID)
		if rerr != nil {
			return nil, rerr
		}
		var readPtr *readState
		if found {
			readPtr = &st
		}
		counts, cerr := s.sideChatCounts(ctx, []string{sessionID})
		if cerr != nil {
			return nil, cerr
		}
		merged := s.mergeSession(ctx, p, sessionMap, &d, readPtr, flagsFresh, counts[sessionID])
		merged["visibility"] = s.loadACLVisibility(ctx, sessionID, &d)
		if agentMap == nil {
			agentMap = map[string]any{"agent_id": "main"}
		}
		return &ProfileUpdateData{Session: merged, Agent: agentMap}, nil
	}

	if !titleChanged && !metadataChanged && len(changedAgentConfig) == 0 {
		// Idempotent no-op short circuit: do not call upstream profile update.
		return buildResult(sess, map[string]any{"agent_id": "main"})
	}

	body := map[string]any{}
	if titleChanged {
		body["title"] = *req.Title
	}
	if metadataChanged {
		body["metadata"] = req.Metadata
	}
	if len(changedAgentConfig) > 0 {
		body["agent_config"] = changedAgentConfig
	}
	resp, err := s.doUpstream(ctx, http.MethodPost, "/sessions/"+url.PathEscape(sessionID)+"/profile", body, nil)
	if err != nil {
		releasePermits()
		return nil, err
	}
	var payload struct {
		Session map[string]any `json:"session"`
		Agent   map[string]any `json:"agent"`
	}
	if err := decodeUpstreamData(resp, &payload); err != nil {
		releasePermits()
		return nil, err
	}
	for _, pm := range permits {
		if _, cerr := pm.Commit(); cerr != nil {
			releasePermits()
			return nil, cerr
		}
	}
	permits = nil
	if titleChanged || metadataChanged {
		if _, err := s.bumpMetadataRev(ctx, sessionID, nowMs); err != nil {
			return nil, err
		}
	}
	if archived, ok := boolField(payload.Session, "archived"); ok {
		_ = s.setUpstreamArchived(ctx, sessionID, archived, nowMs)
	}
	return buildResult(payload.Session, payload.Agent)
}

// MarkRead implements POST /api/v1/sessions/{sid}:markRead.
func (s *Service) MarkRead(ctx context.Context, p tenancy.Principal, sessionID string, req MarkReadRequest) (*MarkReadData, error) {
	if sessionID == "" {
		return nil, invalidInputf("session_id is required")
	}
	if _, err := s.authorizeSession(ctx, p, sessionID, allowedRead); err != nil {
		return nil, err
	}
	nowMs := s.nowMs()
	readAt := req.ReadAtMs
	if readAt <= 0 {
		readAt = nowMs
	}
	st, err := s.upsertReadState(ctx, p.UserID, sessionID, req.LastReadSeq, readAt, nowMs)
	if err != nil {
		return nil, err
	}
	return &MarkReadData{SessionID: sessionID, Unread: false, LastReadAtMs: st.LastReadAtMs}, nil
}

// CanSendPrompt reports whether p may send prompts to sessionID. It checks
// tenancy write access, archived state and the preparing_fork flag.
func (s *Service) CanSendPrompt(ctx context.Context, p tenancy.Principal, sessionID string) (bool, string, error) {
	if sessionID == "" {
		return false, "invalid_session", nil
	}
	flags, found, err := s.getFlags(ctx, sessionID)
	if err != nil {
		return false, "storage_error", err
	}
	if found {
		if s.preparingActive(flags, s.nowMs()) {
			return false, "preparing_fork", nil
		}
		if flags.ArchivedByGateway || flags.UpstreamArchived {
			return false, "archived", nil
		}
	}
	d, err := s.resolver.Resolve(ctx, p, tenancy.ResourceRef{SessionID: sessionID})
	if err != nil {
		if errors.Is(err, tenancy.ErrNotFound) {
			return false, "session_not_found", nil
		}
		return false, "resolve_error", err
	}
	if !d.CanWrite {
		return false, "forbidden", nil
	}
	return true, "", nil
}
