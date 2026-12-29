package sessions

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
	"github.com/simiooo/kimimi-gateway/protocol"
)

// ForkResult carries either the synchronous 200 payload or the async 202
// payload for POST /sessions/{sid}:fork.
type ForkResult struct {
	Accepted bool
	Data     any
}

const (
	forkStepReserved  = "reserved"
	forkStepReady     = "fork_ready"
	forkStepForking   = "forking"
	forkStepForked    = "forked"
	forkStepPreparing = "preparing"
	forkStepUndoing   = "undoing"
	forkStepUndone    = "undone"
	forkStepSeeded    = "seeded"
	forkStepDone      = "done"
)

func forkAcceptedState(row forkOp) string {
	if row.Mode == "fork_to_edit" && (row.Step == forkStepPreparing || row.Step == forkStepUndoing || row.Step == forkStepUndone || row.Step == forkStepSeeded) {
		return "preparing_fork"
	}
	return "dispatching"
}

// ForkSession implements POST /sessions/{sid}:fork with mandatory
// Idempotency-Key and step checkpoints persisted in fork_operations.
func (s *Service) ForkSession(ctx context.Context, p tenancy.Principal, sessionID string, req ForkSessionRequest, idemKey string) (*ForkResult, error) {
	if sessionID == "" {
		return nil, invalidInputf("session_id is required")
	}
	idemKey = strings.TrimSpace(idemKey)
	if idemKey == "" {
		return nil, ErrIdempotencyKeyRequired
	}
	mode := strings.TrimSpace(req.Mode)
	switch mode {
	case "clone", "fork_after", "fork_to_edit":
	default:
		return nil, invalidInputf("invalid fork mode %q", req.Mode)
	}
	if mode != "clone" && strings.TrimSpace(req.TurnID) == "" {
		return nil, invalidInputf("turn_id is required for mode %s", mode)
	}
	if _, err := s.authorizeSession(ctx, p, sessionID, allowedWrite); err != nil {
		return nil, err
	}
	reqHash := hashJSON(map[string]any{
		"source_session_id": sessionID, "mode": mode, "turn_id": req.TurnID, "title": req.Title,
	})
	userID := p.UserID
	nowMs := s.nowMs()
	leaseMs := s.driverLease.Milliseconds()
	token := newID("drv_")
	jobID := newID("fork_")

	isDriver := false
	var row forkOp
	for attempt := 0; attempt < 10; attempt++ {
		cur, found, err := s.getForkOp(ctx, userID, idemKey)
		if err != nil {
			return nil, err
		}
		if found {
			if cur.RequestHash != "" && cur.RequestHash != reqHash {
				return nil, ErrIdempotencyKeyReused
			}
			row = cur
			switch cur.State {
			case "done":
				return decodeForkDone(cur)
			case "failed":
				won, werr := s.casForkRetry(ctx, userID, idemKey, token, nowMs, nowMs+leaseMs)
				if werr != nil {
					return nil, werr
				}
				if won {
					isDriver = true
					row = cur
					row.DriverToken = token
					row.State = "running"
					row.ErrorCode = 0
					row.ErrorMessage = ""
				} else {
					continue
				}
			default:
				won, werr := s.claimForkDriver(ctx, userID, idemKey, token, nowMs, nowMs+leaseMs)
				if werr != nil {
					return nil, werr
				}
				if won {
					isDriver = true
					row.DriverToken = token
				}
			}
			if isDriver {
				break
			}
			break
		}
		newRow := forkOp{
			UserID:           userID,
			IdempotencyKey:   idemKey,
			RequestHash:      reqHash,
			SourceSessionID:  sessionID,
			Mode:             mode,
			TurnID:           req.TurnID,
			Title:            req.Title,
			Step:             forkStepReserved,
			State:            "running",
			JobID:            jobID,
			ForkedFromTurnID: req.TurnID,
			DriverToken:      token,
			DriverUntilMs:    nowMs + leaseMs,
			CreatedAtMs:      nowMs,
			UpdatedAtMs:      nowMs,
		}
		inserted, ierr := s.insertForkOp(ctx, newRow)
		if ierr != nil {
			return nil, ierr
		}
		if inserted {
			row = newRow
			isDriver = true
			break
		}
	}
	if isDriver {
		drvToken := token
		started := s.goBackground(func() {
			s.driveFork(userID, idemKey, drvToken)
		})
		if !started {
			return nil, errors.New("sessions: service closed")
		}
	}

	var finalRow forkOp
	waitErr := s.poll(ctx, s.forkSyncWait, func() (bool, error) {
		cur, ok, gerr := s.getForkOp(ctx, userID, idemKey)
		if gerr != nil {
			return false, gerr
		}
		if !ok {
			return false, nil
		}
		finalRow = cur
		switch cur.State {
		case "done":
			return true, nil
		case "failed":
			return true, &UpstreamError{Code: cur.ErrorCode, Msg: cur.ErrorMessage}
		default:
			return false, nil
		}
	})
	if errors.Is(waitErr, errPollTimeout) {
		cur := finalRow
		if cur.IdempotencyKey == "" {
			cur = row
		}
		return &ForkResult{
			Accepted: true,
			Data: ForkSessionAcceptedData{
				State:        forkAcceptedState(cur),
				Mode:         cur.Mode,
				JobID:        cur.JobID,
				NewSessionID: cur.NewSessionID,
			},
		}, nil
	}
	if waitErr != nil {
		return nil, waitErr
	}
	res, err := decodeForkDone(finalRow)
	if err != nil {
		return nil, err
	}
	return &ForkResult{Data: res.Data}, nil
}

func decodeForkDone(row forkOp) (*ForkResult, error) {
	var data ForkSessionData
	if strings.TrimSpace(row.ResponseJSON) != "" {
		if err := json.Unmarshal([]byte(row.ResponseJSON), &data); err != nil {
			return nil, err
		}
	}
	if data.State == "" {
		data.State = "completed"
	}
	if data.NewSessionID == "" {
		data.NewSessionID = row.NewSessionID
	}
	if data.Mode == "" {
		data.Mode = row.Mode
	}
	if data.JobID == "" {
		data.JobID = row.JobID
	}
	return &ForkResult{Data: data}, nil
}

// ResumePendingForks scans fork_operations for non-terminal rows and resumes
// them from their last checkpoint in background goroutines.
func (s *Service) ResumePendingForks(ctx context.Context) (int, error) {
	rows, err := s.scanPendingForkOps(ctx)
	if err != nil {
		return 0, err
	}
	nowMs := s.nowMs()
	leaseMs := s.driverLease.Milliseconds()
	count := 0
	for _, r := range rows {
		token := newID("drv_")
		won, cerr := s.forceClaimForkDriver(ctx, r.UserID, r.IdempotencyKey, token, nowMs, nowMs+leaseMs)
		if cerr != nil {
			return count, cerr
		}
		if !won {
			continue
		}
		userID, key, drvToken := r.UserID, r.IdempotencyKey, token
		started := s.goBackground(func() {
			s.driveFork(userID, key, drvToken)
		})
		if started {
			count++
		}
	}
	return count, nil
}

func (s *Service) driveFork(userID, key, token string) {
	ctx, cancel := context.WithTimeout(s.bgCtx, 5*time.Minute)
	defer cancel()
	for i := 0; i < 30; i++ {
		if ctx.Err() != nil {
			return
		}
		row, ok, err := s.getForkOp(ctx, userID, key)
		if err != nil || !ok {
			return
		}
		if row.State != "running" || row.DriverToken != token {
			return
		}
		nowMs := s.nowMs()
		untilMs := nowMs + s.driverLease.Milliseconds()
		stop, err := s.driveForkStep(ctx, &row, token, nowMs, untilMs)
		if err != nil {
			s.failForkDrive(ctx, userID, key, token, &row, err)
			return
		}
		if stop {
			return
		}
	}
	// Exhausted step loop without reaching done; leave row for resume.
}

func (s *Service) failForkDrive(ctx context.Context, userID, key, token string, row *forkOp, err error) {
	if s.bgCtx.Err() != nil || ctx.Err() != nil {
		return
	}
	code := upstreamCodeOf(err)
	_ = s.failForkOp(context.Background(), userID, key, token, code, err.Error(), row.Step, s.nowMs())
	if s.logger != nil {
		s.logger.Warn("sessions: fork operation failed", "key", key, "step", row.Step, "code", code)
	}
}

// driveForkStep performs one checkpoint transition. It returns stop=true when
// no further work is needed (done/lost driver).
func (s *Service) driveForkStep(ctx context.Context, row *forkOp, token string, nowMs, untilMs int64) (bool, error) {
	switch row.Step {
	case forkStepReserved, "":
		ws := row.WorkspaceID
		if ws == "" {
			srcSess, ferr := s.fetchSession(ctx, row.SourceSessionID)
			if ferr != nil {
				return true, ferr
			}
			ws = stringField(srcSess, "workspace_id")
		}
		if ws == "" {
			return true, errors.New("sessions: cannot resolve source session workspace for fork")
		}
		if err := s.upsertInheritedACL(ctx, row.SourceSessionID, ws, nowMs); err != nil {
			return true, err
		}
		var turnIndex int64
		hasTurnIndex := false
		seedText := row.SeedText
		if row.Mode != "clone" {
			turns, terr := s.fetchTurnsAll(ctx, row.SourceSessionID, "main")
			if terr != nil {
				return true, terr
			}
			var found map[string]any
			for _, t := range turns {
				if stringField(t, "turn_id") == row.TurnID {
					found = t
					break
				}
			}
			if found == nil {
				return true, &UpstreamError{Code: protocol.CodeTurnNotFound, Msg: "turn not found"}
			}
			if tn, ok := int64Field(found, "turn_number"); ok {
				turnIndex = tn
			} else {
				turnIndex = int64(intField(found, "ordinal"))
			}
			hasTurnIndex = true
			if row.Mode == "fork_to_edit" && seedText == "" {
				seedText = extractUserMessageText(found)
			}
		}
		ok, uerr := s.updateForkReserved(ctx, row.UserID, row.IdempotencyKey, token, ws, turnIndex, hasTurnIndex, seedText, forkStepReady, nowMs, untilMs)
		if uerr != nil {
			return true, uerr
		}
		if !ok {
			return true, nil
		}
		row.WorkspaceID = ws
		row.SeedText = seedText
		if hasTurnIndex {
			ti := turnIndex
			row.TurnIndex = &ti
		}
		row.Step = forkStepReady
		return false, nil

	case forkStepReady:
		// Fresh path: checkpoint the pre-call step, then call upstream fork.
		ok, uerr := s.setForkStep(ctx, row.UserID, row.IdempotencyKey, token, forkStepForking, nowMs, untilMs)
		if uerr != nil {
			return true, uerr
		}
		if !ok {
			return true, nil
		}
		row.Step = forkStepForking
		return s.performForkUpstream(ctx, row, token, nowMs, untilMs)

	case forkStepForking:
		// Resume path after a crash mid-fork: look up the metadata marker
		// before issuing a second upstream fork.
		if row.NewSessionID == "" {
			if foundID, _ := s.findForkedByMarker(ctx, row.WorkspaceID, row.IdempotencyKey, row.SourceSessionID); foundID != "" {
				ok, uerr := s.setForkNewSession(ctx, row.UserID, row.IdempotencyKey, token, foundID, forkStepForked, nowMs, untilMs)
				if uerr != nil {
					return true, uerr
				}
				if !ok {
					return true, nil
				}
				row.NewSessionID = foundID
				row.Step = forkStepForked
				return false, nil
			}
			return s.performForkUpstream(ctx, row, token, nowMs, untilMs)
		}
		ok, uerr := s.setForkStep(ctx, row.UserID, row.IdempotencyKey, token, forkStepForked, nowMs, untilMs)
		if uerr != nil {
			return true, uerr
		}
		if !ok {
			return true, nil
		}
		row.Step = forkStepForked
		return false, nil

	case forkStepForked:
		if row.Mode == "fork_to_edit" {
			until := nowMs + s.preparingForkTTL.Milliseconds()
			if err := s.setPreparingFork(ctx, row.NewSessionID, true, until, nowMs); err != nil {
				return true, err
			}
		}
		ok, uerr := s.setForkStep(ctx, row.UserID, row.IdempotencyKey, token, forkStepPreparing, nowMs, untilMs)
		if uerr != nil {
			return true, uerr
		}
		if !ok {
			return true, nil
		}
		row.Step = forkStepPreparing
		return false, nil

	case forkStepPreparing:
		if row.Mode != "fork_to_edit" {
			ok, uerr := s.setForkStep(ctx, row.UserID, row.IdempotencyKey, token, forkStepUndone, nowMs, untilMs)
			if uerr != nil {
				return true, uerr
			}
			if !ok {
				return true, nil
			}
			row.Step = forkStepUndone
			return false, nil
		}
		until := nowMs + s.preparingForkTTL.Milliseconds()
		if err := s.setPreparingFork(ctx, row.NewSessionID, true, until, nowMs); err != nil {
			return true, err
		}
		ok, uerr := s.setForkStep(ctx, row.UserID, row.IdempotencyKey, token, forkStepUndoing, nowMs, untilMs)
		if uerr != nil {
			return true, uerr
		}
		if !ok {
			return true, nil
		}
		row.Step = forkStepUndoing
		return s.forkUndoStep(ctx, row, token, nowMs, untilMs, false)

	case forkStepUndoing:
		return s.forkUndoStep(ctx, row, token, nowMs, untilMs, true)

	case forkStepUndone:
		applied := row.SeedApplied
		if !applied && s.seedDraft != nil {
			if err := s.seedDraft(ctx, row.NewSessionID, row.UserID, row.SeedText); err != nil {
				return true, err
			}
			applied = true
		}
		ok, uerr := s.setForkSeedApplied(ctx, row.UserID, row.IdempotencyKey, token, applied, forkStepSeeded, nowMs, untilMs)
		if uerr != nil {
			return true, uerr
		}
		if !ok {
			return true, nil
		}
		row.SeedApplied = applied
		row.Step = forkStepSeeded
		return false, nil

	case forkStepSeeded:
		if err := s.finalizeFork(ctx, row, token, nowMs); err != nil {
			return true, err
		}
		return true, nil
	}
	return true, errors.New("sessions: unknown fork step " + row.Step)
}

func (s *Service) performForkUpstream(ctx context.Context, row *forkOp, token string, nowMs, untilMs int64) (bool, error) {
	body := map[string]any{
		"metadata": map[string]any{
			"_gateway_fork_key":    row.IdempotencyKey,
			"_gateway_fork_source": row.SourceSessionID,
		},
	}
	if strings.TrimSpace(row.Title) != "" {
		body["title"] = row.Title
	}
	if row.Mode != "clone" && row.TurnIndex != nil {
		body["turn_index"] = *row.TurnIndex
	}
	resp, uerr := s.doUpstream(ctx, http.MethodPost, "/sessions/"+url.PathEscape(row.SourceSessionID)+":fork", body, nil)
	if uerr != nil {
		return true, uerr
	}
	var forked map[string]any
	if derr := decodeUpstreamData(resp, &forked); derr != nil {
		return true, derr
	}
	newSID := stringField(forked, "id")
	if newSID == "" {
		return true, errors.New("sessions: upstream fork returned no session id")
	}
	ok, uerr2 := s.setForkNewSession(ctx, row.UserID, row.IdempotencyKey, token, newSID, forkStepForked, nowMs, untilMs)
	if uerr2 != nil {
		return true, uerr2
	}
	if !ok {
		return true, nil
	}
	row.NewSessionID = newSID
	row.Step = forkStepForked
	return false, nil
}

func (s *Service) forkUndoStep(ctx context.Context, row *forkOp, token string, nowMs, untilMs int64, resumed bool) (bool, error) {
	resp, err := s.doUpstream(ctx, http.MethodPost, "/sessions/"+url.PathEscape(row.NewSessionID)+":undo",
		map[string]any{"turn_id": row.TurnID}, nil)
	if err != nil {
		if isUpstreamCode(err, protocol.CodeSessionUndoUnavailable) {
			ok, uerr := s.setForkTrimmed(ctx, row.UserID, row.IdempotencyKey, token, false, forkStepUndone, nowMs, untilMs)
			if uerr != nil {
				return true, uerr
			}
			if !ok {
				return true, nil
			}
			row.Trimmed = false
			row.Step = forkStepUndone
			return false, nil
		}
		if isUpstreamCode(err, protocol.CodeTurnNotFound) {
			// On a resumed "undoing" step the previous attempt succeeded and the
			// turn is already gone; otherwise degrade gracefully.
			trimmed := resumed
			ok, uerr := s.setForkTrimmed(ctx, row.UserID, row.IdempotencyKey, token, trimmed, forkStepUndone, nowMs, untilMs)
			if uerr != nil {
				return true, uerr
			}
			if !ok {
				return true, nil
			}
			row.Trimmed = trimmed
			row.Step = forkStepUndone
			return false, nil
		}
		return true, err
	}
	_ = resp
	ok, uerr := s.setForkTrimmed(ctx, row.UserID, row.IdempotencyKey, token, true, forkStepUndone, nowMs, untilMs)
	if uerr != nil {
		return true, uerr
	}
	if !ok {
		return true, nil
	}
	row.Trimmed = true
	row.Step = forkStepUndone
	return false, nil
}

func (s *Service) finalizeFork(ctx context.Context, row *forkOp, token string, nowMs int64) error {
	if err := s.setPreparingFork(ctx, row.NewSessionID, false, 0, nowMs); err != nil {
		return err
	}
	if err := s.copySessionACL(ctx, row.SourceSessionID, row.NewSessionID, row.WorkspaceID, nowMs); err != nil {
		return err
	}
	forkedFrom := row.ForkedFromTurnID
	if row.Mode == "clone" {
		forkedFrom = ""
	}
	if forkedFrom == "" && row.Mode != "clone" {
		forkedFrom = row.TurnID
	}
	if err := s.setForkMeta(ctx, row.NewSessionID, row.SourceSessionID, forkedFrom, nowMs); err != nil {
		return err
	}
	out := ForkSessionData{
		State:            "completed",
		Mode:             row.Mode,
		NewSessionID:     row.NewSessionID,
		ForkedFromTurnID: forkedFrom,
		JobID:            row.JobID,
	}
	if row.Mode == "fork_to_edit" {
		trimmed := row.Trimmed
		out.Trimmed = &trimmed
	}
	if sess, ferr := s.fetchSession(ctx, row.NewSessionID); ferr == nil && sess != nil {
		merged := cloneMap(sess)
		merged["archived_by_gateway"] = false
		merged["preparing_fork"] = false
		if aclRow, aerr := s.getSessionACLRow(ctx, row.NewSessionID); aerr == nil && aclRow.Found {
			vis := aclRow.Mode
			if vis != "members" {
				vis = "inherited"
			}
			merged["visibility"] = vis
		}
		p := tenancy.Principal{UserID: row.UserID, SystemRole: tenancy.SystemRoleMember}
		if d, rerr := s.resolver.Resolve(ctx, p, tenancy.ResourceRef{SessionID: row.NewSessionID}); rerr == nil {
			if role := roleWire(d); role != "" {
				merged["my_role"] = role
			}
			out.Session = merged
		} else {
			out.Session = merged
		}
	}
	raw, err := json.Marshal(out)
	if err != nil {
		return err
	}
	ok, uerr := s.finishForkOp(ctx, row.UserID, row.IdempotencyKey, token, string(raw), nowMs)
	if uerr != nil {
		return uerr
	}
	if !ok {
		return nil
	}
	row.State = "done"
	row.Step = forkStepDone
	return nil
}

func extractUserMessageText(turn map[string]any) string {
	items, _ := turn["items"].([]any)
	for _, it := range items {
		m, ok := it.(map[string]any)
		if !ok {
			continue
		}
		if stringField(m, "type") == "user_message" {
			if txt := stringField(m, "text"); txt != "" {
				return txt
			}
		}
	}
	return ""
}

func (s *Service) findForkedByMarker(ctx context.Context, workspaceID, key, sourceSessionID string) (string, error) {
	q := url.Values{}
	if workspaceID != "" {
		q.Set("workspace_id", workspaceID)
	}
	q.Set("archived", "all")
	q.Set("page_size", "200")
	resp, err := s.doUpstream(ctx, http.MethodGet, "/sessions?"+q.Encode(), nil, nil)
	if err != nil {
		return "", err
	}
	var page upstreamSessionList
	if err := decodeUpstreamData(resp, &page); err != nil {
		return "", err
	}
	for _, item := range page.allItems() {
		md := mapField(item, "metadata")
		if md == nil {
			continue
		}
		if stringField(md, "_gateway_fork_key") == key && stringField(md, "_gateway_fork_source") == sourceSessionID {
			return stringField(item, "id"), nil
		}
	}
	return "", nil
}
