package delivery

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/simiooo/kimimi-gateway/internal/store"
)

const (
	promptLocationActive   = "active"
	promptLocationQueued   = "queued"
	promptLocationTurn     = "turn"
	promptLocationNotFound = "not_found"
)

// reconcileUpstream performs the lightweight pre-retry reconciliation required
// by §22.17(D): query GET /prompts (active/queued) and the latest turns page.
func (o *Orchestrator) reconcileUpstream(ctx context.Context, row *store.OutboxPrompt) (found bool, location string, turnID string, err error) {
	if o.upstream == nil {
		return false, promptLocationNotFound, "", fmt.Errorf("delivery: upstream putter is nil")
	}
	rctx, cancel := context.WithTimeout(ctx, o.reconcileTimeout())
	defer cancel()

	pr, err := o.upstream.GetPrompts(rctx, row.SessionID)
	if err != nil {
		return false, promptLocationNotFound, "", err
	}
	if err := validateOKResult(pr); err != nil {
		return false, promptLocationNotFound, "", err
	}
	data, err := extractUpstreamData(pr)
	if err != nil {
		return false, promptLocationNotFound, "", err
	}
	target := row.UpstreamPromptID
	if data != nil {
		if active := asMapValue(data["active"]); active != nil {
			if promptIdentity(active) == target {
				return true, promptLocationActive, "", nil
			}
		}
		if queued, ok := asSliceValue(data["queued"]); ok {
			for _, item := range queued {
				if m := asMapValue(item); m != nil && promptIdentity(m) == target {
					return true, promptLocationQueued, "", nil
				}
			}
		}
		if m := asMapValue(data["active"]); m == nil {
			if activeList, ok := asSliceValue(data["active"]); ok {
				for _, item := range activeList {
					if am := asMapValue(item); am != nil && promptIdentity(am) == target {
						return true, promptLocationActive, "", nil
					}
				}
			}
		}
	}

	tr, err := o.upstream.GetRecentTurns(rctx, row.SessionID, row.AgentID, 20)
	if err != nil {
		return false, promptLocationNotFound, "", err
	}
	if err := validateOKResult(tr); err != nil {
		return false, promptLocationNotFound, "", err
	}
	tdata, err := extractUpstreamData(tr)
	if err != nil {
		return false, promptLocationNotFound, "", err
	}
	if tdata != nil {
		if found, tid := promptInTurns(tdata, target); found {
			return true, promptLocationTurn, tid, nil
		}
	}
	return false, promptLocationNotFound, "", nil
}

func promptInTurns(data map[string]any, target string) (bool, string) {
	for _, key := range []string{"turns", "items"} {
		list, ok := asSliceValue(data[key])
		if !ok {
			continue
		}
		for _, entry := range list {
			m := asMapValue(entry)
			if m == nil {
				continue
			}
			turnID := stringField(m, "turn_id")
			if containsStringValue(m["prompt_ids"], target) {
				return true, turnID
			}
			if nested, ok := asSliceValue(m["items"]); ok {
				for _, ni := range nested {
					nm := asMapValue(ni)
					if nm != nil && containsStringValue(nm["prompt_ids"], target) {
						return true, turnID
					}
				}
			}
		}
	}
	return false, ""
}

func (o *Orchestrator) tryAbort(ctx context.Context, row *store.OutboxPrompt) (bool, error) {
	ok, _, err := o.tryAbortDetailed(ctx, row)
	return ok, err
}

// tryAbortDetailed additionally reports absent=true when upstream explicitly
// answered that the prompt is not running/queued (404/40402 or aborted:false),
// distinguishing a clean "not there" answer from a transport or 5xx failure.
func (o *Orchestrator) tryAbortDetailed(ctx context.Context, row *store.OutboxPrompt) (ok bool, absent bool, err error) {
	if o.upstream == nil {
		return false, false, fmt.Errorf("delivery: upstream putter is nil")
	}
	actx, cancel := context.WithTimeout(ctx, o.requestTimeout())
	defer cancel()
	res, err := o.upstream.AbortPrompt(actx, row.SessionID, row.UpstreamPromptID)
	if err != nil {
		return false, false, err
	}
	if !isSuccessStatus(res.HTTPStatus) || res.Code != 0 {
		if res.HTTPStatus == 404 || res.Code == 40402 {
			return false, true, nil
		}
		return false, false, nil
	}
	data, derr := extractUpstreamData(res)
	if derr == nil && data != nil {
		if aborted, ok := data["aborted"].(bool); ok && !aborted {
			return false, true, nil
		}
	}
	return true, false, nil
}

func acceptedAsForLocation(location string) string {
	switch location {
	case promptLocationQueued:
		return "queue"
	case promptLocationActive, promptLocationTurn:
		return "turn"
	default:
		return ""
	}
}

func extractUpstreamData(res UpstreamCallResult) (map[string]any, error) {
	if res.Data != nil {
		return res.Data, nil
	}
	if len(res.RawBody) == 0 {
		return nil, nil
	}
	var env struct {
		Code int             `json:"code"`
		Msg  string          `json:"msg"`
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(res.RawBody, &env); err != nil {
		return nil, fmt.Errorf("delivery: decode upstream body: %w", err)
	}
	trimmed := bytes.TrimSpace(env.Data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	var m map[string]any
	if err := json.Unmarshal(trimmed, &m); err != nil {
		return nil, fmt.Errorf("delivery: decode upstream data: %w", err)
	}
	return m, nil
}

func asMapValue(v any) map[string]any {
	m, _ := v.(map[string]any)
	return m
}

func asSliceValue(v any) ([]any, bool) {
	s, ok := v.([]any)
	return s, ok
}

func stringField(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	s, _ := m[key].(string)
	return s
}

func promptIdentity(m map[string]any) string {
	if id := stringField(m, "prompt_id"); id != "" {
		return id
	}
	return stringField(m, "id")
}

func containsStringValue(v any, target string) bool {
	list, ok := asSliceValue(v)
	if !ok {
		return false
	}
	for _, item := range list {
		if s, ok := item.(string); ok && s == target {
			return true
		}
	}
	return false
}

type putKind int

const (
	putKindUnknown putKind = iota
	putKindSuccess
	putKindAbortedFalse
	putKindFileExpired
	putKindPermanent
	putKindRetryable
)

type putDecision struct {
	kind       putKind
	acceptedAs string
	code       int
	message    string
	httpStatus int
}

// classifyPutResult maps an upstream PUT response (or transport error) to one
// of the §22.17(D) outcome classes. Transport errors and timeout/5xx responses
// are always retryable and never trigger body mutation.
func classifyPutResult(res UpstreamCallResult, err error) putDecision {
	if err != nil {
		return putDecision{
			kind:       putKindRetryable,
			httpStatus: res.HTTPStatus,
			code:       res.Code,
			message:    err.Error(),
		}
	}
	status := resultHTTPStatus(res.HTTPStatus)
	code := res.Code
	msg := res.Msg
	if msg == "" {
		msg = fmt.Sprintf("upstream http %d code %d", status, code)
	}
	if status >= 200 && status < 300 {
		if code != 0 {
			return classifyUpstreamCode(status, code, msg, false)
		}
		data, derr := extractUpstreamData(res)
		if derr != nil {
			return putDecision{
				kind:       putKindRetryable,
				httpStatus: status,
				message:    "decode upstream ack: " + derr.Error(),
			}
		}
		if data != nil {
			if aborted, ok := data["aborted"].(bool); ok && aborted {
				return putDecision{kind: putKindAbortedFalse, httpStatus: status, message: "upstream returned aborted:true"}
			}
			if st := stringField(data, "status"); strings.EqualFold(st, "aborted") {
				return putDecision{kind: putKindAbortedFalse, httpStatus: status, message: "upstream returned status:aborted"}
			}
			if submitted, ok := data["submitted"].(bool); ok && !submitted {
				return putDecision{kind: putKindAbortedFalse, httpStatus: status, message: "upstream returned submitted:false"}
			}
		}
		acceptedAs := stringField(data, "accepted_as")
		return putDecision{kind: putKindSuccess, acceptedAs: acceptedAs, httpStatus: status, message: "ok"}
	}
	return classifyUpstreamCode(status, code, msg, true)
}

func classifyUpstreamCode(status, code int, msg string, non2xx bool) putDecision {
	if code != 0 {
		switch code {
		case 41003, 40407:
			return putDecision{kind: putKindFileExpired, httpStatus: status, code: code, message: msg}
		case 42901, 50001, 50005:
			return putDecision{kind: putKindRetryable, httpStatus: status, code: code, message: msg}
		case 40001, 40113, 40401, 40927, 42010:
			return putDecision{kind: putKindPermanent, httpStatus: status, code: code, message: msg}
		}
		if code >= 50000 {
			return putDecision{kind: putKindRetryable, httpStatus: status, code: code, message: msg}
		}
		return putDecision{kind: putKindPermanent, httpStatus: status, code: code, message: msg}
	}
	if non2xx {
		if status == http.StatusRequestTimeout || status == http.StatusTooManyRequests || status >= 500 {
			return putDecision{kind: putKindRetryable, httpStatus: status, code: code, message: msg}
		}
		if status >= 400 && status < 500 {
			return putDecision{kind: putKindPermanent, httpStatus: status, code: code, message: msg}
		}
	}
	return putDecision{kind: putKindRetryable, httpStatus: status, code: code, message: msg}
}
