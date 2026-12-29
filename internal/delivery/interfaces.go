// Package delivery implements the prompt delivery orchestrator described in
// docs/PLAN.md §4.3, §6.3, §17.3(B), §17.4(B), §21.2 and §22.17(D).
package delivery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"strings"
	"time"

	"github.com/simiooo/kimimi-gateway/internal/store"
)

// DeliveryEventState values used in PromptDeliveryEvent.State.
const (
	EventStateSubmitted         = "submitted"
	EventStateFailed            = "failed"
	EventStateWithdrawn         = "withdrawn"
	EventStateExpiredToDraft    = "expired_to_draft"
	EventStateRetrying          = "retrying"
	EventStateWithdrawRequested = "withdraw_requested"
)

// Compensate reasons passed to DraftCompensator.Compensate.
const (
	CompensateReasonFailed         = "failed"
	CompensateReasonExpiredToDraft = "expired_to_draft"
	CompensateReasonWithdrawn      = "withdrawn"
)

// AttachmentRefresher refreshes attachment file_id values that are about to
// expire before the first upstream PUT. It returns newBodyJSON with changed=false
// when no rewrite is needed (in which case the original bytes are kept verbatim).
type AttachmentRefresher interface {
	RefreshPromptFileIDs(ctx context.Context, bodyJSON []byte) (newBodyJSON []byte, changed bool, err error)
}

// AttachmentReuploader re-uploads attachment originals that upstream explicitly
// rejected with 41003/40407 (only ever called on an explicit 4xx response, never
// on timeout/5xx so that fixed body bytes remain frozen on unknown outcomes).
type AttachmentReuploader interface {
	ReuploadStaleFiles(ctx context.Context, bodyJSON []byte) (newBody []byte, changed bool, err error)
}

// DraftCompensator appends the consumed prompt text/attachments back into the
// initiator's personal or shared draft (docs/PLAN.md §6.3). Callers must invoke
// it only after winning a CAS claim on the outbox row so compensation executes
// at most once per terminal transition.
type DraftCompensator interface {
	Compensate(ctx context.Context, outbox *store.OutboxPrompt, reason string) error
}

// DeliveryEventPublisher receives prompt_delivery lifecycle notifications.
// Implementations may panic; the orchestrator recovers around every call.
type DeliveryEventPublisher interface {
	PublishPromptDelivery(ctx context.Context, event PromptDeliveryEvent)
}

// PromptDeliveryEvent is the Gateway-internal delivery notification payload
// (mirrors protocol/ws_types.go PromptDeliveryPayload plus orchestration fields).
type PromptDeliveryEvent struct {
	PromptID     string
	SessionID    string
	AgentID      string
	State        string
	AcceptedAs   string
	Attempt      int
	MaxAttempts  int
	ErrorCode    int
	ErrorMessage string
	LateDelivery bool
}

// UpstreamCallResult is the normalized upstream REST envelope plus HTTP
// metadata returned by UpstreamPutter.
type UpstreamCallResult struct {
	HTTPStatus int
	Code       int
	Msg        string
	Data       map[string]any
	RawBody    []byte
}

// UpstreamPutter abstracts the upstream kap-server prompt endpoints so tests can
// inject a fake without real HTTP. NewUpstreamAdapter wraps *upstream.Client.
type UpstreamPutter interface {
	PutPrompt(ctx context.Context, sessionID, upstreamPromptID string, bodyJSON []byte) (UpstreamCallResult, error)
	GetPrompts(ctx context.Context, sessionID string) (UpstreamCallResult, error)
	GetRecentTurns(ctx context.Context, sessionID, agentID string, pageSize int) (UpstreamCallResult, error)
	AbortPrompt(ctx context.Context, sessionID, upstreamPromptID string) (UpstreamCallResult, error)
}

// UpstreamAPIError describes a non-2xx or non-zero-code upstream envelope.
type UpstreamAPIError struct {
	HTTPStatus int
	Code       int
	Msg        string
}

func (e *UpstreamAPIError) Error() string {
	return fmt.Sprintf("delivery: upstream http=%d code=%d msg=%s", e.HTTPStatus, e.Code, e.Msg)
}

// Prompt retry schedule (docs/PLAN.md §17.4(B)): 2s/5s/15s/30s. The jitter is
// additive and never negative.
var promptRetrySchedule = []time.Duration{
	2 * time.Second,
	5 * time.Second,
	15 * time.Second,
	30 * time.Second,
}

// PromptRetryDelay returns the backoff delay for a 1-based attempt number with
// non-negative jitter (0..20% of the base). Attempts below 1 use the first
// schedule slot; attempts beyond the schedule use the last slot.
func PromptRetryDelay(attempt int, random *rand.Rand) time.Duration {
	idx := attempt - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(promptRetrySchedule) {
		idx = len(promptRetrySchedule) - 1
	}
	base := promptRetrySchedule[idx]
	if random == nil {
		return base
	}
	maxJitter := int64(base / 5)
	if maxJitter <= 0 {
		return base
	}
	return base + time.Duration(random.Int63n(maxJitter+1))
}

// ReplaceFileIDInBody replaces every "file_id" string field equal to oldID with
// newID in the JSON body and re-marshals the document. It is only intended for
// the pre-flight refresh and the explicit 41003/40407 body-rebuild path.
func ReplaceFileIDInBody(bodyJSON []byte, oldID, newID string) ([]byte, error) {
	if oldID == "" || newID == "" {
		return nil, errors.New("delivery: ReplaceFileIDInBody requires non-empty ids")
	}
	if oldID == newID {
		return append([]byte(nil), bodyJSON...), nil
	}
	var doc any
	dec := json.NewDecoder(strings.NewReader(string(bodyJSON)))
	dec.UseNumber()
	if err := dec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("delivery: decode prompt body: %w", err)
	}
	replaced := replaceFileIDValue(doc, oldID, newID)
	if !replaced {
		return append([]byte(nil), bodyJSON...), nil
	}
	out, err := json.Marshal(doc)
	if err != nil {
		return nil, fmt.Errorf("delivery: encode prompt body: %w", err)
	}
	return out, nil
}

func replaceFileIDValue(v any, oldID, newID string) bool {
	switch node := v.(type) {
	case map[string]any:
		replaced := false
		if fid, ok := node["file_id"].(string); ok && fid == oldID {
			node["file_id"] = newID
			replaced = true
		}
		for _, child := range node {
			if replaceFileIDValue(child, oldID, newID) {
				replaced = true
			}
		}
		return replaced
	case []any:
		replaced := false
		for _, child := range node {
			if replaceFileIDValue(child, oldID, newID) {
				replaced = true
			}
		}
		return replaced
	default:
		return false
	}
}

func resultHTTPStatus(status int) int {
	if status == 0 {
		return http.StatusOK
	}
	return status
}

func isSuccessStatus(status int) bool {
	s := resultHTTPStatus(status)
	return s >= 200 && s < 300
}

func validateOKResult(res UpstreamCallResult) error {
	if !isSuccessStatus(res.HTTPStatus) || res.Code != 0 {
		return &UpstreamAPIError{HTTPStatus: resultHTTPStatus(res.HTTPStatus), Code: res.Code, Msg: res.Msg}
	}
	return nil
}
