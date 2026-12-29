// Package sync implements the Gateway incremental sync module: the per-channel
// event journal, opaque cursors, snapshot/catchup handshakes, digest
// reconciliation, list_rev incremental list projection and session_summary
// activity aggregation.
package sync

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

// Frame is the structured gateway WebSocket envelope owned by this module.
// gatewayws marshals it as JSON ({type, request_id?, channel, payload}).
type Frame struct {
	Type      string         `json:"type"`
	RequestID string         `json:"request_id,omitempty"`
	Channel   string         `json:"channel"`
	Payload   map[string]any `json:"payload,omitempty"`
}

func newFrame(typ string, payload map[string]any) Frame {
	return Frame{Type: typ, Channel: "sync", Payload: payload}
}

// SyncError is a structured gateway error surfaced to gatewayws handlers.
type SyncError struct {
	Code       int
	HTTPStatus int
	Msg        string
	Reason     string
}

func (e *SyncError) Error() string {
	if e == nil {
		return ""
	}
	if e.Reason != "" {
		return fmt.Sprintf("sync: %s (%d/%s)", e.Msg, e.Code, e.Reason)
	}
	return fmt.Sprintf("sync: %s (%d)", e.Msg, e.Code)
}

func errTenantForbidden() *SyncError {
	return &SyncError{Code: tenancy.CodeTenantForbidden, HTTPStatus: 403, Msg: "tenant forbidden", Reason: "TENANT_FORBIDDEN"}
}

func errInvalidPayload(msg string) *SyncError {
	return &SyncError{Code: 40001, HTTPStatus: 400, Msg: msg, Reason: "VALIDATION_FAILED"}
}

func stringVal(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case json.Number:
		return x.String()
	case fmt.Stringer:
		return x.String()
	case nil:
		return ""
	default:
		return fmt.Sprint(x)
	}
}

func intVal(v any) (int64, bool) {
	switch x := v.(type) {
	case int:
		return int64(x), true
	case int8:
		return int64(x), true
	case int16:
		return int64(x), true
	case int32:
		return int64(x), true
	case int64:
		return x, true
	case uint:
		return int64(x), true
	case uint64:
		return int64(x), true
	case float64:
		return int64(x), true
	case float32:
		return int64(x), true
	case json.Number:
		n, err := x.Int64()
		if err != nil {
			f, ferr := x.Float64()
			if ferr != nil {
				return 0, false
			}
			return int64(f), true
		}
		return n, true
	case string:
		s := strings.TrimSpace(x)
		if s == "" {
			return 0, false
		}
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return 0, false
		}
		return n, true
	default:
		return 0, false
	}
}

func boolVal(v any) (bool, bool) {
	switch x := v.(type) {
	case bool:
		return x, true
	case string:
		switch strings.ToLower(strings.TrimSpace(x)) {
		case "true", "1", "yes":
			return true, true
		case "false", "0", "no":
			return false, true
		}
	case float64:
		return x != 0, true
	case int:
		return x != 0, true
	case int64:
		return x != 0, true
	}
	return false, false
}

func mapVal(v any) map[string]any {
	if m, ok := v.(map[string]any); ok {
		return m
	}
	return nil
}

func mapSliceVal(v any) []map[string]any {
	switch x := v.(type) {
	case []map[string]any:
		return x
	case []any:
		out := make([]map[string]any, 0, len(x))
		for _, item := range x {
			if m, ok := item.(map[string]any); ok {
				out = append(out, m)
			}
		}
		return out
	}
	return nil
}

func stringSliceVal(v any) []string {
	switch x := v.(type) {
	case []string:
		return x
	case []any:
		out := make([]string, 0, len(x))
		for _, item := range x {
			if s := strings.TrimSpace(stringVal(item)); s != "" {
				out = append(out, s)
			}
		}
		return out
	}
	return nil
}

func dedupeStrings(in []string) []string {
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}

func extractAgentIDs(payload map[string]any) []string {
	if ids := dedupeStrings(stringSliceVal(payload["agent_ids"])); len(ids) > 0 {
		return ids
	}
	if aid := strings.TrimSpace(stringVal(payload["agent_id"])); aid != "" {
		return []string{aid}
	}
	return []string{"main"}
}
