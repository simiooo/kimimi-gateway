package projects

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

// preferenceKind mirrors upstream UI_PREFERENCE_DEFINITIONS merge kinds.
type preferenceKind int

const (
	prefScalar preferenceKind = iota
	prefFlag
	prefSet
	prefOrdered
	prefMap
)

// allowedPreferenceKeys is the Gateway whitelist of UI preference keys that
// may be read/proxied and patched (§22.3(B)). Sensitive/global keys outside
// this list (workspace visibility, hidden workspaces, etc.) are rejected.
var allowedPreferenceKeys = map[string]preferenceKind{
	"sidebar.pinned_sessions":                 prefSet,
	"sidebar.view_mode":                       prefScalar,
	"sidebar.workspace_sort":                  prefScalar,
	"sidebar.pinned_session_display_mode":     prefScalar,
	"sidebar.sessions_section_collapsed":      prefScalar,
	"sidebar.pinned_collapsed":                prefScalar,
	"sidebar.recent_emojis":                   prefOrdered,
	"models.recent_ids":                       prefOrdered,
	"composer.running_send_mode":              prefScalar,
	"notice.cli_session_import_dismissed":     prefFlag,
	"notice.running_send_steer_tip_dismissed": prefFlag,
	"onboarding.completed":                    prefFlag,
}

const pinnedSessionsKey = "sidebar.pinned_sessions"

// GetUIPreferences reads upstream /ui-preferences and filters
// sidebar.pinned_sessions down to sessions the current principal may read, so
// the shared global file never leaks another user's private session ids.
func (s *Service) GetUIPreferences(ctx context.Context, p tenancy.Principal) (*UIPreferences, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	resp, err := s.doUpstream(ctx, "GET", "/api/v1/ui-preferences", nil, nil)
	if err != nil {
		return nil, err
	}
	var out UIPreferences
	if err := decodeUpstreamData(resp, &out); err != nil {
		return nil, err
	}
	if out.Values == nil {
		out.Values = map[string]json.RawMessage{}
	}
	if raw, ok := out.Values[pinnedSessionsKey]; ok {
		filtered := s.filterPinnedSessions(ctx, p, raw)
		encoded, merr := json.Marshal(filtered)
		if merr != nil {
			return nil, fmt.Errorf("projects: marshal filtered pinned sessions: %w", merr)
		}
		out.Values[pinnedSessionsKey] = encoded
	}
	return &out, nil
}

// filterPinnedSessions keeps only elements whose session id is readable by p.
// Malformed/non-array values are collapsed to an empty array.
func (s *Service) filterPinnedSessions(ctx context.Context, p tenancy.Principal, raw json.RawMessage) []json.RawMessage {
	var items []json.RawMessage
	if err := json.Unmarshal(raw, &items); err != nil {
		return []json.RawMessage{}
	}
	kept := make([]json.RawMessage, 0, len(items))
	for _, item := range items {
		sid := extractSessionID(item)
		if sid == "" {
			continue
		}
		if s.sessionVisible(ctx, p, sid) {
			kept = append(kept, item)
		}
	}
	return kept
}

func extractSessionID(item json.RawMessage) string {
	trimmed := bytes.TrimSpace(item)
	if len(trimmed) == 0 {
		return ""
	}
	if trimmed[0] == '"' {
		var sid string
		if err := json.Unmarshal(trimmed, &sid); err == nil {
			return sid
		}
		return ""
	}
	if trimmed[0] == '{' {
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(trimmed, &obj); err != nil {
			return ""
		}
		for _, key := range []string{"session_id", "id"} {
			if v, ok := obj[key]; ok {
				var sid string
				if err := json.Unmarshal(v, &sid); err == nil {
					return sid
				}
			}
		}
	}
	return ""
}

func (s *Service) sessionVisible(ctx context.Context, p tenancy.Principal, sessionID string) bool {
	if sessionID == "" {
		return false
	}
	if p.IsAdmin() {
		return true
	}
	if s.resolver == nil {
		return false
	}
	d, err := s.resolver.Resolve(ctx, p, tenancy.ResourceRef{SessionID: sessionID})
	if err != nil {
		return false
	}
	return d.CanRead
}

// PatchUIPreferences validates the PATCH ops against the whitelist and merge
// rules, drops sidebar.pinned_sessions add/remove ops targeting sessions not
// visible to p (counted in IgnoredOps), and proxies the remaining ops upstream.
func (s *Service) PatchUIPreferences(ctx context.Context, p tenancy.Principal, req PatchUIPreferencesRequest) (*PatchUIPreferencesResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(req.Ops) == 0 {
		return nil, invalidInputf("ops must contain at least one operation")
	}
	if len(req.Ops) > 200 {
		return nil, invalidInputf("ops exceeds 200 operations")
	}
	filtered := make([]UIPreferenceOp, 0, len(req.Ops))
	ignored := 0
	for _, op := range req.Ops {
		kind, ok := allowedPreferenceKeys[op.Key]
		if !ok {
			return nil, fmt.Errorf("%w: %s", ErrUIPreferenceKeyForbidden, op.Key)
		}
		ignore, err := s.validatePreferenceOp(ctx, p, op, kind)
		if err != nil {
			return nil, err
		}
		if ignore {
			ignored++
			continue
		}
		filtered = append(filtered, op)
	}
	if len(filtered) == 0 {
		revision := 0
		if resp, gerr := s.doUpstream(ctx, "GET", "/api/v1/ui-preferences", nil, nil); gerr == nil {
			var current UIPreferences
			if derr := decodeUpstreamData(resp, &current); derr == nil {
				revision = current.Revision
			}
		}
		return &PatchUIPreferencesResult{Revision: revision, Changed: map[string]any{}, IgnoredOps: ignored}, nil
	}
	body := struct {
		Ops      []UIPreferenceOp `json:"ops"`
		ClientID string           `json:"client_id,omitempty"`
	}{Ops: filtered, ClientID: req.ClientID}
	resp, err := s.doUpstream(ctx, "PATCH", "/api/v1/ui-preferences", body, nil)
	if err != nil {
		return nil, err
	}
	var out PatchUIPreferencesResult
	if err := decodeUpstreamData(resp, &out); err != nil {
		return nil, err
	}
	if out.Changed == nil {
		out.Changed = map[string]any{}
	}
	out.IgnoredOps = ignored
	return &out, nil
}

// validatePreferenceOp enforces op/merge type rules and visibility for
// pinned_sessions. ignore=true means the op is silently skipped (invisible
// pinned session), not a request failure.
func (s *Service) validatePreferenceOp(ctx context.Context, p tenancy.Principal, op UIPreferenceOp, kind preferenceKind) (ignore bool, err error) {
	opName := strings.ToLower(strings.TrimSpace(op.Op))
	switch kind {
	case prefSet, prefOrdered:
		switch opName {
		case "add", "remove":
			sid, ok := rawJSONString(op.Value)
			if !ok || sid == "" {
				return false, fmt.Errorf("%w: %s %s requires a single string value", ErrUIPreferenceTypeMismatch, opName, op.Key)
			}
			if op.Key == pinnedSessionsKey && !s.sessionVisible(ctx, p, sid) {
				return true, nil
			}
			return false, nil
		default:
			return false, fmt.Errorf("%w: %s is not allowed for %s", ErrUIPreferenceTypeMismatch, opName, op.Key)
		}
	case prefScalar:
		switch opName {
		case "set":
			if !rawPresent(op.Value) {
				return false, fmt.Errorf("%w: set %s requires a value", ErrUIPreferenceTypeMismatch, op.Key)
			}
			if op.Key == "composer.running_send_mode" {
				if _, ok := rawJSONString(op.Value); !ok {
					return false, fmt.Errorf("%w: %s must be a string", ErrUIPreferenceTypeMismatch, op.Key)
				}
				return false, nil
			}
			if !isJSONScalar(op.Value) {
				return false, fmt.Errorf("%w: %s must be a scalar", ErrUIPreferenceTypeMismatch, op.Key)
			}
			return false, nil
		case "unset":
			return false, nil
		default:
			return false, fmt.Errorf("%w: %s is not allowed for scalar %s", ErrUIPreferenceTypeMismatch, opName, op.Key)
		}
	case prefFlag:
		switch opName {
		case "set":
			if !isJSONBool(op.Value) {
				return false, fmt.Errorf("%w: %s must be a boolean", ErrUIPreferenceTypeMismatch, op.Key)
			}
			return false, nil
		case "unset":
			return false, nil
		default:
			return false, fmt.Errorf("%w: %s is not allowed for flag %s", ErrUIPreferenceTypeMismatch, opName, op.Key)
		}
	case prefMap:
		switch opName {
		case "set_field":
			if strings.TrimSpace(op.Field) == "" || !rawPresent(op.Value) {
				return false, fmt.Errorf("%w: set_field %s requires field and value", ErrUIPreferenceTypeMismatch, op.Key)
			}
			return false, nil
		case "unset_field":
			if strings.TrimSpace(op.Field) == "" {
				return false, fmt.Errorf("%w: unset_field %s requires field", ErrUIPreferenceTypeMismatch, op.Key)
			}
			return false, nil
		default:
			return false, fmt.Errorf("%w: %s is not allowed for map %s", ErrUIPreferenceTypeMismatch, opName, op.Key)
		}
	default:
		return false, fmt.Errorf("%w: unsupported preference kind", ErrUIPreferenceTypeMismatch)
	}
}

func rawPresent(raw json.RawMessage) bool {
	return len(bytes.TrimSpace(raw)) > 0
}

func rawJSONString(raw json.RawMessage) (string, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '"' {
		return "", false
	}
	var s string
	if err := json.Unmarshal(trimmed, &s); err != nil {
		return "", false
	}
	return s, true
}

func isJSONBool(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	return string(trimmed) == "true" || string(trimmed) == "false"
}

func isJSONScalar(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return false
	}
	switch trimmed[0] {
	case '{', '[', 'n': // null is not a valid scalar preference value
		return false
	default:
		return true
	}
}
