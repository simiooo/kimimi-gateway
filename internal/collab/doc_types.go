// Package collab implements Gateway-side CRDT draft rooms on top of
// reearth/ygo plus the atomic "consume draft and enqueue prompt" transaction.
//
// Document model (docs/PLAN.md §6.5(A)): one Y.Doc owns five shared types:
//
//	text             Y.Text                    canonical wire text
//	attachment_order Y.Array<string>           ordered attachment attIds
//	attachments      Y.Map<string, JSON text>  attId -> AttachmentMeta JSON
//	command_state    Y.Map<string, JSON text>  mode / selected_skills / active_builtin_action / ...
//	meta             Y.Map<string, JSON text>  schema_version / created_at_ms / ...
//
// Every Y.Map value is stored as a Go string, matching the Flutter client's
// YMap<String, String>. Complex values (selected_skills, attachment metadata,
// active_builtin_action) are JSON text inside that string; flat scalar values
// (mode, schema_version) are plain strings like "normal" and "1". Keeping every
// map value a string avoids cross-language type conflicts.
package collab

import (
	"fmt"
	"regexp"
	"strings"
	"unicode/utf16"

	"github.com/reearth/ygo/crdt"
)

// Shared CRDT root type names (docs/PLAN.md §6.5(A)).
const (
	SharedKeyText            = "text"
	SharedKeyAttachmentOrder = "attachment_order"
	SharedKeyAttachments     = "attachments"
	SharedKeyCommandState    = "command_state"
	SharedKeyMeta            = "meta"
)

// SchemaVersion is the composer document schema version stored in meta as the
// plain string "1" (all Y.Map values are strings for Flutter YMap<String>
// parity; the string itself is valid JSON text for the numeric version).
const SchemaVersion = "1"

// command_state keys and modes (docs/PLAN.md §6.5(C)).
const (
	CommandStateKeyMode                = "mode"
	CommandStateKeySelectedSkills      = "selected_skills"
	CommandStateKeyCommandDisplayLabel = "command_display_label"
	CommandStateKeyActiveBuiltinAction = "active_builtin_action"

	CommandModeNormal        = "normal"
	CommandModeSkill         = "skill"
	CommandModeBuiltinAction = "builtin_action"
)

// Payload sources for CommitSend (docs/PLAN.md §22.15(A)).
const (
	PayloadSourceConsumeRoom  = "consume_room"
	PayloadSourceFixedPayload = "fixed_payload"
)

// Delivery modes accepted by the upstream prompt submission body.
const (
	DeliveryQueue = "queue"
	DeliverySteer = "steer"
)

// Commit result discriminator (AGENTS.md: explicit Kind enum + switch).
const (
	PromptKindPrompt        = "prompt"
	PromptKindBuiltinAction = "builtin_action"
)

// Defaults.
const (
	DefaultAgentID                = "main"
	DefaultSubscriberBuffer       = 256
	DefaultIntentTTLMs      int64 = 30 * 60 * 1000 // docs/PLAN.md §21.2 default 30 minutes
	MaxClientUpdateBytes          = 2 << 20        // 2 MiB (§22.15(A) item 1)
)

// Origin tokens passed to ygo operations. They are distinct pointers so no
// two origins alias the zero-size runtime token (ygo compares origins with ==).
var (
	originLoadSnapshot = &struct{ name string }{"load-snapshot"}
	originLoadUpdate   = &struct{ name string }{"load-update"}
	originInit         = &struct{ name string }{"init-meta"}
	originRemote       = &struct{ name string }{"remote-update"}
	originConsume      = &struct{ name string }{"consume"}
)

// AttachmentMeta is the cross-device metadata stored in the attachments Y.Map
// as JSON (docs/PLAN.md §6.5(B)). Device-private upload state stays outside the
// shared document; UpstreamFileID is an optional convenience field that may be
// carried in the JSON when the client already knows a valid upstream file id.
type AttachmentMeta struct {
	AttID            string  `json:"attId"`
	Kind             string  `json:"kind"`
	MimeType         string  `json:"mime_type,omitempty"`
	Size             int64   `json:"size,omitempty"`
	Width            *int    `json:"width,omitempty"`
	Height           *int    `json:"height,omitempty"`
	Name             string  `json:"name,omitempty"`
	CustomName       *string `json:"custom_name,omitempty"`
	IsTextFile       *bool   `json:"is_text_file,omitempty"`
	SourcePathOnHost *string `json:"source_path_on_host,omitempty"`
	UpstreamFileID   string  `json:"upstream_file_id,omitempty"`
}

// DisplayName returns custom_name ?? name, used as the wire block name.
func (m AttachmentMeta) DisplayName() string {
	if m.CustomName != nil && strings.TrimSpace(*m.CustomName) != "" {
		return *m.CustomName
	}
	return m.Name
}

// SkillItem is one entry of command_state.selected_skills (docs/PLAN.md §6.5(C)).
type SkillItem struct {
	Name         string  `json:"name"`
	Path         *string `json:"path,omitempty"`
	SourceKind   string  `json:"sourceKind,omitempty"`
	Args         *string `json:"args,omitempty"`
	SkillPathRef string  `json:"skill_path_ref,omitempty"`
}

// UpstreamSkill is the wire shape sent to the upstream prompt endpoint
// ({name, path?, args?}).
type UpstreamSkill struct {
	Name string  `json:"name"`
	Path *string `json:"path,omitempty"`
	Args *string `json:"args,omitempty"`
}

// BuiltinAction is the JSON stored in command_state.active_builtin_action.
type BuiltinAction struct {
	Action   string `json:"action"`
	DraftArg string `json:"draft_arg,omitempty"`
}

// ConsumeSnapshot is the point-in-time read of the draft document used to
// build a prompt. ConsumedChars is the consumed UTF-16 code unit length (Dart
// and Yjs indices are UTF-16 code units; Go len() is UTF-8 bytes).
type ConsumeSnapshot struct {
	WireText                string
	ConsumedChars           int
	AttachmentIDs           []string
	Attachments             map[string]AttachmentMeta
	Skills                  []SkillItem
	Mode                    string
	ActiveBuiltinAction     *BuiltinAction
	ActiveBuiltinActionJSON string
}

// ContentBlock is one upstream `content` array element.
type ContentBlock struct {
	Type   string         `json:"type"`
	Text   string         `json:"text,omitempty"`
	Path   string         `json:"path,omitempty"`
	FileID string         `json:"file_id,omitempty"`
	Name   string         `json:"name,omitempty"`
	Source *ContentSource `json:"source,omitempty"`
}

// ContentSource is the nested image source object for {type:'image'}.
type ContentSource struct {
	Kind   string `json:"kind"`
	FileID string `json:"file_id"`
}

// UpstreamBody is the frozen upstream PUT body serialised once into
// outbox_prompts.body_json. Content is []ContentBlock for consume_room and
// []map[string]any for fixed_payload; both marshal deterministically.
type UpstreamBody struct {
	Content  any             `json:"content"`
	Delivery string          `json:"delivery,omitempty"`
	AgentID  string          `json:"agent_id,omitempty"`
	Skills   []UpstreamSkill `json:"skills,omitempty"`
}

var inlineAttachmentRe = regexp.MustCompile(`\[[^\]\n]*\]\(kimi-code-composer://attachments/([^)\s]+)\)`)

// utf16Length counts UTF-16 code units like Dart String.length and Yjs YText.
func utf16Length(s string) int {
	n := 0
	for _, r := range s {
		if r > 0xFFFF {
			n += 2
		} else {
			n++
		}
	}
	return n
}

// utf16OffsetToByteIndex converts a UTF-16 code unit offset into a UTF-8 byte
// index in s, clamping to [0, len(s)]. Returned offsets are only used for Go
// string slicing, never as YText indices.
func utf16OffsetToByteIndex(s string, offset int) int {
	if offset <= 0 {
		return 0
	}
	units := 0
	for i, r := range s {
		if units >= offset {
			return i
		}
		if r > 0xFFFF {
			units += 2
		} else {
			units++
		}
	}
	return len(s)
}

// extractInlineAttachmentIDs returns attIds referenced by inline composer
// attachment links in wire order, preserving first-occurrence order.
func extractInlineAttachmentIDs(wireText string) []string {
	matches := inlineAttachmentRe.FindAllStringSubmatch(wireText, -1)
	if len(matches) == 0 {
		return nil
	}
	out := make([]string, 0, len(matches))
	for _, m := range matches {
		if len(m) < 2 || m[1] == "" {
			continue
		}
		out = append(out, m[1])
	}
	return out
}

// getMapString reads a string value from a Y.Map. Y.Map.Get acquires the
// document read lock, so callers must not invoke it inside doc.Transact.
func getMapString(m *crdt.YMap, key string) (string, bool) {
	v, ok := m.Get(key)
	if !ok || v == nil {
		return "", false
	}
	switch s := v.(type) {
	case string:
		return s, true
	case []byte:
		return string(s), true
	default:
		return fmt.Sprintf("%v", v), true
	}
}

// utf16Decode is used by tests and helpers that need to verify string lengths
// against Go's unicode/utf16 package.
func utf16Decode(s string) []uint16 {
	return utf16.Encode([]rune(s))
}
