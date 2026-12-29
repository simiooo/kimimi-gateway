package collab

import (
	"encoding/json"
	"fmt"
	"strings"
)

// AttachmentResolver resolves the current upstream file_id for an attachment
// about to be sent. The upper layer injects it into CommitInput so the room
// can run the pre-check before the first PUT and freeze body_json once (docs
// PLAN §6.3: attachment transfer may finish later; body_json never changes
// after enqueue). Returning Ready=false (or an empty file id) makes CommitSend
// fail with ErrAttachmentPending without consuming the draft.
type AttachmentResolver interface {
	ResolveAttachment(attID string, meta AttachmentMeta) (UpstreamFileID string, Ready bool, err error)
}

// AttachmentResolverFunc adapts a function to AttachmentResolver.
type AttachmentResolverFunc func(attID string, meta AttachmentMeta) (string, bool, error)

// ResolveAttachment implements AttachmentResolver.
func (f AttachmentResolverFunc) ResolveAttachment(attID string, meta AttachmentMeta) (string, bool, error) {
	return f(attID, meta)
}

// BodyBuildOptions configures BuildUpstreamBody.
type BodyBuildOptions struct {
	Delivery string
	AgentID  string
	Resolver AttachmentResolver
}

// BuiltPrompt is the output of BuildUpstreamBody for a consume_room snapshot.
type BuiltPrompt struct {
	// Kind is PromptKindPrompt or PromptKindBuiltinAction.
	Kind      string
	Action    string
	ActionArg string
	// Body/BodyJSON are populated for PromptKindPrompt.
	Body     *UpstreamBody
	BodyJSON []byte
	// ConsumedAttachmentIDs lists attachments included in content (all of
	// snap.AttachmentIDs on success).
	ConsumedAttachmentIDs []string
	// ConsumedSkills are the skills included in the body.
	ConsumedSkills []UpstreamSkill
	// ResetCommandState is true when command_state must be reset to normal
	// after consuming skills or a builtin action.
	ResetCommandState bool
	// ConsumeAttachments is true for normal prompts (attachments are part of
	// the sent payload and are removed from the draft).
	ConsumeAttachments bool
	// ConsumedText is the wire text snapshot consumed by this prompt.
	ConsumedText  string
	ConsumedChars int
}

// extractSnapshotLocked reads the current draft state into a ConsumeSnapshot.
// Caller MUST hold room.mu and MUST NOT call it inside doc.Transact.
func extractSnapshotLocked(r *Room) (*ConsumeSnapshot, error) {
	wire := r.text.ToString()
	snap := &ConsumeSnapshot{
		WireText:      wire,
		ConsumedChars: utf16Length(wire),
		Attachments:   make(map[string]AttachmentMeta),
		Mode:          CommandModeNormal,
	}

	if mode, ok := getMapString(r.cmd, CommandStateKeyMode); ok && mode != "" {
		snap.Mode = mode
	}
	switch snap.Mode {
	case CommandModeNormal, CommandModeSkill, CommandModeBuiltinAction:
	default:
		return nil, fmt.Errorf("%w: unknown mode %q", ErrInvalidCommandState, snap.Mode)
	}
	if raw, ok := getMapString(r.cmd, CommandStateKeySelectedSkills); ok && strings.TrimSpace(raw) != "" {
		var skills []SkillItem
		if err := json.Unmarshal([]byte(raw), &skills); err != nil {
			return nil, fmt.Errorf("%w: selected_skills: %v", ErrInvalidCommandState, err)
		}
		snap.Skills = skills
	}
	if raw, ok := getMapString(r.cmd, CommandStateKeyActiveBuiltinAction); ok && strings.TrimSpace(raw) != "" {
		var act BuiltinAction
		if err := json.Unmarshal([]byte(raw), &act); err != nil {
			return nil, fmt.Errorf("%w: active_builtin_action: %v", ErrInvalidCommandState, err)
		}
		snap.ActiveBuiltinAction = &act
		snap.ActiveBuiltinActionJSON = raw
	}

	// Attachment order: every item in attachment_order is sent with the
	// message (docs/PLAN.md §6.5(F)), followed by additional inline
	// attachment references found in the wire text, deduped in order.
	orderRaw := r.order.ToSlice()
	orderIDs := make([]string, 0, len(orderRaw))
	for _, v := range orderRaw {
		if s, ok := v.(string); ok && s != "" {
			orderIDs = append(orderIDs, s)
		}
	}
	inlineIDs := extractInlineAttachmentIDs(wire)
	seen := make(map[string]bool)
	for _, id := range append(orderIDs, inlineIDs...) {
		if id == "" || seen[id] {
			continue
		}
		raw, ok := getMapString(r.atts, id)
		if !ok {
			// Orphan attachment_order entry without metadata: skip it rather
			// than failing the whole send.
			continue
		}
		var meta AttachmentMeta
		if err := json.Unmarshal([]byte(raw), &meta); err != nil {
			return nil, fmt.Errorf("%w: attachment %s: %v", ErrInvalidAttachmentMeta, id, err)
		}
		if meta.AttID == "" {
			meta.AttID = id
		}
		seen[id] = true
		snap.AttachmentIDs = append(snap.AttachmentIDs, id)
		snap.Attachments[id] = meta
	}
	return snap, nil
}

// BuildUpstreamBody converts a draft snapshot into the frozen upstream body
// (or a builtin action discriminator). It performs no I/O.
//
// Rules:
//   - Whitespace-only text produces no text block; if there are no
//     attachments and no skills either, ErrNothingToSend is returned.
//   - Attachments are resolved to upstream file ids via opts.Resolver (unless
//     they carry source_path_on_host, which is sent as {type:'file', path}).
//     Any not-ready attachment fails the whole build with ErrAttachmentPending.
//   - command_state.mode == 'skill' or non-empty selected_skills produces the
//     upstream `skills` array ({name, path?, args?}); empty args are omitted.
//   - mode == 'builtin_action' yields Kind=builtin_action with Action/Arg and
//     no upstream prompt body.
func BuildUpstreamBody(snap *ConsumeSnapshot, opts BodyBuildOptions) (*BuiltPrompt, error) {
	if snap == nil {
		return nil, ErrNothingToSend
	}
	agentID := opts.AgentID
	if agentID == "" {
		agentID = DefaultAgentID
	}

	if snap.Mode == CommandModeBuiltinAction {
		if snap.ActiveBuiltinAction == nil || strings.TrimSpace(snap.ActiveBuiltinAction.Action) == "" {
			return nil, ErrInvalidBuiltinAction
		}
		return &BuiltPrompt{
			Kind:               PromptKindBuiltinAction,
			Action:             snap.ActiveBuiltinAction.Action,
			ActionArg:          snap.ActiveBuiltinAction.DraftArg,
			ResetCommandState:  true,
			ConsumeAttachments: false,
			ConsumedText:       snap.WireText,
			ConsumedChars:      snap.ConsumedChars,
		}, nil
	}

	content := make([]ContentBlock, 0, 1+len(snap.AttachmentIDs))
	if strings.TrimSpace(snap.WireText) != "" {
		content = append(content, ContentBlock{Type: "text", Text: snap.WireText})
	}
	for _, id := range snap.AttachmentIDs {
		meta, ok := snap.Attachments[id]
		if !ok {
			return nil, fmt.Errorf("%w: attachment %s metadata missing", ErrAttachmentPending, id)
		}
		if meta.SourcePathOnHost != nil && strings.TrimSpace(*meta.SourcePathOnHost) != "" {
			content = append(content, ContentBlock{Type: "file", Path: *meta.SourcePathOnHost})
			continue
		}
		var fileID string
		if opts.Resolver != nil {
			resolved, ready, err := opts.Resolver.ResolveAttachment(id, meta)
			if err != nil {
				return nil, fmt.Errorf("collab: resolve attachment %s: %w", id, err)
			}
			if !ready || strings.TrimSpace(resolved) == "" {
				return nil, fmt.Errorf("%w: %s", ErrAttachmentPending, id)
			}
			fileID = resolved
		} else if strings.TrimSpace(meta.UpstreamFileID) != "" {
			fileID = meta.UpstreamFileID
		} else {
			return nil, fmt.Errorf("%w: %s", ErrAttachmentPending, id)
		}
		if meta.Kind == "image" {
			content = append(content, ContentBlock{
				Type:   "image",
				Source: &ContentSource{Kind: "file", FileID: fileID},
			})
			continue
		}
		content = append(content, ContentBlock{
			Type:   "file",
			FileID: fileID,
			Name:   meta.DisplayName(),
		})
	}

	var skillsOut []UpstreamSkill
	skillsActive := snap.Mode == CommandModeSkill || len(snap.Skills) > 0
	if skillsActive {
		for i, sk := range snap.Skills {
			if strings.TrimSpace(sk.Name) == "" {
				return nil, fmt.Errorf("%w: selected_skills[%d] missing name", ErrInvalidCommandState, i)
			}
			out := UpstreamSkill{Name: sk.Name, Path: sk.Path}
			if sk.Args != nil && strings.TrimSpace(*sk.Args) != "" {
				a := *sk.Args
				out.Args = &a
			}
			skillsOut = append(skillsOut, out)
		}
	}

	if len(content) == 0 && len(skillsOut) == 0 {
		return nil, ErrNothingToSend
	}

	body := &UpstreamBody{
		Content:  content,
		Delivery: opts.Delivery,
		Skills:   skillsOut,
	}
	if agentID != "" && agentID != DefaultAgentID {
		body.AgentID = agentID
	}
	bodyJSON, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrMixedBodyBuild, err)
	}
	consumedAtts := append([]string(nil), snap.AttachmentIDs...)
	return &BuiltPrompt{
		Kind:                  PromptKindPrompt,
		Body:                  body,
		BodyJSON:              bodyJSON,
		ConsumedAttachmentIDs: consumedAtts,
		ConsumedSkills:        skillsOut,
		ResetCommandState:     skillsActive || snap.Mode == CommandModeBuiltinAction,
		ConsumeAttachments:    true,
		ConsumedText:          snap.WireText,
		ConsumedChars:         snap.ConsumedChars,
	}, nil
}

// buildFixedBody serialises the caller-supplied fixed content/skills snapshot
// for payload_source='fixed_payload' (docs/PLAN.md §22.15(A)). The draft room
// is never read for content in this mode.
func buildFixedBody(content []map[string]any, skills []SkillItem, delivery, agentID string) (*UpstreamBody, []byte, []UpstreamSkill, error) {
	if len(content) == 0 && len(skills) == 0 {
		return nil, nil, nil, ErrNothingToSend
	}
	if agentID == "" {
		agentID = DefaultAgentID
	}
	var contentOut any = content
	if content == nil {
		contentOut = []map[string]any{}
	}
	var skillsOut []UpstreamSkill
	for i, sk := range skills {
		if strings.TrimSpace(sk.Name) == "" {
			return nil, nil, nil, fmt.Errorf("%w: fixed skills[%d] missing name", ErrInvalidCommandState, i)
		}
		out := UpstreamSkill{Name: sk.Name, Path: sk.Path}
		if sk.Args != nil && strings.TrimSpace(*sk.Args) != "" {
			a := *sk.Args
			out.Args = &a
		}
		skillsOut = append(skillsOut, out)
	}
	body := &UpstreamBody{
		Content:  contentOut,
		Delivery: delivery,
		Skills:   skillsOut,
	}
	if agentID != "" && agentID != DefaultAgentID {
		body.AgentID = agentID
	}
	b, err := json.Marshal(body)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("%w: %v", ErrMixedBodyBuild, err)
	}
	return body, b, skillsOut, nil
}
