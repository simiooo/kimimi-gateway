package attachments

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/simiooo/kimimi-gateway/internal/collab"
	"github.com/simiooo/kimimi-gateway/internal/delivery"
)

// Compile-time interface assertions for cross-package integration.
var (
	_ collab.AttachmentResolver     = (*Service)(nil)
	_ delivery.AttachmentRefresher  = (*Service)(nil)
	_ delivery.AttachmentReuploader = (*Service)(nil)
)

// ResolveAttachment implements collab.AttachmentResolver.
//
// Convention: the client uploads attachments using its composer attId as
// client_file_id, so attID (the Y.Doc attachments map key / attachment_order
// entry) is looked up as gateway_attachments.client_file_id. collab calls this
// from CommitSend after room/session authorization has already succeeded; the
// method only resolves the current upstream file_id and never returns file
// contents, so the trust boundary is the authenticated room path.
//
// Rules:
//   - ready_upstream with non-empty upstream_file_id and expires_at_ms not
//     within the expiry threshold (≤5min) → (file_id, true, nil);
//   - ready_upstream but expiring/expired → bump upload_epoch and enqueue a
//     background retransfer (when River is configured) and return ready=false
//     so CommitSend yields ErrAttachmentPending; without River a synchronous
//     reupload is attempted;
//   - ready_local/transferring/receiving/failed → ("", false, nil);
//   - missing row → fall back to meta.UpstreamFileID when the client supplied
//     one directly, otherwise ("", false, nil).
func (s *Service) ResolveAttachment(attID string, meta collab.AttachmentMeta) (string, bool, error) {
	id := strings.TrimSpace(attID)
	if id == "" {
		id = strings.TrimSpace(meta.AttID)
	}
	if id == "" {
		if strings.TrimSpace(meta.UpstreamFileID) != "" {
			return meta.UpstreamFileID, true, nil
		}
		return "", false, nil
	}
	if err := ValidateClientFileID(id); err != nil {
		if strings.TrimSpace(meta.UpstreamFileID) != "" {
			return meta.UpstreamFileID, true, nil
		}
		return "", false, nil
	}
	ctx := context.Background()
	row, err := s.getAttachment(ctx, id)
	if errors.Is(err, ErrNotFound) {
		if strings.TrimSpace(meta.UpstreamFileID) != "" {
			return meta.UpstreamFileID, true, nil
		}
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	if row.UploadState == StateReadyUpstream && row.UpstreamFileID != nil && strings.TrimSpace(*row.UpstreamFileID) != "" {
		if !s.IsExpiring(row, s.now()) {
			return *row.UpstreamFileID, true, nil
		}
		if s.riverClient() != nil {
			if _, eerr := s.EnqueueRetransfer(ctx, id, "expired"); eerr != nil {
				return "", false, eerr
			}
			return "", false, nil
		}
		newFID, rerr := s.reuploadNow(ctx, id, "expired")
		if rerr != nil {
			return "", false, rerr
		}
		if newFID != "" {
			return newFID, true, nil
		}
		return "", false, nil
	}
	return "", false, nil
}

// RefreshPromptFileIDs implements delivery.AttachmentRefresher: it is invoked
// once before the first upstream prompt PUT. Every "file_id" string value in
// bodyJSON is resolved back to its local original via the alias table; files
// whose expires_at_ms is within the expiry threshold (≤5min) or already past
// are synchronously re-uploaded to upstream, producing a fresh file_id that
// replaces the old one in the returned body JSON. If nothing is expiring the
// original bytes are returned unchanged with changed=false.
func (s *Service) RefreshPromptFileIDs(ctx context.Context, bodyJSON []byte) ([]byte, bool, error) {
	return s.rewritePromptFileIDs(ctx, bodyJSON, false)
}

// ReuploadStaleFiles implements delivery.AttachmentReuploader: invoked only
// after an explicit upstream 41003/40407 rejection. It force re-uploads every
// referenced file_id that has a local original (regardless of expires_at_ms)
// and returns a body JSON with the new file_ids. Unknown upstream file_ids
// (for example files uploaded directly upstream without the Gateway) are left
// untouched; the delivery orchestrator then settles the failure when no local
// original can repair it.
func (s *Service) ReuploadStaleFiles(ctx context.Context, bodyJSON []byte) ([]byte, bool, error) {
	return s.rewritePromptFileIDs(ctx, bodyJSON, true)
}

func (s *Service) rewritePromptFileIDs(ctx context.Context, bodyJSON []byte, force bool) ([]byte, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(bytes.TrimSpace(bodyJSON)) == 0 {
		return bodyJSON, false, nil
	}
	root, err := decodeJSONTree(bodyJSON)
	if err != nil {
		return nil, false, fmt.Errorf("attachments: decode prompt body: %w", err)
	}
	ids := collectFileIDs(root)
	if len(ids) == 0 {
		return bodyJSON, false, nil
	}
	sort.Strings(ids)

	repl := make(map[string]string)
	for _, fileID := range ids {
		cid, lerr := s.lookupClientFileIDByUpstream(ctx, fileID)
		if errors.Is(lerr, ErrNotFound) {
			// No local original (direct upstream upload): leave untouched.
			continue
		}
		if lerr != nil {
			return nil, false, lerr
		}
		row, rerr := s.getAttachment(ctx, cid)
		if errors.Is(rerr, ErrNotFound) {
			continue
		}
		if rerr != nil {
			return nil, false, rerr
		}
		if !force && !s.IsExpiring(row, s.now()) {
			continue
		}
		newFID, uerr := s.reuploadNow(ctx, cid, reuploadReason(force))
		if uerr != nil {
			return nil, false, fmt.Errorf("attachments: reupload %s: %w", cid, uerr)
		}
		if newFID != "" && newFID != fileID {
			repl[fileID] = newFID
		}
	}
	if len(repl) == 0 {
		return bodyJSON, false, nil
	}
	if !replaceFileIDValues(root, repl) {
		return bodyJSON, false, nil
	}
	out, merr := json.Marshal(root)
	if merr != nil {
		return nil, false, fmt.Errorf("attachments: encode prompt body: %w", merr)
	}
	if bytes.Equal(out, bodyJSON) {
		return bodyJSON, false, nil
	}
	return out, true, nil
}

func reuploadReason(force bool) string {
	if force {
		return "stale"
	}
	return "expired"
}

func decodeJSONTree(raw []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var root any
	if err := dec.Decode(&root); err != nil {
		return nil, err
	}
	return root, nil
}

func collectFileIDs(v any) []string {
	set := make(map[string]struct{})
	var walk func(any)
	walk = func(node any) {
		switch t := node.(type) {
		case map[string]any:
			if fid, ok := t["file_id"].(string); ok && strings.TrimSpace(fid) != "" {
				set[fid] = struct{}{}
			}
			for _, child := range t {
				walk(child)
			}
		case []any:
			for _, child := range t {
				walk(child)
			}
		}
	}
	walk(v)
	out := make([]string, 0, len(set))
	for id := range set {
		out = append(out, id)
	}
	return out
}

func replaceFileIDValues(v any, repl map[string]string) bool {
	switch t := v.(type) {
	case map[string]any:
		changed := false
		if fid, ok := t["file_id"].(string); ok {
			if nf, ok := repl[fid]; ok {
				t["file_id"] = nf
				changed = true
			}
		}
		for _, child := range t {
			if replaceFileIDValues(child, repl) {
				changed = true
			}
		}
		return changed
	case []any:
		changed := false
		for _, child := range t {
			if replaceFileIDValues(child, repl) {
				changed = true
			}
		}
		return changed
	}
	return false
}
