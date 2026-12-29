package autorecover

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/oklog/ulid/v2"
	"github.com/uptrace/bun"
)

// NoteKind enumerates context_notes.kind.
type NoteKind string

const (
	NoteKindBridgeError    NoteKind = "bridge_error"
	NoteKindProcessRestart NoteKind = "process_restart"
	NoteKindEnvChange      NoteKind = "env_change"
	NoteKindAttachmentNote NoteKind = "attachment_note"
	NoteKindRecoveryHint   NoteKind = "recovery_hint"
)

// NoteStatus enumerates context_notes.status.
type NoteStatus string

const (
	NoteStatusPending   NoteStatus = "pending"
	NoteStatusDelivered NoteStatus = "delivered"
	NoteStatusConsumed  NoteStatus = "consumed"
	NoteStatusExhausted NoteStatus = "exhausted"
	NoteStatusCancelled NoteStatus = "cancelled"
)

// Hook additionalContext hard limits (PLAN §22.17(I)(2)).
const (
	DefaultMaxClaimNotes      = 3
	DefaultMaxTotalRunes      = 2000
	DefaultMaxPerNoteRunes    = 800
	DefaultMaxDeliveries      = 2
	DefaultRequeueWindowMs    = 120_000
	DefaultNoteRetentionMs    = 24 * 60 * 60 * 1000
	RelayNoteAnchorPrefixRune = 10
)

// ErrNoteServiceUnavailable is returned when a NoteService has no DB.
var ErrNoteServiceUnavailable = errors.New("autorecover: note service has no database")

// InputNote is the input for EnqueueNote.
type InputNote struct {
	NoteID        string
	SessionID     string
	AgentID       string
	Body          string
	Kind          NoteKind
	MaxDeliveries int
	CreatedAtMs   int64
}

// ContextNote mirrors one context_notes row.
type ContextNote struct {
	NoteID         string     `json:"note_id"`
	SessionID      string     `json:"session_id"`
	AgentID        string     `json:"agent_id"`
	Body           string     `json:"body"`
	Kind           NoteKind   `json:"kind"`
	Status         NoteStatus `json:"status"`
	DeliveryCount  int        `json:"delivery_count"`
	MaxDeliveries  int        `json:"max_deliveries"`
	DeliveredAtMs  *int64     `json:"delivered_at_ms"`
	LastClaimToken *string    `json:"last_claim_token"`
	CreatedAtMs    int64      `json:"created_at_ms"`
	UpdatedAtMs    int64      `json:"updated_at_ms"`
}

// ClaimedNote is one note claimed by ClaimNotesForHook.
type ClaimedNote struct {
	NoteID        string   `json:"note_id"`
	Kind          NoteKind `json:"kind"`
	Text          string   `json:"text"`
	DeliveryCount int      `json:"delivery_count"`
}

// NoteService persists and atomically claims pending context notes.
type NoteService struct {
	DB    *bun.DB
	Clock func() time.Time
}

// NewNoteService creates a NoteService. Clock defaults to time.Now.
func NewNoteService(db *bun.DB) *NoteService {
	return &NoteService{DB: db, Clock: time.Now}
}

func (s *NoteService) now() time.Time {
	if s != nil && s.Clock != nil {
		return s.Clock()
	}
	return time.Now()
}

const noteColumns = `note_id, session_id, agent_id, body, kind, status,
	delivery_count, max_deliveries, delivered_at_ms, last_claim_token,
	created_at_ms, updated_at_ms`

func scanContextNote(scanner interface{ Scan(dest ...any) error }) (*ContextNote, error) {
	var n ContextNote
	var kind, status string
	var deliveredAt sql.NullInt64
	var lastClaim sql.NullString
	if err := scanner.Scan(
		&n.NoteID,
		&n.SessionID,
		&n.AgentID,
		&n.Body,
		&kind,
		&status,
		&n.DeliveryCount,
		&n.MaxDeliveries,
		&deliveredAt,
		&lastClaim,
		&n.CreatedAtMs,
		&n.UpdatedAtMs,
	); err != nil {
		return nil, err
	}
	n.Kind = NoteKind(kind)
	n.Status = NoteStatus(status)
	if deliveredAt.Valid {
		v := deliveredAt.Int64
		n.DeliveredAtMs = &v
	}
	if lastClaim.Valid {
		v := lastClaim.String
		n.LastClaimToken = &v
	}
	return &n, nil
}

// EnqueueNote inserts a new pending note. NoteID is generated with ulid.Make
// when left empty, AgentID defaults to "*" (matches all agents), Kind
// defaults to bridge_error and MaxDeliveries defaults to 2.
func (s *NoteService) EnqueueNote(ctx context.Context, input InputNote) (*ContextNote, error) {
	if s == nil || s.DB == nil {
		return nil, ErrNoteServiceUnavailable
	}
	if strings.TrimSpace(input.SessionID) == "" {
		return nil, errors.New("autorecover: enqueue note requires session_id")
	}
	noteID := strings.TrimSpace(input.NoteID)
	if noteID == "" {
		noteID = ulid.Make().String()
	}
	agentID := strings.TrimSpace(input.AgentID)
	if agentID == "" {
		agentID = "*"
	}
	kind := input.Kind
	if kind == "" {
		kind = NoteKindBridgeError
	}
	maxDeliveries := input.MaxDeliveries
	if maxDeliveries <= 0 {
		maxDeliveries = DefaultMaxDeliveries
	}
	nowMs := input.CreatedAtMs
	if nowMs <= 0 {
		nowMs = timeToMs(s.now())
	}
	note := &ContextNote{
		NoteID:        noteID,
		SessionID:     input.SessionID,
		AgentID:       agentID,
		Body:          input.Body,
		Kind:          kind,
		Status:        NoteStatusPending,
		DeliveryCount: 0,
		MaxDeliveries: maxDeliveries,
		CreatedAtMs:   nowMs,
		UpdatedAtMs:   nowMs,
	}
	_, err := s.DB.ExecContext(ctx,
		`INSERT INTO context_notes (note_id, session_id, agent_id, body, kind, status,
			delivery_count, max_deliveries, delivered_at_ms, last_claim_token,
			created_at_ms, updated_at_ms)
		VALUES (?, ?, ?, ?, ?, ?, 0, ?, NULL, NULL, ?, ?)`,
		note.NoteID, note.SessionID, note.AgentID, note.Body, string(note.Kind), string(note.Status),
		note.MaxDeliveries, note.CreatedAtMs, note.UpdatedAtMs,
	)
	if err != nil {
		return nil, fmt.Errorf("autorecover: enqueue note: %w", err)
	}
	return note, nil
}

// noteAnchor builds the machine-readable dedupe anchor appended to the end of
// an injected note body.
func noteAnchor(noteID string) string {
	prefix := truncateRunes(noteID, RelayNoteAnchorPrefixRune)
	return "[relay_note_id:" + prefix + "]"
}

// renderNoteText trims the note body to maxPerNoteRunes runes (UTF-8 safe,
// rune-counted) and appends the relay_note_id anchor at the end.
func renderNoteText(body, noteID string, maxPerNoteRunes int) string {
	if maxPerNoteRunes <= 0 {
		maxPerNoteRunes = DefaultMaxPerNoteRunes
	}
	trimmed := truncateRunes(strings.TrimRight(body, "\n"), maxPerNoteRunes)
	if trimmed == "" {
		return noteAnchor(noteID)
	}
	return trimmed + "\n" + noteAnchor(noteID)
}

// ClaimNotesForHook atomically claims pending notes in a single write
// transaction and returns the claimed notes plus the concatenated
// additionalContext string (notes joined by "\n", total runes bounded by
// maxTotalRunes).
//
// Limits: maxCount defaults to 3 and is clamped to at most 3; maxTotalRunes
// defaults to 2000 and is clamped to at most 2000; maxPerNoteRunes defaults
// to 800 and is clamped to at most 800. Per-note body is rune-trimmed to
// maxPerNoteRunes before the relay_note_id anchor is appended (total per
// item is at most maxPerNoteRunes + anchor length). An item that does not fit
// in the remaining total budget is skipped so shorter later notes still fit.
func (s *NoteService) ClaimNotesForHook(ctx context.Context, sessionID, agentID string, maxCount int, maxTotalRunes, maxPerNoteRunes int, hookTag string) ([]ClaimedNote, string, error) {
	_ = hookTag
	if s == nil || s.DB == nil {
		return nil, "", ErrNoteServiceUnavailable
	}
	if strings.TrimSpace(sessionID) == "" {
		return nil, "", nil
	}
	if maxCount <= 0 || maxCount > DefaultMaxClaimNotes {
		maxCount = DefaultMaxClaimNotes
	}
	if maxTotalRunes <= 0 || maxTotalRunes > DefaultMaxTotalRunes {
		maxTotalRunes = DefaultMaxTotalRunes
	}
	if maxPerNoteRunes <= 0 || maxPerNoteRunes > DefaultMaxPerNoteRunes {
		maxPerNoteRunes = DefaultMaxPerNoteRunes
	}

	nowMs := timeToMs(s.now())
	var claimed []ClaimedNote
	var joined string

	err := s.DB.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		// 1. Read candidate pending notes.
		rows, err := tx.QueryContext(ctx,
			`SELECT `+noteColumns+` FROM context_notes
			 WHERE session_id = ? AND (agent_id = ? OR agent_id = '*')
			   AND status = ? AND delivery_count < max_deliveries
			 ORDER BY created_at_ms ASC, note_id ASC
			 LIMIT ?`,
			sessionID, agentID, string(NoteStatusPending), maxCount)
		if err != nil {
			return fmt.Errorf("autorecover: select pending notes: %w", err)
		}
		var candidates []*ContextNote
		for rows.Next() {
			n, err := scanContextNote(rows)
			if err != nil {
				_ = rows.Close()
				return fmt.Errorf("autorecover: scan pending note: %w", err)
			}
			candidates = append(candidates, n)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return err
		}
		if err := rows.Close(); err != nil {
			return err
		}
		if len(candidates) == 0 {
			return nil
		}

		// 2. Render and select candidates that fit the total rune budget.
		type selectedItem struct {
			note     *ContextNote
			rendered string
		}
		selected := make([]selectedItem, 0, len(candidates))
		total := 0
		for _, n := range candidates {
			rendered := renderNoteText(n.Body, n.NoteID, maxPerNoteRunes)
			add := runeLen(rendered)
			sep := 0
			if len(selected) > 0 {
				sep = 1 // "\n" between notes
			}
			if total+sep+add > maxTotalRunes {
				// Skip this item so shorter later notes can still fit.
				continue
			}
			selected = append(selected, selectedItem{note: n, rendered: rendered})
			total += sep + add
		}
		if len(selected) == 0 {
			return nil
		}

		// 3. Atomically CAS-claim only the selected rows.
		claimToken := ulid.Make().String()
		ids := make([]any, 0, len(selected)+3)
		ids = append(ids, nowMs, claimToken, nowMs)
		placeholders := make([]string, 0, len(selected))
		allowed := make(map[string]string, len(selected))
		for _, item := range selected {
			ids = append(ids, item.note.NoteID)
			placeholders = append(placeholders, "?")
			allowed[item.note.NoteID] = item.rendered
		}
		updateSQL := `UPDATE context_notes
			SET status = 'delivered',
			    delivery_count = delivery_count + 1,
			    delivered_at_ms = ?,
			    last_claim_token = ?,
			    updated_at_ms = ?
			WHERE note_id IN (` + strings.Join(placeholders, ", ") + `)
			  AND status = 'pending'
			  AND delivery_count < max_deliveries`
		res, err := tx.ExecContext(ctx, updateSQL, ids...)
		if err != nil {
			return fmt.Errorf("autorecover: claim notes update: %w", err)
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("autorecover: claim notes rows affected: %w", err)
		}
		if affected == 0 {
			return nil
		}

		// 4. Second verification: only return rows that carry this claim token
		// and this exact delivered_at_ms.
		rows2, err := tx.QueryContext(ctx,
			`SELECT `+noteColumns+` FROM context_notes
			 WHERE last_claim_token = ? AND delivered_at_ms = ? AND status = 'delivered'
			 ORDER BY created_at_ms ASC, note_id ASC`,
			claimToken, nowMs)
		if err != nil {
			return fmt.Errorf("autorecover: verify claimed notes: %w", err)
		}
		var verified []ClaimedNote
		var parts []string
		for rows2.Next() {
			n, err := scanContextNote(rows2)
			if err != nil {
				_ = rows2.Close()
				return fmt.Errorf("autorecover: scan claimed note: %w", err)
			}
			rendered, ok := allowed[n.NoteID]
			if !ok {
				continue
			}
			verified = append(verified, ClaimedNote{
				NoteID:        n.NoteID,
				Kind:          n.Kind,
				Text:          rendered,
				DeliveryCount: n.DeliveryCount,
			})
			parts = append(parts, rendered)
		}
		if err := rows2.Err(); err != nil {
			_ = rows2.Close()
			return err
		}
		if err := rows2.Close(); err != nil {
			return err
		}
		claimed = verified
		joined = strings.Join(parts, "\n")
		return nil
	})
	if err != nil {
		return nil, "", err
	}
	return claimed, joined, nil
}

// ConfirmConsumedBySession marks all delivered notes of sessionID (across all
// agents) as consumed because the model demonstrably advanced after the
// injection.
func (s *NoteService) ConfirmConsumedBySession(ctx context.Context, sessionID string) (int64, error) {
	return s.ConfirmConsumedBySessionAgent(ctx, sessionID, "")
}

// ConfirmConsumedBySessionAgent marks delivered notes as consumed. An empty
// agentID matches every agent of the session; a non-empty agentID matches
// the agent's own notes plus session-wide ("*") notes.
func (s *NoteService) ConfirmConsumedBySessionAgent(ctx context.Context, sessionID, agentID string) (int64, error) {
	if s == nil || s.DB == nil {
		return 0, ErrNoteServiceUnavailable
	}
	if strings.TrimSpace(sessionID) == "" {
		return 0, nil
	}
	nowMs := timeToMs(s.now())
	var (
		res sql.Result
		err error
	)
	if strings.TrimSpace(agentID) == "" {
		res, err = s.DB.ExecContext(ctx,
			`UPDATE context_notes SET status = 'consumed', updated_at_ms = ?
			 WHERE session_id = ? AND status = 'delivered'`,
			nowMs, sessionID)
	} else {
		res, err = s.DB.ExecContext(ctx,
			`UPDATE context_notes SET status = 'consumed', updated_at_ms = ?
			 WHERE session_id = ? AND status = 'delivered'
			   AND (agent_id = ? OR agent_id = '*')`,
			nowMs, sessionID, agentID)
	}
	if err != nil {
		return 0, fmt.Errorf("autorecover: confirm consumed: %w", err)
	}
	n, _ := res.RowsAffected()
	return n, nil
}

// RequeueStaleNotes moves delivered notes whose delivered_at_ms is older than
// olderThanMs (window duration, default 120s when <= 0) back to pending, but
// ONLY while delivery_count < max_deliveries. Delivered notes that already
// reached max_deliveries are marked exhausted (terminal) and are never
// re-delivered. CAS is performed inside a single transaction; returns the
// number of rows moved back to pending.
func (s *NoteService) RequeueStaleNotes(ctx context.Context, olderThanMs int64, nowMs int64) (int, error) {
	if s == nil || s.DB == nil {
		return 0, ErrNoteServiceUnavailable
	}
	if olderThanMs <= 0 {
		olderThanMs = DefaultRequeueWindowMs
	}
	if nowMs <= 0 {
		nowMs = timeToMs(s.now())
	}
	cutoff := nowMs - olderThanMs
	requeued := 0
	err := s.DB.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		res, err := tx.ExecContext(ctx,
			`UPDATE context_notes
			 SET status = 'pending',
			     delivered_at_ms = NULL,
			     last_claim_token = NULL,
			     updated_at_ms = ?
			 WHERE status = 'delivered'
			   AND delivered_at_ms IS NOT NULL
			   AND delivered_at_ms <= ?
			   AND delivery_count < max_deliveries`,
			nowMs, cutoff)
		if err != nil {
			return fmt.Errorf("autorecover: requeue stale notes: %w", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		requeued = int(n)
		if _, err := tx.ExecContext(ctx,
			`UPDATE context_notes
			 SET status = 'exhausted', updated_at_ms = ?
			 WHERE status = 'delivered'
			   AND delivered_at_ms IS NOT NULL
			   AND delivered_at_ms <= ?
			   AND delivery_count >= max_deliveries`,
			nowMs, cutoff); err != nil {
			return fmt.Errorf("autorecover: exhaust stale notes: %w", err)
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return requeued, nil
}

// CleanupOld deletes terminal notes (consumed/exhausted/cancelled) whose
// updated_at_ms is at or before cutoffMs.
func (s *NoteService) CleanupOld(ctx context.Context, cutoffMs int64) (int, error) {
	if s == nil || s.DB == nil {
		return 0, ErrNoteServiceUnavailable
	}
	res, err := s.DB.ExecContext(ctx,
		`DELETE FROM context_notes
		 WHERE status IN ('consumed', 'exhausted', 'cancelled')
		   AND updated_at_ms <= ?`, cutoffMs)
	if err != nil {
		return 0, fmt.Errorf("autorecover: cleanup old notes: %w", err)
	}
	n, _ := res.RowsAffected()
	return int(n), nil
}

// Sweep deletes terminal notes older than 24 hours relative to nowMs.
func (s *NoteService) Sweep(ctx context.Context, nowMs int64) (int, error) {
	if nowMs <= 0 {
		nowMs = timeToMs(s.now())
	}
	return s.CleanupOld(ctx, nowMs-DefaultNoteRetentionMs)
}

// PendingCount returns the number of pending notes matching the session
// (and optionally agent, when agentID is non-empty).
func (s *NoteService) PendingCount(ctx context.Context, sessionID, agentID string) (int, error) {
	if s == nil || s.DB == nil {
		return 0, ErrNoteServiceUnavailable
	}
	var count int
	var err error
	if strings.TrimSpace(agentID) == "" {
		err = s.DB.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM context_notes WHERE session_id = ? AND status = 'pending'`,
			sessionID).Scan(&count)
	} else {
		err = s.DB.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM context_notes
			 WHERE session_id = ? AND status = 'pending' AND (agent_id = ? OR agent_id = '*')`,
			sessionID, agentID).Scan(&count)
	}
	if err != nil {
		return 0, err
	}
	return count, nil
}

// GetNote fetches a single note by id (used by tests and diagnostics).
func (s *NoteService) GetNote(ctx context.Context, noteID string) (*ContextNote, error) {
	if s == nil || s.DB == nil {
		return nil, ErrNoteServiceUnavailable
	}
	row := s.DB.QueryRowContext(ctx,
		`SELECT `+noteColumns+` FROM context_notes WHERE note_id = ?`, noteID)
	n, err := scanContextNote(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}
		return nil, err
	}
	return n, nil
}
