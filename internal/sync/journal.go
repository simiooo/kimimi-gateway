package sync

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/uptrace/bun"
)

type journalStore struct {
	db        *bun.DB
	maxEvents int
	maxList   int
	maxAge    time.Duration
}

type journalChannel struct {
	SessionID      string
	AgentID        string
	Epoch          string
	CurrentSeq     int64
	LastTurnID     string
	MinRetainedSeq int64
	UpdatedAtMs    int64
	Found          bool
}

type journalEvent struct {
	Seq         int64
	Epoch       string
	EventType   string
	PayloadJSON string
	CreatedAtMs int64
}

type listChangeRow struct {
	Rev         int64
	Entity      string
	Op          string
	EntityID    string
	WorkspaceID string
	DataJSON    string
	Tombstone   bool
	CreatedAtMs int64
}

func newJournalStore(db *bun.DB, maxEvents, maxList int, maxAge time.Duration) *journalStore {
	if maxEvents <= 0 {
		maxEvents = defaultMaxChannelEvents
	}
	if maxList <= 0 {
		maxList = defaultMaxListChanges
	}
	return &journalStore{db: db, maxEvents: maxEvents, maxList: maxList, maxAge: maxAge}
}

// GetChannel loads persisted channel state, or returns Found=false.
func (j *journalStore) GetChannel(ctx context.Context, sessionID, agentID string) (journalChannel, error) {
	var ch journalChannel
	err := j.db.QueryRowContext(ctx,
		`SELECT session_id, agent_id, epoch, current_seq, last_turn_id, min_retained_seq, updated_at_ms
		 FROM sync_channels WHERE session_id = ? AND agent_id = ?`,
		sessionID, agentID).Scan(
		&ch.SessionID, &ch.AgentID, &ch.Epoch, &ch.CurrentSeq, &ch.LastTurnID, &ch.MinRetainedSeq, &ch.UpdatedAtMs)
	if errors.Is(err, sql.ErrNoRows) {
		return journalChannel{}, nil
	}
	if err != nil {
		return journalChannel{}, err
	}
	ch.Found = true
	return ch, nil
}

// CreateChannel inserts a new channel row with seq 0. Concurrent creators are
// tolerated via ON CONFLICT DO NOTHING; callers re-read afterwards.
func (j *journalStore) CreateChannel(ctx context.Context, sessionID, agentID, epoch string, nowMs int64) error {
	_, err := j.db.ExecContext(ctx,
		`INSERT INTO sync_channels
		     (session_id, agent_id, epoch, current_seq, last_turn_id, min_retained_seq, created_at_ms, updated_at_ms)
		 VALUES (?, ?, ?, 0, '', 0, ?, ?)
		 ON CONFLICT (session_id, agent_id) DO NOTHING`,
		sessionID, agentID, epoch, nowMs, nowMs)
	return err
}

// UpdateChannelEpoch rotates the channel epoch while preserving the sequence
// space (new events continue from current_seq+1 under the new epoch).
func (j *journalStore) UpdateChannelEpoch(ctx context.Context, sessionID, agentID, epoch string, nowMs int64) error {
	_, err := j.db.ExecContext(ctx,
		`UPDATE sync_channels SET epoch = ?, updated_at_ms = ? WHERE session_id = ? AND agent_id = ?`,
		epoch, nowMs, sessionID, agentID)
	return err
}

// AppendEvent allocates the next sequence number, persists the journal row,
// trims old rows and updates channel head metadata in one transaction.
func (j *journalStore) AppendEvent(
	ctx context.Context,
	sessionID, agentID, epoch, eventType, lastTurnID string,
	payloadJSON []byte,
	nowMs int64,
) (seq int64, minRetained int64, err error) {
	if sessionID == "" || agentID == "" {
		return 0, 0, errors.New("sync: session_id and agent_id are required")
	}
	err = j.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO sync_channels
			     (session_id, agent_id, epoch, current_seq, last_turn_id, min_retained_seq, created_at_ms, updated_at_ms)
			 VALUES (?, ?, ?, 0, '', 0, ?, ?)
			 ON CONFLICT (session_id, agent_id) DO NOTHING`,
			sessionID, agentID, epoch, nowMs, nowMs); err != nil {
			return err
		}
		if err := tx.QueryRowContext(ctx,
			`UPDATE sync_channels
			 SET current_seq = current_seq + 1, updated_at_ms = ?
			 WHERE session_id = ? AND agent_id = ?
			 RETURNING current_seq`,
			nowMs, sessionID, agentID).Scan(&seq); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO event_journal
			     (session_id, agent_id, seq, epoch, event_type, payload_json, created_at_ms)
			 VALUES (?, ?, ?, ?, ?, ?, ?)`,
			sessionID, agentID, seq, epoch, eventType, string(payloadJSON), nowMs); err != nil {
			return err
		}
		if lastTurnID != "" {
			if _, err := tx.ExecContext(ctx,
				`UPDATE sync_channels SET last_turn_id = ? WHERE session_id = ? AND agent_id = ?`,
				lastTurnID, sessionID, agentID); err != nil {
				return err
			}
		}

		trimSeq := seq - int64(j.maxEvents)
		if trimSeq > 0 {
			if _, err := tx.ExecContext(ctx,
				`DELETE FROM event_journal
				 WHERE session_id = ? AND agent_id = ? AND (seq <= ? OR created_at_ms < ?)`,
				sessionID, agentID, trimSeq, cutoffMs(nowMs, j.maxAge)); err != nil {
				return err
			}
		} else if j.maxAge > 0 {
			if _, err := tx.ExecContext(ctx,
				`DELETE FROM event_journal
				 WHERE session_id = ? AND agent_id = ? AND created_at_ms < ?`,
				sessionID, agentID, cutoffMs(nowMs, j.maxAge)); err != nil {
				return err
			}
		}

		var minSeq int64
		if err := tx.QueryRowContext(ctx,
			`SELECT COALESCE(MIN(seq), 0) FROM event_journal WHERE session_id = ? AND agent_id = ?`,
			sessionID, agentID).Scan(&minSeq); err != nil {
			return err
		}
		if minSeq == 0 {
			// Every row was trimmed; only a cursor at the current head stays usable.
			minRetained = seq + 1
		} else if minSeq > 1 {
			minRetained = minSeq
		}
		if minRetained > 0 {
			if _, err := tx.ExecContext(ctx,
				`UPDATE sync_channels SET min_retained_seq = ? WHERE session_id = ? AND agent_id = ?`,
				minRetained, sessionID, agentID); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return 0, 0, err
	}
	return seq, minRetained, nil
}

func cutoffMs(nowMs int64, maxAge time.Duration) int64 {
	if maxAge <= 0 {
		return -1 << 62
	}
	return nowMs - maxAge.Milliseconds()
}

// EventsAfter returns journal events with afterSeq < seq <= throughSeq ordered
// ascending by seq.
func (j *journalStore) EventsAfter(ctx context.Context, sessionID, agentID string, afterSeq, throughSeq int64) ([]journalEvent, error) {
	if throughSeq <= afterSeq {
		return []journalEvent{}, nil
	}
	rows, err := j.db.QueryContext(ctx,
		`SELECT seq, epoch, event_type, payload_json, created_at_ms
		 FROM event_journal
		 WHERE session_id = ? AND agent_id = ? AND seq > ? AND seq <= ?
		 ORDER BY seq ASC`,
		sessionID, agentID, afterSeq, throughSeq)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]journalEvent, 0)
	for rows.Next() {
		var ev journalEvent
		if err := rows.Scan(&ev.Seq, &ev.Epoch, &ev.EventType, &ev.PayloadJSON, &ev.CreatedAtMs); err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	return out, rows.Err()
}

// LatestStateFrames returns the most recent payload per requested event type
// at the current journal head for a (session, agent) channel. Only replace-style
// state frame types (agent, context, queue) should be requested.
func (j *journalStore) LatestStateFrames(ctx context.Context, sessionID, agentID string, types []string) (map[string]map[string]any, error) {
	out := make(map[string]map[string]any, len(types))
	if len(types) == 0 {
		return out, nil
	}
	placeholders := make([]string, len(types))
	args := make([]any, 0, len(types)+2)
	args = append(args, sessionID, agentID)
	for i, t := range types {
		placeholders[i] = "?"
		args = append(args, t)
	}
	rows, err := j.db.QueryContext(ctx,
		`SELECT event_type, payload_json
		 FROM event_journal
		 WHERE session_id = ? AND agent_id = ? AND event_type IN (`+strings.Join(placeholders, ",")+`)
		 ORDER BY seq DESC`,
		args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var eventType, payloadJSON string
		if err := rows.Scan(&eventType, &payloadJSON); err != nil {
			return nil, err
		}
		if _, exists := out[eventType]; exists {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(payloadJSON), &m); err != nil || m == nil {
			continue
		}
		out[eventType] = m
	}
	return out, rows.Err()
}

// ListRev returns the current global list_rev and the lowest since_rev that can
// still be served incrementally (accounts for configured retention).
func (j *journalStore) ListRev(ctx context.Context) (currentRev int64, minValidSince int64, err error) {
	err = j.db.QueryRowContext(ctx, `SELECT current_rev FROM list_rev_state WHERE id = 1`).Scan(&currentRev)
	if errors.Is(err, sql.ErrNoRows) {
		currentRev = 0
		err = nil
	}
	if err != nil {
		return 0, 0, err
	}
	if currentRev <= 0 {
		return 0, 0, nil
	}
	minValidSince = currentRev - int64(j.maxList)
	if minValidSince < 0 {
		minValidSince = 0
	}
	return currentRev, minValidSince, nil
}

// AppendListChange allocates the next list_rev, persists the change row and
// trims old changes in one transaction.
func (j *journalStore) AppendListChange(
	ctx context.Context,
	entity, op, entityID, workspaceID string,
	dataJSON []byte,
	tombstone bool,
	nowMs int64,
) (int64, error) {
	if entity == "" || op == "" || entityID == "" {
		return 0, errors.New("sync: entity, op and id are required for list change")
	}
	if len(dataJSON) == 0 {
		dataJSON = []byte("{}")
	}
	var rev int64
	err := j.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO list_rev_state (id, current_rev) VALUES (1, 0)
			 ON CONFLICT (id) DO NOTHING`); err != nil {
			return err
		}
		if err := tx.QueryRowContext(ctx,
			`UPDATE list_rev_state SET current_rev = current_rev + 1 WHERE id = 1 RETURNING current_rev`).Scan(&rev); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO list_changes (rev, entity, op, entity_id, workspace_id, data_json, tombstone, created_at_ms)
			 VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
			rev, entity, op, entityID, workspaceID, string(dataJSON), tombstone, nowMs); err != nil {
			return err
		}
		trimRev := rev - int64(j.maxList)
		if trimRev > 0 {
			if _, err := tx.ExecContext(ctx, `DELETE FROM list_changes WHERE rev <= ?`, trimRev); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return rev, nil
}

// ListChangesAfter returns changes with afterRev < rev <= throughRev ordered
// ascending by rev.
func (j *journalStore) ListChangesAfter(ctx context.Context, afterRev, throughRev int64) ([]listChangeRow, error) {
	if throughRev <= afterRev {
		return []listChangeRow{}, nil
	}
	rows, err := j.db.QueryContext(ctx,
		`SELECT rev, entity, op, entity_id, workspace_id, data_json, tombstone, created_at_ms
		 FROM list_changes WHERE rev > ? AND rev <= ? ORDER BY rev ASC`,
		afterRev, throughRev)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]listChangeRow, 0)
	for rows.Next() {
		var row listChangeRow
		if err := rows.Scan(&row.Rev, &row.Entity, &row.Op, &row.EntityID, &row.WorkspaceID, &row.DataJSON, &row.Tombstone, &row.CreatedAtMs); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

// UpsertReadState writes the per-user read marker into the shared
// session_read_states table created by migration 0005.
func (j *journalStore) UpsertReadState(ctx context.Context, userID, sessionID string, lastReadSeq, lastReadAtMs, nowMs int64) error {
	if userID == "" || sessionID == "" {
		return errors.New("sync: user_id and session_id are required")
	}
	return j.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		var curSeq, curAt int64
		err := tx.QueryRowContext(ctx,
			`SELECT last_read_seq, last_read_at_ms FROM session_read_states WHERE user_id = ? AND session_id = ?`,
			userID, sessionID).Scan(&curSeq, &curAt)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if err == nil {
			if lastReadSeq < curSeq {
				lastReadSeq = curSeq
			}
			if lastReadAtMs < curAt {
				lastReadAtMs = curAt
			}
		}
		if lastReadAtMs <= 0 {
			lastReadAtMs = nowMs
		}
		_, err = tx.ExecContext(ctx,
			`INSERT INTO session_read_states
			     (user_id, session_id, last_read_seq, last_read_at_ms, created_at_ms, updated_at_ms)
			 VALUES (?, ?, ?, ?, ?, ?)
			 ON CONFLICT (user_id, session_id) DO UPDATE SET
			     last_read_seq = excluded.last_read_seq,
			     last_read_at_ms = excluded.last_read_at_ms,
			     updated_at_ms = excluded.updated_at_ms`,
			userID, sessionID, lastReadSeq, lastReadAtMs, nowMs, nowMs)
		return err
	})
}

// ReadStatesForUser returns session_id -> last_read_at_ms for one user.
func (j *journalStore) ReadStatesForUser(ctx context.Context, userID string) (map[string]int64, error) {
	rows, err := j.db.QueryContext(ctx,
		`SELECT session_id, last_read_at_ms FROM session_read_states WHERE user_id = ?`, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]int64)
	for rows.Next() {
		var sid string
		var at int64
		if err := rows.Scan(&sid, &at); err != nil {
			return nil, fmt.Errorf("sync: scan read state: %w", err)
		}
		out[sid] = at
	}
	return out, rows.Err()
}
