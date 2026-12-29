package collab

import (
	"context"
	"errors"
	"time"

	"github.com/reearth/ygo/crdt"
	"github.com/uptrace/bun"
)

// SweepOnce performs one maintenance pass (docs/PLAN.md §22.16(B)(2)):
//
//  1. Idle unload: rooms with no subscribers, inflight==0 and untouched for
//     IdleTTL are marked unloading and removed from the rooms map under
//     roomsMu, then compacted (snapshot write + delete draft_updates <=
//     watermark in ONE transaction) and destroyed under room.mu. Because the
//     room left the map before compaction, no new lease can ever observe the
//     old instance; a subsequent AcquireRoom loads a fresh instance from the
//     database.
//  2. Active compact: rooms still in the map with inflight==0 compact when
//     uncompacted updates >= CompactMaxUpdates or CompactAge elapsed. The doc
//     is NOT destroyed and compaction failure is only logged.
func (m *RoomManager) SweepOnce(ctx context.Context) error {
	if m == nil || m.st == nil {
		return ErrNilStore
	}
	m.sweepMu.Lock()
	defer m.sweepMu.Unlock()
	now := m.now()

	// Phase 1: idle unload.
	var toUnload []*Room
	m.roomsMu.Lock()
	if m.closed {
		m.roomsMu.Unlock()
		return nil
	}
	for key, r := range m.rooms {
		if r.unloading.Load() {
			continue
		}
		if r.inflight.Load() != 0 || r.subscriberCount.Load() != 0 {
			continue
		}
		if now.Sub(r.lastTouched()) < m.idleTTL {
			continue
		}
		r.unloading.Store(true)
		delete(m.rooms, key)
		toUnload = append(toUnload, r)
	}
	m.roomsMu.Unlock()

	for _, r := range toUnload {
		m.finishUnload(ctx, r)
	}

	// Phase 2: active room compaction (no destroy).
	m.roomsMu.Lock()
	if m.closed {
		m.roomsMu.Unlock()
		return nil
	}
	candidates := make([]*Room, 0, len(m.rooms))
	for _, r := range m.rooms {
		if r.unloading.Load() {
			continue
		}
		candidates = append(candidates, r)
	}
	m.roomsMu.Unlock()

	for _, r := range candidates {
		r.mu.Lock()
		if r.destroyed || r.inflight.Load() != 0 {
			r.mu.Unlock()
			continue
		}
		pending := r.persistedMaxSeq - r.compactedThroughSeq
		shouldCompact := pending >= int64(m.compactMaxUpdates) ||
			(!r.lastCompactedAt.IsZero() && now.Sub(r.lastCompactedAt) >= m.compactAge)
		if !shouldCompact {
			r.mu.Unlock()
			continue
		}
		// If the room is past its idle TTL it would have been unloaded in
		// phase 1 (unless it still has subscribers).
		if r.subscriberCount.Load() == 0 && now.Sub(r.lastTouched()) >= m.idleTTL {
			r.mu.Unlock()
			continue
		}
		if err := m.compactRoomLocked(ctx, r); err != nil {
			m.logger.WarnContext(ctx, "collab: compact active room failed", "room_key", r.key, "error", err)
		}
		r.mu.Unlock()
	}
	return nil
}

// finishUnload compacts and destroys a room that has already been detached
// from the rooms map and has inflight==0 (guaranteed by phase 1 under roomsMu,
// so no concurrent writer can hold room.mu or acquire a lease).
func (m *RoomManager) finishUnload(ctx context.Context, r *Room) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.destroyed {
		return
	}
	if err := m.compactRoomLocked(ctx, r); err != nil {
		// Even if compaction fails, destroying the in-memory doc is safe:
		// draft_updates still contains every persisted delta, so the next load
		// replays to the same state.
		m.logger.WarnContext(ctx, "collab: compact before unload failed", "room_key", r.key, "error", err)
	}
	r.destroyLocked()
}

// compactRoomLocked writes the full doc snapshot into draft_docs and deletes
// draft_updates rows with seq <= watermarkSeq in the SAME Bun write
// transaction. watermarkSeq is the highest seq confirmed persisted in
// room.mu before the snapshot was encoded (r.persistedMaxSeq), so rows written
// after the snapshot (seq > watermark) are never deleted. Caller MUST hold
// room.mu.
func (m *RoomManager) compactRoomLocked(ctx context.Context, r *Room) error {
	if r.destroyed || r.doc == nil {
		return nil
	}
	snapshot := crdt.EncodeStateAsUpdateV1(r.doc, crdt.StateVector{})
	watermark := r.persistedMaxSeq
	nowMs := m.now().UnixMilli()
	err := m.st.Bun().RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		if _, ierr := tx.ExecContext(ctx,
			`INSERT INTO draft_docs (room_key, snapshot_blob, updated_at_ms) VALUES (?, ?, ?)
			 ON CONFLICT (room_key) DO UPDATE SET snapshot_blob = excluded.snapshot_blob, updated_at_ms = excluded.updated_at_ms`,
			r.key, snapshot, nowMs); ierr != nil {
			return ierr
		}
		if _, derr := tx.ExecContext(ctx,
			`DELETE FROM draft_updates WHERE room_key = ? AND seq <= ?`, r.key, watermark); derr != nil {
			return derr
		}
		return nil
	})
	if err != nil {
		return err
	}
	r.compactedThroughSeq = watermark
	r.lastCompactedAt = m.now()
	return nil
}

// RunMaintenance starts the periodic maintenance goroutine. It is safe to call
// once; additional calls are no-ops. The goroutine exits when ctx is cancelled
// or Close is called.
func (m *RoomManager) RunMaintenance(ctx context.Context) {
	if m == nil {
		return
	}
	m.maintOnce.Do(func() {
		m.wg.Add(1)
		go func() {
			defer m.wg.Done()
			ticker := time.NewTicker(m.maintenanceInterval)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-m.stopCh:
					return
				case <-ticker.C:
					if err := m.SweepOnce(ctx); err != nil && !errors.Is(err, context.Canceled) {
						m.logger.WarnContext(ctx, "collab: maintenance sweep failed", "error", err)
					}
				}
			}
		}()
	})
}

// Close stops the maintenance goroutine, compacts every loaded room one final
// time and destroys the in-memory docs. It is idempotent. Compaction errors
// are returned (first error) without preventing destruction since the
// uncompacted draft_updates log still holds the complete state.
func (m *RoomManager) Close() error {
	if m == nil {
		return nil
	}
	var firstErr error
	m.closeOnce.Do(func() {
		close(m.stopCh)
		m.wg.Wait()

		m.sweepMu.Lock()
		defer m.sweepMu.Unlock()

		m.roomsMu.Lock()
		m.closed = true
		victims := make([]*Room, 0, len(m.rooms))
		for key, r := range m.rooms {
			r.unloading.Store(true)
			delete(m.rooms, key)
			victims = append(victims, r)
		}
		m.roomsMu.Unlock()

		ctx := context.Background()
		for _, r := range victims {
			r.mu.Lock()
			if !r.destroyed {
				if err := m.compactRoomLocked(ctx, r); err != nil && firstErr == nil {
					firstErr = err
				}
				r.destroyLocked()
			}
			r.mu.Unlock()
		}
	})
	return firstErr
}
