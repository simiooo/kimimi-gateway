package sync

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/simiooo/kimimi-gateway/internal/store"
)

func readSyncMigrationSQL(t *testing.T, dialect, name string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "store", "migrations", dialect, name))
	require.NoError(t, err)
	return string(raw)
}

func splitSyncStatements(sqlText string) []string {
	var out []string
	for _, p := range strings.Split(sqlText, "--bun:split") {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func sqliteHasTable(t *testing.T, st *store.Store, table string) bool {
	t.Helper()
	var name string
	err := st.SQLDB().QueryRowContext(context.Background(),
		`SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?`, table).Scan(&name)
	return err == nil && name == table
}

func TestMigration0006RunMigrationsIdempotentAndWritable(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{Driver: "sqlite", DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })

	require.NoError(t, store.RunMigrations(ctx, st))
	require.NoError(t, store.RunMigrations(ctx, st))

	for _, table := range []string{
		"users", "project_members", "session_acl", "session_members",
		"event_journal", "sync_channels", "list_changes", "list_rev_state",
		"session_read_states",
	} {
		require.Truef(t, sqliteHasTable(t, st, table), "table %s must exist", table)
	}

	var id int
	var currentRev int64
	require.NoError(t, st.SQLDB().QueryRowContext(ctx,
		`SELECT id, current_rev FROM list_rev_state WHERE id = 1`).Scan(&id, &currentRev))
	require.Equal(t, 1, id)
	require.Equal(t, int64(0), currentRev)

	now := int64(1700000000000)
	_, err = st.SQLDB().ExecContext(ctx,
		`INSERT INTO sync_channels
		     (session_id, agent_id, epoch, current_seq, last_turn_id, min_retained_seq, created_at_ms, updated_at_ms)
		 VALUES ('s1', 'main', 'ep1', 1, 't1', 0, ?, ?)`, now, now)
	require.NoError(t, err)
	_, err = st.SQLDB().ExecContext(ctx,
		`INSERT INTO event_journal
		     (session_id, agent_id, seq, epoch, event_type, payload_json, created_at_ms)
		 VALUES ('s1', 'main', 1, 'ep1', 'item.delta', '{"type":"item.delta"}', ?)`, now)
	require.NoError(t, err)
	_, err = st.SQLDB().ExecContext(ctx,
		`INSERT INTO list_changes
		     (rev, entity, op, entity_id, workspace_id, data_json, tombstone, created_at_ms)
		 VALUES (1, 'session', 'upsert', 's1', 'w1', '{"id":"s1"}', 0, ?)`, now)
	require.NoError(t, err)
	// session_read_states is owned by 0005 and reused by the sync module.
	_, err = st.SQLDB().ExecContext(ctx,
		`INSERT INTO session_read_states
		     (user_id, session_id, last_read_seq, last_read_at_ms, created_at_ms, updated_at_ms)
		 VALUES ('u1', 's1', 4, ?, ?, ?)`, now, now, now)
	require.NoError(t, err)

	var count int
	require.NoError(t, st.SQLDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM event_journal`).Scan(&count))
	require.Equal(t, 1, count)

	// Postgres migration files embed the same tables.
	pgUp := readSyncMigrationSQL(t, "postgres", "0006_sync.up.sql")
	for _, token := range []string{
		"event_journal", "sync_channels", "list_changes", "list_rev_state",
		"BIGINT", "DEFAULT false", "ON CONFLICT (id) DO NOTHING",
	} {
		require.Contains(t, pgUp, token)
	}
	for _, dialect := range []string{"sqlite", "postgres"} {
		down := readSyncMigrationSQL(t, dialect, "0006_sync.down.sql")
		for _, table := range []string{"list_rev_state", "list_changes", "event_journal", "sync_channels"} {
			require.Containsf(t, down, "DROP TABLE IF EXISTS "+table, "%s down missing %s", dialect, table)
		}
		up := readSyncMigrationSQL(t, dialect, "0006_sync.up.sql")
		for _, table := range []string{"list_rev_state", "list_changes", "event_journal", "sync_channels"} {
			require.Containsf(t, up, "CREATE TABLE IF NOT EXISTS "+table, "%s up missing %s", dialect, table)
		}
	}
}

func TestMigration0006DownUpRoundTrip(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{Driver: "sqlite", DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	require.NoError(t, store.RunMigrations(ctx, st))
	require.True(t, sqliteHasTable(t, st, "event_journal"))

	for _, stmt := range splitSyncStatements(readSyncMigrationSQL(t, "sqlite", "0006_sync.down.sql")) {
		_, err := st.SQLDB().ExecContext(ctx, stmt)
		require.NoError(t, err)
	}
	for _, table := range []string{"event_journal", "sync_channels", "list_changes", "list_rev_state"} {
		require.Falsef(t, sqliteHasTable(t, st, table), "table %s should be dropped", table)
	}
	require.True(t, sqliteHasTable(t, st, "session_read_states"), "0006 down must not drop 0005 table")

	for _, stmt := range splitSyncStatements(readSyncMigrationSQL(t, "sqlite", "0006_sync.up.sql")) {
		_, err := st.SQLDB().ExecContext(ctx, stmt)
		require.NoError(t, err)
	}
	for _, table := range []string{"event_journal", "sync_channels", "list_changes", "list_rev_state"} {
		require.Truef(t, sqliteHasTable(t, st, table), "table %s should be restored", table)
	}
	var currentRev int64
	require.NoError(t, st.SQLDB().QueryRowContext(ctx,
		`SELECT current_rev FROM list_rev_state WHERE id = 1`).Scan(&currentRev))
	require.Equal(t, int64(0), currentRev)
}
