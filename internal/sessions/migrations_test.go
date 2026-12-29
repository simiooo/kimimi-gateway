package sessions

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/simiooo/kimimi-gateway/internal/store"
)

func readMigrationSQL(t *testing.T, dialect, name string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "store", "migrations", dialect, name))
	require.NoError(t, err)
	return string(raw)
}

func splitStatements(sqlText string) []string {
	var out []string
	for _, p := range strings.Split(sqlText, "--bun:split") {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func sqliteTableExists(t *testing.T, st *store.Store, table string) bool {
	t.Helper()
	var name string
	err := st.SQLDB().QueryRowContext(context.Background(),
		`SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?`, table).Scan(&name)
	return err == nil && name == table
}

func sqliteIndexExists(t *testing.T, st *store.Store, index string) bool {
	t.Helper()
	var name string
	err := st.SQLDB().QueryRowContext(context.Background(),
		`SELECT name FROM sqlite_master WHERE type = 'index' AND name = ?`, index).Scan(&name)
	return err == nil && name == index
}

func TestMigration0005RunMigrationsIdempotentAndWritable(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{Driver: "sqlite", DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })

	// 0001..0005 applied in order.
	require.NoError(t, store.RunMigrations(ctx, st))
	require.NoError(t, store.RunMigrations(ctx, st))

	for _, table := range []string{
		"users", "project_members", "session_acl", "session_members",
		"join_requests", "gateway_attachments",
		"draft_session_bindings", "session_read_states", "fork_operations",
		"session_action_idempotency", "side_chat_bindings", "session_gateway_flags",
	} {
		require.Truef(t, sqliteTableExists(t, st, table), "table %s must exist", table)
	}
	require.True(t, sqliteIndexExists(t, st, "idx_draft_session_bindings_idem"))
	require.True(t, sqliteIndexExists(t, st, "idx_fork_operations_state"))
	require.True(t, sqliteIndexExists(t, st, "idx_side_chat_bindings_session"))

	now := int64(1700000000000)
	_, err = st.SQLDB().ExecContext(ctx,
		`INSERT INTO draft_session_bindings (user_id, draft_ulid, idempotency_key, request_hash, state, job_id, created_at_ms, updated_at_ms)
		 VALUES ('u1', 'd1', 'k1', 'h', 'creating', 'j1', ?, ?)`, now, now)
	require.NoError(t, err)
	_, err = st.SQLDB().ExecContext(ctx,
		`INSERT INTO session_read_states (user_id, session_id, last_read_seq, last_read_at_ms, created_at_ms, updated_at_ms)
		 VALUES ('u1', 's1', 3, ?, ?, ?)`, now, now, now)
	require.NoError(t, err)
	_, err = st.SQLDB().ExecContext(ctx,
		`INSERT INTO fork_operations (user_id, idempotency_key, request_hash, source_session_id, mode, step, state, job_id, created_at_ms, updated_at_ms)
		 VALUES ('u1', 'fk1', 'h', 's1', 'clone', 'reserved', 'running', 'j2', ?, ?)`, now, now)
	require.NoError(t, err)
	_, err = st.SQLDB().ExecContext(ctx,
		`INSERT INTO session_action_idempotency (user_id, idem_key, endpoint, request_hash, state, created_at_ms, updated_at_ms)
		 VALUES ('u1', 'ak1', 'compact:s1', 'h', 'in_flight', ?, ?)`, now, now)
	require.NoError(t, err)
	_, err = st.SQLDB().ExecContext(ctx,
		`INSERT INTO side_chat_bindings (user_id, session_id, client_request_id, state, agent_id, created_at_ms, updated_at_ms)
		 VALUES ('u1', 's1', 'c1', 'ready', 'a1', ?, ?)`, now, now)
	require.NoError(t, err)
	_, err = st.SQLDB().ExecContext(ctx,
		`INSERT INTO session_gateway_flags (session_id, archived_by_gateway, preparing_fork, metadata_rev, updated_at_ms)
		 VALUES ('s1', 1, 0, 2, ?)`, now)
	require.NoError(t, err)

	// Partial unique index enforces per-user idempotency key uniqueness.
	_, err = st.SQLDB().ExecContext(ctx,
		`INSERT INTO draft_session_bindings (user_id, draft_ulid, idempotency_key, request_hash, state, job_id, created_at_ms, updated_at_ms)
		 VALUES ('u1', 'd2', 'k1', 'h', 'creating', 'j3', ?, ?)`, now, now)
	require.Error(t, err)
	// Same idempotency key under another user is isolated.
	_, err = st.SQLDB().ExecContext(ctx,
		`INSERT INTO draft_session_bindings (user_id, draft_ulid, idempotency_key, request_hash, state, job_id, created_at_ms, updated_at_ms)
		 VALUES ('u2', 'd1', 'k1', 'h', 'creating', 'j4', ?, ?)`, now, now)
	require.NoError(t, err)

	// Postgres migration files embed the same tables/indexes.
	pg := readMigrationSQL(t, "postgres", "0005_sessions.up.sql")
	for _, token := range []string{
		"draft_session_bindings", "session_read_states", "fork_operations",
		"session_action_idempotency", "side_chat_bindings", "session_gateway_flags",
		"BIGINT", "DEFAULT false",
	} {
		require.Contains(t, pg, token)
	}
}

func TestMigration0005DownUpRoundTrip(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{Driver: "sqlite", DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	require.NoError(t, store.RunMigrations(ctx, st))
	require.True(t, sqliteTableExists(t, st, "fork_operations"))

	downSQL := readMigrationSQL(t, "sqlite", "0005_sessions.down.sql")
	for _, stmt := range splitStatements(downSQL) {
		_, err := st.SQLDB().ExecContext(ctx, stmt)
		require.NoError(t, err)
	}
	for _, table := range []string{
		"draft_session_bindings", "session_read_states", "fork_operations",
		"session_action_idempotency", "side_chat_bindings", "session_gateway_flags",
	} {
		require.Falsef(t, sqliteTableExists(t, st, table), "table %s should be dropped", table)
	}
	// Restore via 0005 up SQL and confirm writable.
	for _, stmt := range splitStatements(readMigrationSQL(t, "sqlite", "0005_sessions.up.sql")) {
		_, err := st.SQLDB().ExecContext(ctx, stmt)
		require.NoError(t, err)
	}
	require.True(t, sqliteTableExists(t, st, "fork_operations"))
}
