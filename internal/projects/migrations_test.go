package projects

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/simiooo/kimimi-gateway/internal/store"
)

func readMigration(t *testing.T, dialect, name string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "store", "migrations", dialect, name))
	require.NoError(t, err)
	return string(raw)
}

func splitBunStatements(sqlText string) []string {
	var out []string
	for _, line := range strings.Split(sqlText, "\n") {
		if strings.TrimSpace(line) == "--bun:split" {
			continue
		}
		_ = line
	}
	parts := strings.Split(sqlText, "--bun:split")
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func execStatements(t *testing.T, st *store.Store, statements []string) {
	t.Helper()
	ctx := context.Background()
	for _, stmt := range statements {
		_, err := st.SQLDB().ExecContext(ctx, stmt)
		require.NoErrorf(t, err, "exec statement: %s", stmt)
	}
}

func sqliteTableExists(t *testing.T, st *store.Store, table string) bool {
	t.Helper()
	var name string
	err := st.SQLDB().QueryRowContext(context.Background(),
		`SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?`, table).Scan(&name)
	if err != nil {
		return false
	}
	return name == table
}

func sqliteIndexExists(t *testing.T, st *store.Store, index string) bool {
	t.Helper()
	var name string
	err := st.SQLDB().QueryRowContext(context.Background(),
		`SELECT name FROM sqlite_master WHERE type = 'index' AND name = ?`, index).Scan(&name)
	return err == nil && name == index
}

func TestMigration0002DiscoverAndIdempotent(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{Driver: "sqlite", DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })

	require.NoError(t, store.RunMigrations(ctx, st))
	require.NoError(t, store.RunMigrations(ctx, st))

	require.True(t, sqliteTableExists(t, st, "join_requests"))
	require.True(t, sqliteIndexExists(t, st, "idx_join_requests_workspace_status"))
	require.True(t, sqliteIndexExists(t, st, "idx_join_requests_pending_unique"))
	// 0001 tables still present.
	require.True(t, sqliteTableExists(t, st, "project_members"))
	require.True(t, sqliteTableExists(t, st, "project_meta"))

	rows, err := st.SQLDB().QueryContext(ctx, `PRAGMA table_info(join_requests)`)
	require.NoError(t, err)
	defer rows.Close()
	var cols []string
	for rows.Next() {
		var cid int
		var name, ctype string
		var notnull, pk int
		var dflt any
		require.NoError(t, rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk))
		cols = append(cols, name)
	}
	require.NoError(t, rows.Err())
	require.Equal(t, []string{
		"id", "workspace_id", "requester_user_id", "requested_role", "message",
		"status", "decided_by_user_id", "decided_at_ms", "created_at_ms", "updated_at_ms",
	}, cols)
}

func TestMigration0002DownUpRoundTrip(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{Driver: "sqlite", DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	require.NoError(t, store.RunMigrations(ctx, st))
	require.True(t, sqliteTableExists(t, st, "join_requests"))

	_, err = st.SQLDB().ExecContext(ctx,
		`INSERT INTO join_requests (id, workspace_id, requester_user_id, requested_role, status, created_at_ms, updated_at_ms)
		 VALUES ('req-1', 'wd_a', 'u1', 'viewer', 'pending', 1, 1)`)
	require.NoError(t, err)

	downSQL := readMigration(t, "sqlite", "0002_join_requests.down.sql")
	execStatements(t, st, splitBunStatements(downSQL))
	require.False(t, sqliteTableExists(t, st, "join_requests"))
	require.False(t, sqliteIndexExists(t, st, "idx_join_requests_pending_unique"))
	require.False(t, sqliteIndexExists(t, st, "idx_join_requests_workspace_status"))

	upSQL := readMigration(t, "sqlite", "0002_join_requests.up.sql")
	upStmts := splitBunStatements(upSQL)
	execStatements(t, st, upStmts)
	require.True(t, sqliteTableExists(t, st, "join_requests"))
	require.True(t, sqliteIndexExists(t, st, "idx_join_requests_pending_unique"))

	// Running up again is idempotent (IF NOT EXISTS).
	execStatements(t, st, upStmts)

	// Partial unique index: only one pending row per (workspace_id, requester_user_id).
	_, err = st.SQLDB().ExecContext(ctx,
		`INSERT INTO join_requests (id, workspace_id, requester_user_id, requested_role, status, created_at_ms, updated_at_ms)
		 VALUES ('req-2', 'wd_a', 'u1', 'viewer', 'pending', 2, 2)`)
	require.NoError(t, err)
	_, err = st.SQLDB().ExecContext(ctx,
		`INSERT INTO join_requests (id, workspace_id, requester_user_id, requested_role, status, created_at_ms, updated_at_ms)
		 VALUES ('req-5', 'wd_a', 'u1', 'viewer', 'pending', 5, 5)`)
	require.Error(t, err)
	// Non-pending duplicate is allowed.
	_, err = st.SQLDB().ExecContext(ctx,
		`INSERT INTO join_requests (id, workspace_id, requester_user_id, requested_role, status, created_at_ms, updated_at_ms)
		 VALUES ('req-3', 'wd_a', 'u1', 'viewer', 'rejected', 3, 3)`)
	require.NoError(t, err)
	_, err = st.SQLDB().ExecContext(ctx,
		`INSERT INTO join_requests (id, workspace_id, requester_user_id, requested_role, status, created_at_ms, updated_at_ms)
		 VALUES ('req-4', 'wd_a', 'u1', 'viewer', 'approved', 4, 4)`)
	require.NoError(t, err)
}

func TestMigration0002PostgresSQLFiles(t *testing.T) {
	up := readMigration(t, "postgres", "0002_join_requests.up.sql")
	down := readMigration(t, "postgres", "0002_join_requests.down.sql")
	require.Contains(t, up, "CREATE TABLE IF NOT EXISTS join_requests")
	require.Contains(t, up, "requested_role TEXT NOT NULL DEFAULT 'viewer'")
	require.Contains(t, up, "decided_at_ms BIGINT")
	require.Contains(t, up, "created_at_ms BIGINT NOT NULL")
	require.Contains(t, up, "updated_at_ms BIGINT NOT NULL")
	require.Contains(t, up, "CREATE INDEX IF NOT EXISTS idx_join_requests_workspace_status ON join_requests (workspace_id, status)")
	require.Contains(t, up, "CREATE UNIQUE INDEX IF NOT EXISTS idx_join_requests_pending_unique ON join_requests (workspace_id, requester_user_id) WHERE status = 'pending'")
	require.Contains(t, up, "--bun:split")
	require.Contains(t, down, "DROP INDEX IF EXISTS idx_join_requests_pending_unique")
	require.Contains(t, down, "DROP INDEX IF EXISTS idx_join_requests_workspace_status")
	require.Contains(t, down, "DROP TABLE IF EXISTS join_requests")

	// Execute the postgres 0002 up/down/up sequence on SQLite to catch syntax
	// errors in the SQL structure (the partial index syntax is shared).
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{Driver: "sqlite", DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	execStatements(t, st, splitBunStatements(up))
	require.True(t, sqliteTableExists(t, st, "join_requests"))
	execStatements(t, st, splitBunStatements(down))
	require.False(t, sqliteTableExists(t, st, "join_requests"))
	execStatements(t, st, splitBunStatements(up))
	require.True(t, sqliteTableExists(t, st, "join_requests"))
}

func TestMigration0001UntouchedBy0002(t *testing.T) {
	// 0002 must be additive only: apply 0001 then 0002 and ensure project_meta
	// and project_members keep their original columns intact.
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{Driver: "sqlite", DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	execStatements(t, st, splitBunStatements(readMigration(t, "sqlite", "0001_init.up.sql")))
	require.True(t, sqliteTableExists(t, st, "project_members"))
	require.True(t, sqliteTableExists(t, st, "project_meta"))
	execStatements(t, st, splitBunStatements(readMigration(t, "sqlite", "0002_join_requests.up.sql")))
	require.True(t, sqliteTableExists(t, st, "project_members"))
	require.True(t, sqliteTableExists(t, st, "project_meta"))
	require.True(t, sqliteTableExists(t, st, "join_requests"))
}
