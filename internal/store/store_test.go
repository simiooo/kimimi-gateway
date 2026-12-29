package store

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func openTestStore(t *testing.T) *Store {
	t.Helper()
	ctx := context.Background()
	st, err := Open(ctx, Config{Driver: "sqlite", DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, st.Close())
	})
	require.NoError(t, RunMigrations(ctx, st))
	return st
}

func TestOpenAndMigrationsIdempotent(t *testing.T) {
	ctx := context.Background()
	st, err := Open(ctx, Config{Driver: "sqlite", DataDir: t.TempDir()})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, st.Close())
	}()

	require.NoError(t, RunMigrations(ctx, st))
	require.NoError(t, RunMigrations(ctx, st))

	rows, err := st.SQLDB().QueryContext(ctx, `SELECT name FROM sqlite_master WHERE type = 'table'`)
	require.NoError(t, err)
	tables := make(map[string]bool)
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		tables[name] = true
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())

	expected := []string{
		"river_job",
		"users",
		"refresh_tokens",
		"invite_codes",
		"project_members",
		"session_acl",
		"session_members",
		"draft_docs",
		"draft_updates",
		"outbox_prompts",
		"delivery_lanes",
		"idempotency_records",
		"project_meta",
		"session_meta_ext",
	}
	for _, table := range expected {
		require.Truef(t, tables[table], "expected table %s to exist", table)
	}

	var journalMode string
	require.NoError(t, st.SQLDB().QueryRowContext(ctx, `PRAGMA journal_mode`).Scan(&journalMode))
	require.Equal(t, "wal", strings.ToLower(journalMode))

	var foreignKeys int
	require.NoError(t, st.SQLDB().QueryRowContext(ctx, `PRAGMA foreign_keys`).Scan(&foreignKeys))
	require.Equal(t, 1, foreignKeys)

	var busyTimeout int
	require.NoError(t, st.SQLDB().QueryRowContext(ctx, `PRAGMA busy_timeout`).Scan(&busyTimeout))
	require.Equal(t, 5000, busyTimeout)

	// A DSN that already contains query parameters must receive pragmas via '&'.
	path := t.TempDir() + "/dsn.db"
	st2, err := Open(ctx, Config{Driver: "sqlite", DSN: "file:" + path + "?cache=shared"})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, st2.Close())
	}()
	require.NoError(t, RunMigrations(ctx, st2))
	var one int
	require.NoError(t, st2.SQLDB().QueryRowContext(ctx, `SELECT 1`).Scan(&one))
	require.Equal(t, 1, one)

	// Both dialect migration sets are embedded and discoverable.
	_, err = loadMigrations("sqlite")
	require.NoError(t, err)
	_, err = loadMigrations("postgres")
	require.NoError(t, err)

	var count int
	require.NoError(t, st.SQLDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM river_migration`).Scan(&count))
	require.Greater(t, count, 0)
}
