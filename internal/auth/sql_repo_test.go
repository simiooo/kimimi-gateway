package auth

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/uptrace/bun"
	"github.com/uptrace/bun/dialect/sqlitedialect"
	"github.com/uptrace/bun/driver/sqliteshim"
)

// testSchemaDDL mirrors the shared schema from the store migration work order
// verbatim. The SQL repository queries must stay aligned with it.
const testSchemaDDL = `
CREATE TABLE users (
	user_id TEXT PRIMARY KEY,
	username TEXT UNIQUE NOT NULL,
	password_hash TEXT NOT NULL,
	system_role TEXT NOT NULL,
	disabled BOOLEAN NOT NULL,
	created_at_ms INTEGER NOT NULL,
	updated_at_ms INTEGER NOT NULL
);
CREATE TABLE refresh_tokens (
	token_hash TEXT PRIMARY KEY,
	user_id TEXT NOT NULL,
	device_name TEXT,
	expires_at_ms INTEGER NOT NULL,
	revoked_at_ms INTEGER,
	replaced_by_hash TEXT,
	created_at_ms INTEGER NOT NULL
);
CREATE TABLE invite_codes (
	id TEXT PRIMARY KEY,
	code_hash TEXT UNIQUE NOT NULL,
	system_role TEXT NOT NULL,
	project_grants_json TEXT NOT NULL,
	max_uses INTEGER NOT NULL,
	used_count INTEGER NOT NULL,
	expires_at_ms INTEGER NOT NULL,
	created_by TEXT NOT NULL,
	revoked_at_ms INTEGER,
	created_at_ms INTEGER NOT NULL
);
CREATE TABLE project_members (
	workspace_id TEXT NOT NULL,
	user_id TEXT NOT NULL,
	role TEXT NOT NULL,
	created_at_ms INTEGER NOT NULL,
	updated_at_ms INTEGER NOT NULL,
	PRIMARY KEY (workspace_id, user_id)
);
`

// newTestSQLRepo opens a temporary SQLite database through sqliteshim (pure Go
// on CGO_ENABLED=0, mattn on CGO_ENABLED=1), creates the shared schema and
// returns the SQL repository plus the raw Bun DB for assertions.
func newTestSQLRepo(t *testing.T) (*SQLRepository, *bun.DB) {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "auth_test.db")
	dsn := "file:" + dbPath + "?mode=rwc"
	sqldb, err := sql.Open(sqliteshim.ShimName, dsn)
	require.NoError(t, err)
	// SQLite serializes writers; one connection avoids SQLITE_BUSY noise in
	// concurrency tests while still exercising real SQL transactions.
	sqldb.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqldb.Close() })

	db := bun.NewDB(sqldb, sqlitedialect.New())
	ctx := context.Background()
	for _, stmt := range strings.Split(testSchemaDDL, ";") {
		stmt = strings.TrimSpace(stmt)
		if stmt == "" {
			continue
		}
		_, err := db.ExecContext(ctx, stmt)
		require.NoError(t, err, "ddl: %s", stmt)
	}
	return NewSQLRepository(db), db
}

func TestSQLSmoke(t *testing.T) {
	repo, db := newTestSQLRepo(t)
	ctx := context.Background()

	n, err := repo.CountUsers(ctx)
	require.NoError(t, err)
	require.Equal(t, 0, n)

	u := &User{
		UserID: "u1", Username: "admin", PasswordHash: "hash", SystemRole: "admin",
		Disabled: false, CreatedAtMs: 1000, UpdatedAtMs: 1000,
	}
	require.NoError(t, repo.BootstrapCreateAdmin(ctx, u))

	got, err := repo.GetUserByUsername(ctx, "admin")
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, "admin", got.Username)
	require.False(t, got.Disabled)

	missing, err := repo.GetUserByUsername(ctx, "nobody")
	require.NoError(t, err)
	require.Nil(t, missing)

	rec := &RefreshTokenRecord{
		TokenHash: "h1", UserID: "u1", DeviceName: "dev", ExpiresAtMs: 5000, CreatedAtMs: 1000,
	}
	require.NoError(t, repo.CreateRefreshToken(ctx, rec))
	gotRec, err := repo.GetRefreshTokenByHash(ctx, "h1")
	require.NoError(t, err)
	require.NotNil(t, gotRec)
	require.Equal(t, "dev", gotRec.DeviceName)
	require.Nil(t, gotRec.RevokedAtMs)

	inv := &InviteRecord{
		ID: "inv1", CodeHash: "ch1", SystemRole: "member",
		ProjectGrantsJSON: `[{"workspace_id":"w1","role":"editor"}]`,
		MaxUses:           2, UsedCount: 0, ExpiresAtMs: 99999, CreatedBy: "u1", CreatedAtMs: 1000,
	}
	require.NoError(t, repo.CreateInvite(ctx, inv))
	invites, err := repo.ListInvites(ctx, 10, 0)
	require.NoError(t, err)
	require.Len(t, invites, 1)
	require.Equal(t, "inv1", invites[0].ID)

	newUser := &User{UserID: "u2", Username: "bob", PasswordHash: "h", SystemRole: "admin", CreatedAtMs: 1000, UpdatedAtMs: 1000}
	require.NoError(t, repo.ConsumeInviteAndCreateUser(ctx, "ch1", newUser, 2000))
	require.Equal(t, "member", string(newUser.SystemRole))
	pm, err := repo.GetProjectMember(ctx, "w1", "u2")
	require.NoError(t, err)
	require.NotNil(t, pm)
	require.Equal(t, "editor", pm.Role)

	var t1 int64
	err = db.NewRaw(`SELECT COUNT(*) FROM project_members`).Scan(ctx, &t1)
	require.NoError(t, err)
	require.Equal(t, int64(1), t1)
}

func TestSQLRepositoryContract(t *testing.T) {
	runRepoContract(t, func(t *testing.T) Repository {
		repo, _ := newTestSQLRepo(t)
		return repo
	})
}

func TestSQLProjectGrantRoleUpgrade(t *testing.T) {
	repo, db := newTestSQLRepo(t)
	ctx := context.Background()

	// Seed an existing membership row (viewer) to exercise ON CONFLICT paths.
	_, err := db.NewRaw(
		`INSERT INTO project_members (workspace_id, user_id, role, created_at_ms, updated_at_ms)
		 VALUES (?, ?, ?, ?, ?)`, "w1", "u1", "viewer", 500, 500,
	).Exec(ctx)
	require.NoError(t, err)

	// Higher granted role upgrades the membership.
	err = db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		return applyProjectGrantTx(ctx, tx, "w1", "u1", "editor", 2000)
	})
	require.NoError(t, err)
	pm, err := repo.GetProjectMember(ctx, "w1", "u1")
	require.NoError(t, err)
	require.NotNil(t, pm)
	require.Equal(t, "editor", pm.Role)
	require.Equal(t, int64(500), pm.CreatedAtMs)
	require.Equal(t, int64(2000), pm.UpdatedAtMs)

	// Lower granted role never downgrades and leaves updated_at_ms untouched.
	err = db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		return applyProjectGrantTx(ctx, tx, "w1", "u1", "viewer", 3000)
	})
	require.NoError(t, err)
	pm, err = repo.GetProjectMember(ctx, "w1", "u1")
	require.NoError(t, err)
	require.Equal(t, "editor", pm.Role)
	require.Equal(t, int64(2000), pm.UpdatedAtMs)

	// Owner granted on an existing member row upgrades to owner.
	err = db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		return applyProjectGrantTx(ctx, tx, "w1", "u1", "owner", 4000)
	})
	require.NoError(t, err)
	pm, err = repo.GetProjectMember(ctx, "w1", "u1")
	require.NoError(t, err)
	require.Equal(t, "owner", pm.Role)
	require.Equal(t, int64(4000), pm.UpdatedAtMs)
}
