package auth

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"github.com/uptrace/bun"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

// SQLRepository is a Bun-backed Repository targeting SQLite (via sqliteshim)
// and PostgreSQL. It executes parameterised SQL with `?` placeholders that Bun
// rewrites for the active dialect.
//
// The queries assume the shared schema below (must stay aligned with the store
// migration work order):
//
//	users(user_id TEXT PK, username TEXT UNIQUE NOT NULL, password_hash TEXT NOT NULL,
//	      system_role TEXT NOT NULL, disabled BOOLEAN NOT NULL,
//	      created_at_ms INTEGER NOT NULL, updated_at_ms INTEGER NOT NULL)
//	refresh_tokens(token_hash TEXT PK, user_id TEXT NOT NULL, device_name TEXT,
//	      expires_at_ms INTEGER NOT NULL, revoked_at_ms INTEGER,
//	      replaced_by_hash TEXT, created_at_ms INTEGER NOT NULL)
//	invite_codes(id TEXT PK, code_hash TEXT UNIQUE NOT NULL, system_role TEXT NOT NULL,
//	      project_grants_json TEXT NOT NULL, max_uses INTEGER NOT NULL,
//	      used_count INTEGER NOT NULL, expires_at_ms INTEGER NOT NULL,
//	      created_by TEXT NOT NULL, revoked_at_ms INTEGER, created_at_ms INTEGER NOT NULL)
//	project_members(workspace_id TEXT NOT NULL, user_id TEXT NOT NULL, role TEXT NOT NULL,
//	      created_at_ms INTEGER NOT NULL, updated_at_ms INTEGER NOT NULL,
//	      PRIMARY KEY (workspace_id, user_id))
type SQLRepository struct {
	db *bun.DB
}

var _ Repository = (*SQLRepository)(nil)

// NewSQLRepository wraps an existing Bun DB.
func NewSQLRepository(db *bun.DB) *SQLRepository {
	return &SQLRepository{db: db}
}

type userRow struct {
	UserID       string `bun:"user_id"`
	Username     string `bun:"username"`
	PasswordHash string `bun:"password_hash"`
	SystemRole   string `bun:"system_role"`
	Disabled     bool   `bun:"disabled"`
	CreatedAtMs  int64  `bun:"created_at_ms"`
	UpdatedAtMs  int64  `bun:"updated_at_ms"`
}

func (r userRow) toUser() *User {
	return &User{
		UserID:       r.UserID,
		Username:     r.Username,
		PasswordHash: r.PasswordHash,
		SystemRole:   tenancy.SystemRole(r.SystemRole),
		Disabled:     r.Disabled,
		CreatedAtMs:  r.CreatedAtMs,
		UpdatedAtMs:  r.UpdatedAtMs,
	}
}

type refreshTokenRow struct {
	TokenHash      string         `bun:"token_hash"`
	UserID         string         `bun:"user_id"`
	DeviceName     sql.NullString `bun:"device_name"`
	ExpiresAtMs    int64          `bun:"expires_at_ms"`
	RevokedAtMs    sql.NullInt64  `bun:"revoked_at_ms"`
	ReplacedByHash sql.NullString `bun:"replaced_by_hash"`
	CreatedAtMs    int64          `bun:"created_at_ms"`
}

func (r refreshTokenRow) toRecord() *RefreshTokenRecord {
	rec := &RefreshTokenRecord{
		TokenHash:   r.TokenHash,
		UserID:      r.UserID,
		DeviceName:  r.DeviceName.String,
		ExpiresAtMs: r.ExpiresAtMs,
		CreatedAtMs: r.CreatedAtMs,
	}
	if r.ReplacedByHash.Valid {
		rec.ReplacedByHash = r.ReplacedByHash.String
	}
	if r.RevokedAtMs.Valid {
		v := r.RevokedAtMs.Int64
		rec.RevokedAtMs = &v
	}
	return rec
}

type inviteRow struct {
	ID                string        `bun:"id"`
	CodeHash          string        `bun:"code_hash"`
	SystemRole        string        `bun:"system_role"`
	ProjectGrantsJSON string        `bun:"project_grants_json"`
	MaxUses           int           `bun:"max_uses"`
	UsedCount         int           `bun:"used_count"`
	ExpiresAtMs       int64         `bun:"expires_at_ms"`
	CreatedBy         string        `bun:"created_by"`
	RevokedAtMs       sql.NullInt64 `bun:"revoked_at_ms"`
	CreatedAtMs       int64         `bun:"created_at_ms"`
}

func (r inviteRow) toRecord() *InviteRecord {
	inv := &InviteRecord{
		ID:                r.ID,
		CodeHash:          r.CodeHash,
		SystemRole:        r.SystemRole,
		ProjectGrantsJSON: r.ProjectGrantsJSON,
		MaxUses:           r.MaxUses,
		UsedCount:         r.UsedCount,
		ExpiresAtMs:       r.ExpiresAtMs,
		CreatedBy:         r.CreatedBy,
		CreatedAtMs:       r.CreatedAtMs,
	}
	if r.RevokedAtMs.Valid {
		v := r.RevokedAtMs.Int64
		inv.RevokedAtMs = &v
	}
	return inv
}

type projectMemberRow struct {
	WorkspaceID string `bun:"workspace_id"`
	UserID      string `bun:"user_id"`
	Role        string `bun:"role"`
	CreatedAtMs int64  `bun:"created_at_ms"`
	UpdatedAtMs int64  `bun:"updated_at_ms"`
}

const userColumns = `user_id, username, password_hash, system_role, disabled, created_at_ms, updated_at_ms`
const refreshTokenColumns = `token_hash, user_id, device_name, expires_at_ms, revoked_at_ms, replaced_by_hash, created_at_ms`
const inviteColumns = `id, code_hash, system_role, project_grants_json, max_uses, used_count, expires_at_ms, created_by, revoked_at_ms, created_at_ms`

func nullableString(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func nullableMs(ms *int64) any {
	if ms == nil {
		return nil
	}
	return *ms
}

func isUniqueViolation(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "unique constraint") ||
		strings.Contains(msg, "duplicate key") ||
		strings.Contains(msg, "23505") ||
		strings.Contains(msg, "constraint failed: users.username") ||
		strings.Contains(msg, "constraint failed: invite_codes.code_hash") ||
		strings.Contains(msg, "constraint failed: refresh_tokens")
}

func insertUserQuery(ctx context.Context, conn bun.IDB, u *User) error {
	_, err := conn.NewRaw(
		`INSERT INTO users (user_id, username, password_hash, system_role, disabled, created_at_ms, updated_at_ms)
		 VALUES (?, ?, ?, ?, ?, ?, ?)`,
		u.UserID, u.Username, u.PasswordHash, string(u.SystemRole), u.Disabled, u.CreatedAtMs, u.UpdatedAtMs,
	).Exec(ctx)
	if isUniqueViolation(err) {
		return ErrUsernameTaken
	}
	return err
}

func insertRefreshTokenQuery(ctx context.Context, conn bun.IDB, rec *RefreshTokenRecord) error {
	_, err := conn.NewRaw(
		`INSERT INTO refresh_tokens (token_hash, user_id, device_name, expires_at_ms, revoked_at_ms, replaced_by_hash, created_at_ms)
		 VALUES (?, ?, ?, ?, ?, ?, ?)`,
		rec.TokenHash, rec.UserID, nullableString(rec.DeviceName), rec.ExpiresAtMs,
		nullableMs(rec.RevokedAtMs), nullableString(rec.ReplacedByHash), rec.CreatedAtMs,
	).Exec(ctx)
	return err
}

func (r *SQLRepository) CountUsers(ctx context.Context) (int, error) {
	var count int
	if err := r.db.NewRaw(`SELECT COUNT(*) FROM users`).Scan(ctx, &count); err != nil {
		return 0, err
	}
	return count, nil
}

func (r *SQLRepository) GetUserByUsername(ctx context.Context, username string) (*User, error) {
	var row userRow
	err := r.db.NewRaw(`SELECT `+userColumns+` FROM users WHERE username = ?`, username).Scan(ctx, &row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return row.toUser(), nil
}

func (r *SQLRepository) GetUserByID(ctx context.Context, userID string) (*User, error) {
	var row userRow
	err := r.db.NewRaw(`SELECT `+userColumns+` FROM users WHERE user_id = ?`, userID).Scan(ctx, &row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return row.toUser(), nil
}

func (r *SQLRepository) CreateUser(ctx context.Context, u *User) error {
	if u == nil || u.UserID == "" || u.Username == "" {
		return ErrInvalidInput
	}
	return insertUserQuery(ctx, r.db, u)
}

func (r *SQLRepository) BootstrapCreateAdmin(ctx context.Context, u *User) error {
	if u == nil || u.UserID == "" || u.Username == "" {
		return ErrInvalidInput
	}
	return r.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		var count int
		if err := tx.NewRaw(`SELECT COUNT(*) FROM users`).Scan(ctx, &count); err != nil {
			return err
		}
		if count != 0 {
			return ErrBootstrapClosed
		}
		return insertUserQuery(ctx, tx, u)
	})
}

func (r *SQLRepository) UpdateUserPassword(ctx context.Context, userID, passwordHash string, nowMs int64) error {
	_, err := r.db.NewRaw(
		`UPDATE users SET password_hash = ?, updated_at_ms = ? WHERE user_id = ?`,
		passwordHash, nowMs, userID,
	).Exec(ctx)
	return err
}

func (r *SQLRepository) ListUsers(ctx context.Context, limit, offset int) ([]*User, error) {
	if limit <= 0 {
		limit = 100
	}
	if offset < 0 {
		offset = 0
	}
	var rows []userRow
	err := r.db.NewRaw(
		`SELECT `+userColumns+` FROM users ORDER BY created_at_ms ASC, user_id ASC LIMIT ? OFFSET ?`,
		limit, offset,
	).Scan(ctx, &rows)
	if errors.Is(err, sql.ErrNoRows) {
		return []*User{}, nil
	}
	if err != nil {
		return nil, err
	}
	out := make([]*User, 0, len(rows))
	for _, row := range rows {
		out = append(out, row.toUser())
	}
	return out, nil
}

func (r *SQLRepository) CountActiveAdmins(ctx context.Context) (int, error) {
	var count int
	if err := r.db.NewRaw(
		`SELECT COUNT(*) FROM users WHERE system_role = ? AND disabled = ?`,
		string(tenancy.SystemRoleAdmin), false,
	).Scan(ctx, &count); err != nil {
		return 0, err
	}
	return count, nil
}

func (r *SQLRepository) UpdateUserAccount(ctx context.Context, userID string, role *tenancy.SystemRole, disabled *bool, nowMs int64) (*User, error) {
	var out *User
	err := r.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		var row userRow
		err := tx.NewRaw(`SELECT `+userColumns+` FROM users WHERE user_id = ?`, userID).Scan(ctx, &row)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrUserNotFound
		}
		if err != nil {
			return err
		}
		u := row.toUser()
		if role != nil {
			u.SystemRole = *role
		}
		if disabled != nil {
			u.Disabled = *disabled
		}
		u.UpdatedAtMs = nowMs
		if _, err := tx.NewRaw(
			`UPDATE users SET system_role = ?, disabled = ?, updated_at_ms = ? WHERE user_id = ?`,
			string(u.SystemRole), u.Disabled, nowMs, userID,
		).Exec(ctx); err != nil {
			return err
		}
		out = u
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (r *SQLRepository) CreateRefreshToken(ctx context.Context, rec *RefreshTokenRecord) error {
	if rec == nil || rec.TokenHash == "" {
		return ErrInvalidInput
	}
	return insertRefreshTokenQuery(ctx, r.db, rec)
}

func (r *SQLRepository) GetRefreshTokenByHash(ctx context.Context, tokenHash string) (*RefreshTokenRecord, error) {
	var row refreshTokenRow
	err := r.db.NewRaw(`SELECT `+refreshTokenColumns+` FROM refresh_tokens WHERE token_hash = ?`, tokenHash).Scan(ctx, &row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return row.toRecord(), nil
}

func (r *SQLRepository) RotateRefreshToken(ctx context.Context, oldHash string, newRec *RefreshTokenRecord, nowMs int64) (RotateOutcome, *RefreshTokenRecord, error) {
	if oldHash == "" || newRec == nil || newRec.TokenHash == "" {
		return "", nil, ErrInvalidInput
	}
	var outcome RotateOutcome
	var oldRec *RefreshTokenRecord
	err := r.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		var row refreshTokenRow
		err := tx.NewRaw(`SELECT `+refreshTokenColumns+` FROM refresh_tokens WHERE token_hash = ?`, oldHash).Scan(ctx, &row)
		if errors.Is(err, sql.ErrNoRows) {
			outcome = RotateNotFound
			return nil
		}
		if err != nil {
			return err
		}
		oldRec = row.toRecord()
		if oldRec.RevokedAtMs != nil {
			if oldRec.ReplacedByHash != "" {
				outcome = RotateReuseDetected
			} else {
				outcome = RotateRevoked
			}
			return nil
		}
		if oldRec.ExpiresAtMs <= nowMs {
			outcome = RotateExpired
			return nil
		}
		res, err := tx.NewRaw(
			`UPDATE refresh_tokens SET revoked_at_ms = ?, replaced_by_hash = ?
			 WHERE token_hash = ? AND revoked_at_ms IS NULL`,
			nowMs, newRec.TokenHash, oldHash,
		).Exec(ctx)
		if err != nil {
			return err
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if affected != 1 {
			// Lost a race against a concurrent rotation/revocation: report reuse
			// so the caller revokes the user's tokens defensively.
			outcome = RotateReuseDetected
			return nil
		}
		if err := insertRefreshTokenQuery(ctx, tx, newRec); err != nil {
			return err
		}
		outcome = RotateOK
		return nil
	})
	if err != nil {
		return "", nil, err
	}
	return outcome, oldRec, nil
}

func (r *SQLRepository) RevokeRefreshToken(ctx context.Context, tokenHash string, nowMs int64) error {
	_, err := r.db.NewRaw(
		`UPDATE refresh_tokens SET revoked_at_ms = ? WHERE token_hash = ? AND revoked_at_ms IS NULL`,
		nowMs, tokenHash,
	).Exec(ctx)
	return err
}

func (r *SQLRepository) RevokeAllUserRefreshTokens(ctx context.Context, userID string, nowMs int64) error {
	_, err := r.db.NewRaw(
		`UPDATE refresh_tokens SET revoked_at_ms = ? WHERE user_id = ? AND revoked_at_ms IS NULL`,
		nowMs, userID,
	).Exec(ctx)
	return err
}

func (r *SQLRepository) CreateInvite(ctx context.Context, inv *InviteRecord) error {
	if inv == nil || inv.ID == "" || inv.CodeHash == "" {
		return ErrInvalidInput
	}
	_, err := r.db.NewRaw(
		`INSERT INTO invite_codes (`+inviteColumns+`) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		inv.ID, inv.CodeHash, inv.SystemRole, inv.ProjectGrantsJSON, inv.MaxUses, inv.UsedCount,
		inv.ExpiresAtMs, inv.CreatedBy, nullableMs(inv.RevokedAtMs), inv.CreatedAtMs,
	).Exec(ctx)
	if isUniqueViolation(err) {
		return ErrInvalidInput
	}
	return err
}

func (r *SQLRepository) ListInvites(ctx context.Context, limit, offset int) ([]*InviteRecord, error) {
	if limit <= 0 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}
	var rows []inviteRow
	err := r.db.NewRaw(
		`SELECT `+inviteColumns+` FROM invite_codes ORDER BY created_at_ms DESC, id DESC LIMIT ? OFFSET ?`,
		limit, offset,
	).Scan(ctx, &rows)
	if errors.Is(err, sql.ErrNoRows) {
		return []*InviteRecord{}, nil
	}
	if err != nil {
		return nil, err
	}
	out := make([]*InviteRecord, 0, len(rows))
	for _, row := range rows {
		out = append(out, row.toRecord())
	}
	return out, nil
}

func (r *SQLRepository) RevokeInvite(ctx context.Context, id string, nowMs int64) error {
	_, err := r.db.NewRaw(
		`UPDATE invite_codes SET revoked_at_ms = ? WHERE id = ? AND revoked_at_ms IS NULL`,
		nowMs, id,
	).Exec(ctx)
	return err
}

func (r *SQLRepository) ConsumeInviteAndCreateUser(ctx context.Context, codeHash string, newUser *User, nowMs int64) error {
	if codeHash == "" || newUser == nil || newUser.UserID == "" || newUser.Username == "" {
		return ErrInvalidInput
	}
	return r.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		var row inviteRow
		err := tx.NewRaw(`SELECT `+inviteColumns+` FROM invite_codes WHERE code_hash = ?`, codeHash).Scan(ctx, &row)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrInviteInvalid
		}
		if err != nil {
			return err
		}
		inv := row.toRecord()
		if inv.RevokedAtMs != nil {
			return ErrInviteInvalid
		}
		if inv.ExpiresAtMs <= nowMs {
			return ErrInviteExpired
		}
		if inv.UsedCount >= inv.MaxUses {
			return ErrInviteExhausted
		}
		grants, err := ParseProjectGrants(inv.ProjectGrantsJSON)
		if err != nil {
			return err
		}
		res, err := tx.NewRaw(
			`UPDATE invite_codes SET used_count = used_count + 1
			 WHERE id = ? AND used_count < max_uses AND revoked_at_ms IS NULL`,
			inv.ID,
		).Exec(ctx)
		if err != nil {
			return err
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if affected != 1 {
			return ErrInviteExhausted
		}
		role := inv.SystemRole
		if role == "" {
			role = string(tenancy.SystemRoleMember)
		}
		newUser.SystemRole = tenancy.SystemRole(role)
		if err := insertUserQuery(ctx, tx, newUser); err != nil {
			if errors.Is(err, ErrUsernameTaken) {
				return ErrUsernameTaken
			}
			return err
		}
		for _, g := range grants {
			if err := applyProjectGrantTx(ctx, tx, g.WorkspaceID, newUser.UserID, g.Role, nowMs); err != nil {
				return err
			}
		}
		return nil
	})
}

// applyProjectGrantTx upserts a project membership: if no row exists it is
// inserted; if a row exists the role is upgraded only when the granted role
// has a strictly higher privilege level (never downgraded) and updated_at_ms
// advances only on an actual change.
func applyProjectGrantTx(ctx context.Context, tx bun.Tx, workspaceID, userID, role string, nowMs int64) error {
	res, err := tx.NewRaw(
		`INSERT INTO project_members (workspace_id, user_id, role, created_at_ms, updated_at_ms)
		 VALUES (?, ?, ?, ?, ?)
		 ON CONFLICT (workspace_id, user_id) DO NOTHING`,
		workspaceID, userID, role, nowMs, nowMs,
	).Exec(ctx)
	if err != nil {
		return err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if affected == 1 {
		return nil
	}
	var existingRole string
	if err := tx.NewRaw(
		`SELECT role FROM project_members WHERE workspace_id = ? AND user_id = ?`,
		workspaceID, userID,
	).Scan(ctx, &existingRole); err != nil {
		return err
	}
	if tenancy.Role(role).Level() > tenancy.Role(existingRole).Level() {
		_, err := tx.NewRaw(
			`UPDATE project_members SET role = ?, updated_at_ms = ?
			 WHERE workspace_id = ? AND user_id = ?`,
			role, nowMs, workspaceID, userID,
		).Exec(ctx)
		return err
	}
	return nil
}

func (r *SQLRepository) GetProjectMember(ctx context.Context, workspaceID, userID string) (*ProjectMember, error) {
	var row projectMemberRow
	err := r.db.NewRaw(
		`SELECT workspace_id, user_id, role, created_at_ms, updated_at_ms
		 FROM project_members WHERE workspace_id = ? AND user_id = ?`,
		workspaceID, userID,
	).Scan(ctx, &row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &ProjectMember{
		WorkspaceID: row.WorkspaceID,
		UserID:      row.UserID,
		Role:        row.Role,
		CreatedAtMs: row.CreatedAtMs,
		UpdatedAtMs: row.UpdatedAtMs,
	}, nil
}
