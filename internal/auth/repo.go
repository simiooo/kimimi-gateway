package auth

import (
	"context"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

// Repository is the persistence contract for auth data. It is implemented by
// MemRepository (in-memory, concurrency-safe) and SQLRepository (Bun-backed,
// SQLite/Postgres).
//
// Lookup convention: Get* methods return (nil, nil) when the record does not
// exist. Storage failures return a non-nil error.
type Repository interface {
	// Users
	CountUsers(ctx context.Context) (int, error)
	GetUserByUsername(ctx context.Context, username string) (*User, error)
	GetUserByID(ctx context.Context, userID string) (*User, error)
	// CreateUser inserts a user; duplicate username returns ErrUsernameTaken.
	CreateUser(ctx context.Context, u *User) error
	// BootstrapCreateAdmin inserts the first admin only if the users table is
	// completely empty. The count check and insert run in one transaction (or
	// under one lock); if any user exists it returns ErrBootstrapClosed.
	BootstrapCreateAdmin(ctx context.Context, u *User) error
	// UpdateUserPassword replaces the password hash and updates updated_at_ms.
	UpdateUserPassword(ctx context.Context, userID, passwordHash string, nowMs int64) error
	// ListUsers returns users ordered by created_at_ms ascending, then user_id
	// ascending for stable pagination. A non-positive limit uses the repository
	// default (100); a negative offset is treated as 0.
	ListUsers(ctx context.Context, limit, offset int) ([]*User, error)
	// CountActiveAdmins counts users with system_role = 'admin' and disabled = false.
	CountActiveAdmins(ctx context.Context) (int, error)
	// UpdateUserAccount updates the non-nil fields of a user and advances
	// updated_at_ms, returning the latest row. A nil role or disabled leaves
	// that field unchanged. Returns (nil, ErrUserNotFound) when the user does
	// not exist.
	UpdateUserAccount(ctx context.Context, userID string, role *tenancy.SystemRole, disabled *bool, nowMs int64) (*User, error)

	// Refresh tokens
	CreateRefreshToken(ctx context.Context, rec *RefreshTokenRecord) error
	GetRefreshTokenByHash(ctx context.Context, tokenHash string) (*RefreshTokenRecord, error)
	// RotateRefreshToken atomically validates oldHash and, when active, marks it
	// revoked with replaced_by_hash=newRec.TokenHash and inserts newRec in a
	// single transaction.
	//
	// Outcomes:
	//   - RotateOK: old token active, rotation committed.
	//   - RotateReuseDetected: old token already rotated (revoked with a
	//     replaced_by_hash set); caller must revoke all user refresh tokens.
	//   - RotateRevoked: old token was revoked without replacement (logout,
	//     password change).
	//   - RotateExpired: old token expired.
	//   - RotateNotFound: unknown hash.
	RotateRefreshToken(ctx context.Context, oldHash string, newRec *RefreshTokenRecord, nowMs int64) (RotateOutcome, *RefreshTokenRecord, error)
	// RevokeRefreshToken marks a token revoked; idempotent for unknown hashes.
	RevokeRefreshToken(ctx context.Context, tokenHash string, nowMs int64) error
	// RevokeAllUserRefreshTokens revokes every non-revoked refresh token of a user.
	RevokeAllUserRefreshTokens(ctx context.Context, userID string, nowMs int64) error

	// Invites
	CreateInvite(ctx context.Context, inv *InviteRecord) error
	ListInvites(ctx context.Context, limit, offset int) ([]*InviteRecord, error)
	// RevokeInvite marks an invite revoked; idempotent when already revoked or
	// unknown.
	RevokeInvite(ctx context.Context, id string, nowMs int64) error
	// ConsumeInviteAndCreateUser atomically validates the invite (exists, not
	// revoked, expires_at_ms > nowMs, used_count < max_uses), increments
	// used_count, creates the user (overriding newUser.SystemRole with the
	// invite's system_role) and applies the invite's project_grants_json to
	// project_members.
	//
	// Error mapping: ErrInviteInvalid, ErrInviteExpired, ErrInviteExhausted,
	// ErrUsernameTaken.
	ConsumeInviteAndCreateUser(ctx context.Context, codeHash string, newUser *User, nowMs int64) error

	// Project members
	// GetProjectMember returns (nil, nil) when no membership row exists.
	GetProjectMember(ctx context.Context, workspaceID, userID string) (*ProjectMember, error)
}
