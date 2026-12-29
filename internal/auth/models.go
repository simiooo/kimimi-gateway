package auth

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

// User is the persisted account model (table users).
type User struct {
	UserID       string
	Username     string
	PasswordHash string
	SystemRole   tenancy.SystemRole
	Disabled     bool
	CreatedAtMs  int64
	UpdatedAtMs  int64
}

// RefreshTokenRecord is the persisted refresh token row (table refresh_tokens).
// TokenHash is the lowercase hex SHA-256 of the opaque refresh token; the
// plaintext token is never stored server-side.
type RefreshTokenRecord struct {
	TokenHash      string
	UserID         string
	DeviceName     string
	ExpiresAtMs    int64
	RevokedAtMs    *int64
	ReplacedByHash string
	CreatedAtMs    int64
}

// InviteRecord is the persisted invite row (table invite_codes).
// CodeHash is the lowercase hex SHA-256 of the plaintext invite code; only
// the create response ever carries the plaintext code/link.
type InviteRecord struct {
	ID                string
	CodeHash          string
	SystemRole        string
	ProjectGrantsJSON string
	MaxUses           int
	UsedCount         int
	ExpiresAtMs       int64
	CreatedBy         string
	RevokedAtMs       *int64
	CreatedAtMs       int64
}

// Revoked reports whether the invite has been revoked.
func (inv *InviteRecord) Revoked() bool {
	return inv != nil && inv.RevokedAtMs != nil
}

// ProjectGrant is a single pre-authorized project membership carried by an
// invite (project_grants_json array element).
type ProjectGrant struct {
	WorkspaceID string `json:"workspace_id"`
	Role        string `json:"role"`
}

// ProjectMember is a row of project_members.
type ProjectMember struct {
	WorkspaceID string
	UserID      string
	Role        string
	CreatedAtMs int64
	UpdatedAtMs int64
}

// ParseProjectGrants parses and validates an invite's project_grants_json.
// An empty string is treated as no grants. Roles must be viewer/editor/owner
// and workspace_id must be non-empty.
func ParseProjectGrants(raw string) ([]ProjectGrant, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "null" {
		return nil, nil
	}
	var grants []ProjectGrant
	if err := json.Unmarshal([]byte(trimmed), &grants); err != nil {
		return nil, ErrProjectGrantsInvalid
	}
	for i := range grants {
		grants[i].WorkspaceID = strings.TrimSpace(grants[i].WorkspaceID)
		if grants[i].WorkspaceID == "" {
			return nil, ErrProjectGrantsInvalid
		}
		role := tenancy.Role(grants[i].Role)
		if !role.Valid() {
			return nil, ErrProjectGrantsInvalid
		}
		grants[i].Role = string(role)
	}
	return grants, nil
}

// ErrProjectGrantsInvalid marks malformed invite project grants.
var ErrProjectGrantsInvalid = fmt.Errorf("%w: invalid project_grants", ErrInvalidInput)

// RotateOutcome describes the result of an atomic refresh token rotation.
type RotateOutcome string

const (
	// RotateOK: the old token was active; it was revoked and replaced by the
	// new record inside the same transaction.
	RotateOK RotateOutcome = "rotated"
	// RotateReuseDetected: the old token had already been rotated
	// (revoked_at_ms set and replaced_by_hash non-empty). Callers must revoke
	// every refresh token of that user.
	RotateReuseDetected RotateOutcome = "reuse_detected"
	// RotateRevoked: the old token was revoked without a replacement (logout,
	// password change, global revocation).
	RotateRevoked RotateOutcome = "revoked"
	// RotateExpired: the old token passed its expires_at_ms.
	RotateExpired RotateOutcome = "expired"
	// RotateNotFound: no refresh token row with that hash exists.
	RotateNotFound RotateOutcome = "not_found"
)

// UserSummary is the safe user projection returned to clients.
type UserSummary struct {
	UserID      string `json:"user_id"`
	Username    string `json:"username"`
	SystemRole  string `json:"system_role"`
	CreatedAtMs int64  `json:"created_at_ms,omitempty"`
}

func summarizeUser(u *User) UserSummary {
	if u == nil {
		return UserSummary{}
	}
	return UserSummary{
		UserID:      u.UserID,
		Username:    u.Username,
		SystemRole:  string(u.SystemRole),
		CreatedAtMs: u.CreatedAtMs,
	}
}

// AuthSession is the login/refresh/bootstrap/register payload. Its JSON shape
// matches protocol AuthSession plus expires_in (access token TTL seconds).
type AuthSession struct {
	AccessToken             string      `json:"access_token"`
	AccessTokenExpiresAtMs  int64       `json:"access_token_expires_at_ms"`
	ExpiresIn               int64       `json:"expires_in"`
	RefreshToken            string      `json:"refresh_token"`
	RefreshTokenExpiresAtMs int64       `json:"refresh_token_expires_at_ms"`
	TokenType               string      `json:"token_type"`
	User                    UserSummary `json:"user"`
}
