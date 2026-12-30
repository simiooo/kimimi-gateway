package auth

import (
	"context"
	"sort"
	"sync"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

// MemRepository is a concurrency-safe in-memory Repository for tests and
// single-process development. A single RWMutex makes each multi-step operation
// (BootstrapCreateAdmin, RotateRefreshToken, ConsumeInviteAndCreateUser)
// atomic, mirroring the SQL transaction semantics.
type MemRepository struct {
	mu             sync.RWMutex
	usersByID      map[string]*User
	usersByName    map[string]string
	refreshTokens  map[string]*RefreshTokenRecord
	invites        map[string]*InviteRecord
	inviteByHash   map[string]string
	projectMembers map[string]map[string]*ProjectMember
}

var _ Repository = (*MemRepository)(nil)

// NewMemRepository creates an empty MemRepository.
func NewMemRepository() *MemRepository {
	return &MemRepository{
		usersByID:      make(map[string]*User),
		usersByName:    make(map[string]string),
		refreshTokens:  make(map[string]*RefreshTokenRecord),
		invites:        make(map[string]*InviteRecord),
		inviteByHash:   make(map[string]string),
		projectMembers: make(map[string]map[string]*ProjectMember),
	}
}

func cloneUser(u *User) *User {
	if u == nil {
		return nil
	}
	cp := *u
	return &cp
}

func cloneRefreshToken(rec *RefreshTokenRecord) *RefreshTokenRecord {
	if rec == nil {
		return nil
	}
	cp := *rec
	if rec.RevokedAtMs != nil {
		v := *rec.RevokedAtMs
		cp.RevokedAtMs = &v
	}
	return &cp
}

func cloneInvite(inv *InviteRecord) *InviteRecord {
	if inv == nil {
		return nil
	}
	cp := *inv
	if inv.RevokedAtMs != nil {
		v := *inv.RevokedAtMs
		cp.RevokedAtMs = &v
	}
	return &cp
}

func cloneProjectMember(pm *ProjectMember) *ProjectMember {
	if pm == nil {
		return nil
	}
	cp := *pm
	return &cp
}

func (r *MemRepository) CountUsers(_ context.Context) (int, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.usersByID), nil
}

func (r *MemRepository) GetUserByUsername(_ context.Context, username string) (*User, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	id, ok := r.usersByName[username]
	if !ok {
		return nil, nil
	}
	return cloneUser(r.usersByID[id]), nil
}

func (r *MemRepository) GetUserByID(_ context.Context, userID string) (*User, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return cloneUser(r.usersByID[userID]), nil
}

func (r *MemRepository) CreateUser(_ context.Context, u *User) error {
	if u == nil || u.UserID == "" || u.Username == "" {
		return ErrInvalidInput
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.usersByName[u.Username]; exists {
		return ErrUsernameTaken
	}
	if _, exists := r.usersByID[u.UserID]; exists {
		return ErrInvalidInput
	}
	cp := cloneUser(u)
	r.usersByID[cp.UserID] = cp
	r.usersByName[cp.Username] = cp.UserID
	return nil
}

func (r *MemRepository) BootstrapCreateAdmin(_ context.Context, u *User) error {
	if u == nil || u.UserID == "" || u.Username == "" {
		return ErrInvalidInput
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.usersByID) != 0 {
		return ErrBootstrapClosed
	}
	cp := cloneUser(u)
	r.usersByID[cp.UserID] = cp
	r.usersByName[cp.Username] = cp.UserID
	return nil
}

func (r *MemRepository) UpdateUserPassword(_ context.Context, userID, passwordHash string, nowMs int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	u, ok := r.usersByID[userID]
	if !ok {
		return nil
	}
	u.PasswordHash = passwordHash
	u.UpdatedAtMs = nowMs
	return nil
}

func (r *MemRepository) ListUsers(_ context.Context, limit, offset int) ([]*User, error) {
	if limit <= 0 {
		limit = 100
	}
	if offset < 0 {
		offset = 0
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	all := make([]*User, 0, len(r.usersByID))
	for _, u := range r.usersByID {
		all = append(all, cloneUser(u))
	}
	sort.Slice(all, func(i, j int) bool {
		if all[i].CreatedAtMs != all[j].CreatedAtMs {
			return all[i].CreatedAtMs < all[j].CreatedAtMs
		}
		return all[i].UserID < all[j].UserID
	})
	if offset >= len(all) {
		return []*User{}, nil
	}
	end := offset + limit
	if end > len(all) {
		end = len(all)
	}
	return all[offset:end], nil
}

func (r *MemRepository) CountActiveAdmins(_ context.Context) (int, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	n := 0
	for _, u := range r.usersByID {
		if u.SystemRole == tenancy.SystemRoleAdmin && !u.Disabled {
			n++
		}
	}
	return n, nil
}

func (r *MemRepository) UpdateUserAccount(_ context.Context, userID string, role *tenancy.SystemRole, disabled *bool, nowMs int64) (*User, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	u, ok := r.usersByID[userID]
	if !ok {
		return nil, ErrUserNotFound
	}
	if role != nil {
		u.SystemRole = *role
	}
	if disabled != nil {
		u.Disabled = *disabled
	}
	u.UpdatedAtMs = nowMs
	return cloneUser(u), nil
}

func (r *MemRepository) CreateRefreshToken(_ context.Context, rec *RefreshTokenRecord) error {
	if rec == nil || rec.TokenHash == "" {
		return ErrInvalidInput
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.refreshTokens[rec.TokenHash]; exists {
		return ErrInvalidInput
	}
	r.refreshTokens[rec.TokenHash] = cloneRefreshToken(rec)
	return nil
}

func (r *MemRepository) GetRefreshTokenByHash(_ context.Context, tokenHash string) (*RefreshTokenRecord, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return cloneRefreshToken(r.refreshTokens[tokenHash]), nil
}

func (r *MemRepository) RotateRefreshToken(_ context.Context, oldHash string, newRec *RefreshTokenRecord, nowMs int64) (RotateOutcome, *RefreshTokenRecord, error) {
	if oldHash == "" || newRec == nil || newRec.TokenHash == "" {
		return "", nil, ErrInvalidInput
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	old, ok := r.refreshTokens[oldHash]
	if !ok {
		return RotateNotFound, nil, nil
	}
	snapshot := cloneRefreshToken(old)
	if old.RevokedAtMs != nil {
		if old.ReplacedByHash != "" {
			return RotateReuseDetected, snapshot, nil
		}
		return RotateRevoked, snapshot, nil
	}
	if old.ExpiresAtMs <= nowMs {
		return RotateExpired, snapshot, nil
	}
	if _, exists := r.refreshTokens[newRec.TokenHash]; exists {
		return "", nil, ErrInvalidInput
	}
	revokedAt := nowMs
	old.RevokedAtMs = &revokedAt
	old.ReplacedByHash = newRec.TokenHash
	r.refreshTokens[newRec.TokenHash] = cloneRefreshToken(newRec)
	return RotateOK, snapshot, nil
}

func (r *MemRepository) RevokeRefreshToken(_ context.Context, tokenHash string, nowMs int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if rec, ok := r.refreshTokens[tokenHash]; ok && rec.RevokedAtMs == nil {
		revokedAt := nowMs
		rec.RevokedAtMs = &revokedAt
	}
	return nil
}

func (r *MemRepository) RevokeAllUserRefreshTokens(_ context.Context, userID string, nowMs int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, rec := range r.refreshTokens {
		if rec.UserID == userID && rec.RevokedAtMs == nil {
			revokedAt := nowMs
			rec.RevokedAtMs = &revokedAt
		}
	}
	return nil
}

func (r *MemRepository) CreateInvite(_ context.Context, inv *InviteRecord) error {
	if inv == nil || inv.ID == "" || inv.CodeHash == "" {
		return ErrInvalidInput
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.invites[inv.ID]; exists {
		return ErrInvalidInput
	}
	if _, exists := r.inviteByHash[inv.CodeHash]; exists {
		return ErrInvalidInput
	}
	cp := cloneInvite(inv)
	r.invites[cp.ID] = cp
	r.inviteByHash[cp.CodeHash] = cp.ID
	return nil
}

func (r *MemRepository) ListInvites(_ context.Context, limit, offset int) ([]*InviteRecord, error) {
	if limit <= 0 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	all := make([]*InviteRecord, 0, len(r.invites))
	for _, inv := range r.invites {
		all = append(all, cloneInvite(inv))
	}
	// Sort newest first by created_at_ms, tie-break by ID for determinism.
	sortInvitesNewestFirst(all)
	if offset >= len(all) {
		return []*InviteRecord{}, nil
	}
	end := offset + limit
	if end > len(all) {
		end = len(all)
	}
	return all[offset:end], nil
}

func (r *MemRepository) RevokeInvite(_ context.Context, id string, nowMs int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if inv, ok := r.invites[id]; ok && inv.RevokedAtMs == nil {
		revokedAt := nowMs
		inv.RevokedAtMs = &revokedAt
	}
	return nil
}

func (r *MemRepository) ConsumeInviteAndCreateUser(_ context.Context, codeHash string, newUser *User, nowMs int64) error {
	if codeHash == "" || newUser == nil || newUser.UserID == "" || newUser.Username == "" {
		return ErrInvalidInput
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	id, ok := r.inviteByHash[codeHash]
	if !ok {
		return ErrInviteInvalid
	}
	inv := r.invites[id]
	if inv == nil || inv.RevokedAtMs != nil {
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
	if _, exists := r.usersByName[newUser.Username]; exists {
		return ErrUsernameTaken
	}
	if _, exists := r.usersByID[newUser.UserID]; exists {
		return ErrInvalidInput
	}
	role := inv.SystemRole
	if role == "" {
		role = string(tenancy.SystemRoleMember)
	}
	newUser.SystemRole = tenancy.SystemRole(role)
	inv.UsedCount++
	cp := cloneUser(newUser)
	r.usersByID[cp.UserID] = cp
	r.usersByName[cp.Username] = cp.UserID
	for _, g := range grants {
		r.upsertProjectMemberLocked(g.WorkspaceID, cp.UserID, g.Role, nowMs)
	}
	return nil
}

func (r *MemRepository) upsertProjectMemberLocked(workspaceID, userID, role string, nowMs int64) {
	byUser, ok := r.projectMembers[workspaceID]
	if !ok {
		byUser = make(map[string]*ProjectMember)
		r.projectMembers[workspaceID] = byUser
	}
	existing, ok := byUser[userID]
	if !ok {
		byUser[userID] = &ProjectMember{
			WorkspaceID: workspaceID,
			UserID:      userID,
			Role:        role,
			CreatedAtMs: nowMs,
			UpdatedAtMs: nowMs,
		}
		return
	}
	// Never downgrade an existing higher role; upgrade only when the granted
	// role has a strictly higher privilege level.
	if tenancy.Role(role).Level() > tenancy.Role(existing.Role).Level() {
		existing.Role = role
		existing.UpdatedAtMs = nowMs
	}
}

func (r *MemRepository) GetProjectMember(_ context.Context, workspaceID, userID string) (*ProjectMember, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	byUser, ok := r.projectMembers[workspaceID]
	if !ok {
		return nil, nil
	}
	return cloneProjectMember(byUser[userID]), nil
}

func sortInvitesNewestFirst(list []*InviteRecord) {
	// Insertion sort: lists are tiny and this avoids pulling in extra imports
	// beyond deterministic comparison.
	for i := 1; i < len(list); i++ {
		cur := list[i]
		j := i - 1
		for j >= 0 && (list[j].CreatedAtMs < cur.CreatedAtMs ||
			(list[j].CreatedAtMs == cur.CreatedAtMs && list[j].ID < cur.ID)) {
			list[j+1] = list[j]
			j--
		}
		list[j+1] = cur
	}
}
