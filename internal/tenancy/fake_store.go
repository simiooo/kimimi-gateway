package tenancy

import (
	"context"
	"fmt"
	"sync"
)

// FakeACLStore is a concurrency-safe in-memory ACLStore for unit tests and
// integration development. Real storage packages implement ACLStore instead.
type FakeACLStore struct {
	mu         sync.RWMutex
	sessionWS  map[string]string
	projectACL map[string]map[string]Role
	sessionACL map[string]fakeSessionACL
}

type fakeSessionACL struct {
	mode    string
	members map[string]Role
}

var _ ACLStore = (*FakeACLStore)(nil)

// NewFakeACLStore creates an empty FakeACLStore.
func NewFakeACLStore() *FakeACLStore {
	return &FakeACLStore{
		sessionWS:  make(map[string]string),
		projectACL: make(map[string]map[string]Role),
		sessionACL: make(map[string]fakeSessionACL),
	}
}

// SetSessionWorkspace registers the workspace owning sessionID.
func (s *FakeACLStore) SetSessionWorkspace(sessionID, workspaceID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sessionWS == nil {
		s.sessionWS = make(map[string]string)
	}
	s.sessionWS[sessionID] = workspaceID
}

// SetProjectRole grants role to userID inside workspaceID.
func (s *FakeACLStore) SetProjectRole(workspaceID, userID string, role Role) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.projectACL == nil {
		s.projectACL = make(map[string]map[string]Role)
	}
	members := s.projectACL[workspaceID]
	if members == nil {
		members = make(map[string]Role)
		s.projectACL[workspaceID] = members
	}
	members[userID] = role
}

// RemoveProjectRole removes userID from workspaceID's project ACL.
func (s *FakeACLStore) RemoveProjectRole(workspaceID, userID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if members := s.projectACL[workspaceID]; members != nil {
		delete(members, userID)
	}
}

// SetSessionACL sets the session ACL mode ("inherited" | "members") and its
// member roles. Setting mode "inherited" with no members is equivalent to
// clearing the custom member list.
func (s *FakeACLStore) SetSessionACL(sessionID, mode string, members map[string]Role) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sessionACL == nil {
		s.sessionACL = make(map[string]fakeSessionACL)
	}
	cp := make(map[string]Role, len(members))
	for uid, role := range members {
		cp[uid] = role
	}
	s.sessionACL[sessionID] = fakeSessionACL{mode: mode, members: cp}
}

// ClearSessionACL removes the session_acl row for sessionID.
func (s *FakeACLStore) ClearSessionACL(sessionID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.sessionACL, sessionID)
}

func (s *FakeACLStore) ResolveSessionWorkspace(_ context.Context, sessionID string) (string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ws, ok := s.sessionWS[sessionID]
	if !ok || ws == "" {
		return "", fmt.Errorf("%w: session %s", ErrNotFound, sessionID)
	}
	return ws, nil
}

func (s *FakeACLStore) ProjectMembership(_ context.Context, workspaceID, userID string) (Role, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	members, ok := s.projectACL[workspaceID]
	if !ok {
		return RoleNone, false, nil
	}
	return members[userID], true, nil
}

func (s *FakeACLStore) SessionACLMode(_ context.Context, sessionID string) (string, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	acl, ok := s.sessionACL[sessionID]
	if !ok {
		return "", false, nil
	}
	return acl.mode, true, nil
}

func (s *FakeACLStore) SessionMemberRole(_ context.Context, sessionID, userID string) (Role, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	acl, ok := s.sessionACL[sessionID]
	if !ok {
		return RoleNone, false, nil
	}
	role, ok := acl.members[userID]
	if !ok {
		return RoleNone, false, nil
	}
	return role, true, nil
}

func (s *FakeACLStore) ProjectOwnerCount(_ context.Context, workspaceID string) (int, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	count := 0
	for _, role := range s.projectACL[workspaceID] {
		if role == RoleOwner {
			count++
		}
	}
	return count, nil
}
