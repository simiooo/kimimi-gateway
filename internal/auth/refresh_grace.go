package auth

import (
	"context"
	"time"
)

const (
	// DefaultRefreshGraceWindow is how long an already-rotated refresh token
	// may be replayed idempotently. It covers lost refresh responses on flaky
	// mobile networks and app restarts before the client persisted the new
	// token, without weakening real reuse detection beyond the window.
	DefaultRefreshGraceWindow = 60 * time.Second
	// maxRefreshGraceEntries caps the in-memory idempotency cache so it cannot
	// grow without bound.
	maxRefreshGraceEntries = 2048
	// refreshGraceWaitTimeout bounds how long a concurrent request for the
	// same old token waits for the in-flight rotation to publish its result.
	refreshGraceWaitTimeout = 2 * time.Second
)

type refreshGraceEntry struct {
	session        AuthSession
	userID         string
	expiresAt      time.Time
	newRefreshHash string
}

// WithRefreshGraceWindow overrides the idempotent refresh replay window
// (default DefaultRefreshGraceWindow). A negative duration disables the grace
// window and restores strict immediate reuse detection.
func WithRefreshGraceWindow(d time.Duration) ServiceOption {
	return func(s *Service) { s.refreshGraceWindow = d }
}

func (s *Service) pruneRefreshGraceLocked(now time.Time) {
	for k, e := range s.refreshGrace {
		if !e.expiresAt.After(now) {
			delete(s.refreshGrace, k)
		}
	}
}

func (s *Service) evictRefreshGraceLocked() {
	var oldestKey string
	var oldest time.Time
	for k, e := range s.refreshGrace {
		if oldestKey == "" || e.expiresAt.Before(oldest) {
			oldestKey = k
			oldest = e.expiresAt
		}
	}
	if oldestKey != "" {
		delete(s.refreshGrace, oldestKey)
	}
}

// lookupRefreshGrace returns the cached rotation result for oldHash when it is
// still within the grace window and belongs to userID.
func (s *Service) lookupRefreshGrace(oldHash, userID string, now time.Time) (AuthSession, bool) {
	if s.refreshGraceWindow <= 0 {
		return AuthSession{}, false
	}
	s.refreshGraceMu.Lock()
	defer s.refreshGraceMu.Unlock()
	s.pruneRefreshGraceLocked(now)
	e, ok := s.refreshGrace[oldHash]
	if !ok || e.userID != userID || !e.expiresAt.After(now) {
		return AuthSession{}, false
	}
	return e.session, true
}

// beginRefreshGrace checks the grace cache and coordinates concurrent requests
// for the same old token. Exactly one caller claims ownership (ownerCh) and is
// responsible for publishing the rotation result (or ending the claim); the
// others either hit the cache or wait on the owner's channel outside the lock,
// so no DB or network I/O ever happens while refreshGraceMu is held.
func (s *Service) beginRefreshGrace(oldHash, userID string, now time.Time) (sess AuthSession, hit bool, ownerCh chan struct{}, waitCh <-chan struct{}) {
	s.refreshGraceMu.Lock()
	defer s.refreshGraceMu.Unlock()
	if s.refreshGraceWindow <= 0 {
		return AuthSession{}, false, nil, nil
	}
	s.pruneRefreshGraceLocked(now)
	if e, ok := s.refreshGrace[oldHash]; ok && e.userID == userID && e.expiresAt.After(now) {
		return e.session, true, nil, nil
	}
	if ch, ok := s.refreshGraceInFlight[oldHash]; ok {
		return AuthSession{}, false, nil, ch
	}
	if s.refreshGraceInFlight == nil {
		s.refreshGraceInFlight = make(map[string]chan struct{})
	}
	ch := make(chan struct{})
	s.refreshGraceInFlight[oldHash] = ch
	return AuthSession{}, false, ch, nil
}

// waitRefreshGrace blocks until the in-flight owner finishes, the context is
// cancelled, or the fallback timeout elapses.
func (s *Service) waitRefreshGrace(ctx context.Context, ch <-chan struct{}) {
	timer := time.NewTimer(refreshGraceWaitTimeout)
	defer timer.Stop()
	select {
	case <-ch:
	case <-ctx.Done():
	case <-timer.C:
	}
}

func (s *Service) finishRefreshGraceLocked(oldHash string, ownerCh chan struct{}) {
	if ownerCh == nil {
		return
	}
	if ch, ok := s.refreshGraceInFlight[oldHash]; ok && ch == ownerCh {
		delete(s.refreshGraceInFlight, oldHash)
		close(ownerCh)
	}
}

// publishRefreshGrace stores the successful rotation result and wakes any
// concurrent waiters for the same old token.
func (s *Service) publishRefreshGrace(oldHash, userID, newRefreshHash string, sess AuthSession, now time.Time, ownerCh chan struct{}) {
	s.refreshGraceMu.Lock()
	defer s.refreshGraceMu.Unlock()
	if s.refreshGraceWindow > 0 {
		if s.refreshGrace == nil {
			s.refreshGrace = make(map[string]*refreshGraceEntry)
		}
		s.pruneRefreshGraceLocked(now)
		if _, exists := s.refreshGrace[oldHash]; !exists {
			for len(s.refreshGrace) >= maxRefreshGraceEntries {
				s.evictRefreshGraceLocked()
			}
		}
		s.refreshGrace[oldHash] = &refreshGraceEntry{
			session:        sess,
			userID:         userID,
			expiresAt:      now.Add(s.refreshGraceWindow),
			newRefreshHash: newRefreshHash,
		}
	}
	s.finishRefreshGraceLocked(oldHash, ownerCh)
}

// endRefreshGrace releases the in-flight claim without publishing a result.
// It is a no-op when publishRefreshGrace already finished the claim.
func (s *Service) endRefreshGrace(oldHash string, ownerCh chan struct{}) {
	if ownerCh == nil {
		return
	}
	s.refreshGraceMu.Lock()
	defer s.refreshGraceMu.Unlock()
	s.finishRefreshGraceLocked(oldHash, ownerCh)
}

func (s *Service) purgeRefreshGraceForUser(userID string) {
	if userID == "" {
		return
	}
	s.refreshGraceMu.Lock()
	defer s.refreshGraceMu.Unlock()
	for k, e := range s.refreshGrace {
		if e.userID == userID {
			delete(s.refreshGrace, k)
		}
	}
}

// purgeRefreshGraceForToken drops the grace entry keyed by tokenHash (the
// presented token itself) as well as any entry whose rotated result is
// tokenHash, so logging out with the new token cannot be bypassed by replaying
// the old one.
func (s *Service) purgeRefreshGraceForToken(tokenHash string) {
	if tokenHash == "" {
		return
	}
	s.refreshGraceMu.Lock()
	defer s.refreshGraceMu.Unlock()
	delete(s.refreshGrace, tokenHash)
	for k, e := range s.refreshGrace {
		if e.newRefreshHash == tokenHash {
			delete(s.refreshGrace, k)
		}
	}
}
