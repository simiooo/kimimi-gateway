package auth

import (
	"sync"
	"time"
)

// DefaultPairCodeTTL is the default lifetime of a pairing code (PLAN §22.6:
// 5 minutes, single use).
const DefaultPairCodeTTL = 5 * time.Minute

type pairEntry struct {
	subjectUserID string
	expiresAt     time.Time
}

// PairCodeManager issues and consumes short-lived single-use pairing codes.
// Only the SHA-256 hex hash of a code is kept in memory; the plaintext code is
// returned once by GeneratePairCode and never persisted.
type PairCodeManager struct {
	mu        sync.Mutex
	codes     map[string]*pairEntry
	now       func() time.Time
	lastSweep time.Time
}

// PairCodeOption configures a PairCodeManager.
type PairCodeOption func(*PairCodeManager)

// WithPairClock injects a clock for tests.
func WithPairClock(fn func() time.Time) PairCodeOption {
	return func(m *PairCodeManager) {
		if fn != nil {
			m.now = fn
		}
	}
}

// NewPairCodeManager creates an empty PairCodeManager.
func NewPairCodeManager(opts ...PairCodeOption) *PairCodeManager {
	m := &PairCodeManager{
		codes: make(map[string]*pairEntry),
		now:   time.Now,
	}
	for _, opt := range opts {
		opt(m)
	}
	m.lastSweep = m.now()
	return m
}

// GeneratePairCode creates a fresh single-use pairing code bound to
// subjectUserID. ttl <= 0 defaults to DefaultPairCodeTTL (5 minutes).
func (m *PairCodeManager) GeneratePairCode(subjectUserID string, ttl time.Duration) string {
	if ttl <= 0 {
		ttl = DefaultPairCodeTTL
	}
	plain, err := GenerateOpaqueToken(16)
	if err != nil {
		return ""
	}
	now := m.now()
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sweepLocked(now)
	m.codes[HashToken(plain)] = &pairEntry{
		subjectUserID: subjectUserID,
		expiresAt:     now.Add(ttl),
	}
	return plain
}

// ConsumePairCode atomically validates and deletes a pairing code. Exactly one
// concurrent caller succeeds for a given code; expired codes return ok=false.
func (m *PairCodeManager) ConsumePairCode(code string) (string, bool) {
	if code == "" {
		return "", false
	}
	now := m.now()
	key := HashToken(code)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sweepLocked(now)
	entry, ok := m.codes[key]
	if !ok {
		return "", false
	}
	delete(m.codes, key)
	if !now.Before(entry.expiresAt) {
		return "", false
	}
	return entry.subjectUserID, true
}

// sweepLocked lazily deletes expired entries.
func (m *PairCodeManager) sweepLocked(now time.Time) {
	if len(m.codes) < limiterMaxEntries && now.Sub(m.lastSweep) < limiterSweepInterval {
		return
	}
	m.lastSweep = now
	for k, entry := range m.codes {
		if !now.Before(entry.expiresAt) {
			delete(m.codes, k)
		}
	}
}
