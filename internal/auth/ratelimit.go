package auth

import (
	"math/rand/v2"
	"strings"
	"sync"
	"time"
)

const (
	defaultMaxLoginFailures = 5
	limiterIdleTTL          = 2 * time.Hour
	limiterSweepInterval    = time.Minute
	limiterMaxEntries       = 4096
)

// defaultLoginCooldowns is the progressive per-username cooldown schedule
// applied once failures reach maxFailures: 5s, 15s, 60s, 300s (capped).
var defaultLoginCooldowns = []time.Duration{
	5 * time.Second,
	15 * time.Second,
	60 * time.Second,
	300 * time.Second,
}

// loginBucket tracks consecutive failures for one normalized username.
type loginBucket struct {
	failures     int
	blockedUntil time.Time
	lastFailure  time.Time
}

// loginLimiter implements per-username progressive backoff for login
// (PLAN §4.4(A)). It is deliberately keyed by username, never by client IP:
// under shared NAT (office/home WiFi) one user's bad password must not lock
// out everyone else behind the same egress IP.
type loginLimiter struct {
	mu          sync.Mutex
	entries     map[string]*loginBucket
	now         func() time.Time
	maxFailures int
	cooldowns   []time.Duration
	lastSweep   time.Time
	// jitter returns an additive random delay in [0, d/5]; injectable for tests.
	jitter func(d time.Duration) time.Duration
}

func newLoginLimiter(now func() time.Time, maxFailures int, cooldowns []time.Duration) *loginLimiter {
	if now == nil {
		now = time.Now
	}
	if maxFailures <= 0 {
		maxFailures = defaultMaxLoginFailures
	}
	if len(cooldowns) == 0 {
		cooldowns = defaultLoginCooldowns
	}
	l := &loginLimiter{
		entries:     make(map[string]*loginBucket),
		now:         now,
		maxFailures: maxFailures,
		cooldowns:   append([]time.Duration(nil), cooldowns...),
		jitter: func(d time.Duration) time.Duration {
			if d <= 0 {
				return 0
			}
			return time.Duration(rand.Int64N(int64(d/5) + 1))
		},
	}
	l.lastSweep = now()
	return l
}

func limiterKey(username string) string {
	return strings.ToLower(strings.TrimSpace(username))
}

// check reports whether key is currently blocked and for how long.
func (l *loginLimiter) check(key string) (time.Duration, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	l.sweepLocked(now)
	b, ok := l.entries[key]
	if !ok {
		return 0, false
	}
	if now.Before(b.blockedUntil) {
		return b.blockedUntil.Sub(now), true
	}
	return 0, false
}

// recordFailure increments the failure counter and, once the threshold is
// reached, sets a progressive cooldown with a small jitter.
func (l *loginLimiter) recordFailure(key string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	l.sweepLocked(now)
	b, ok := l.entries[key]
	if !ok {
		b = &loginBucket{}
		l.entries[key] = b
	}
	b.failures++
	b.lastFailure = now
	if b.failures >= l.maxFailures {
		idx := b.failures - l.maxFailures
		if idx >= len(l.cooldowns) {
			idx = len(l.cooldowns) - 1
		}
		cooldown := l.cooldowns[idx]
		b.blockedUntil = now.Add(cooldown + l.jitter(cooldown))
	}
}

// reset clears the failure bucket after a successful login.
func (l *loginLimiter) reset(key string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.entries, key)
}

// sweepLocked lazily removes idle buckets so the map cannot grow without
// bound under username enumeration attacks.
func (l *loginLimiter) sweepLocked(now time.Time) {
	if len(l.entries) < limiterMaxEntries && now.Sub(l.lastSweep) < limiterSweepInterval {
		return
	}
	l.lastSweep = now
	for k, b := range l.entries {
		if !b.lastFailure.IsZero() && now.Sub(b.lastFailure) > limiterIdleTTL && !now.Before(b.blockedUntil) {
			delete(l.entries, k)
		}
	}
}
