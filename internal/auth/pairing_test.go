package auth

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(start time.Time) *fakeClock {
	return &fakeClock{now: start}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func (c *fakeClock) Set(t time.Time) {
	c.mu.Lock()
	c.now = t
	c.mu.Unlock()
}

func TestPairCodeSingleUse(t *testing.T) {
	clock := newFakeClock(time.UnixMilli(1_700_000_000_000))
	m := NewPairCodeManager(WithPairClock(clock.Now))
	code := m.GeneratePairCode("user-1", 0)
	require.NotEmpty(t, code)

	subject, ok := m.ConsumePairCode(code)
	require.True(t, ok)
	require.Equal(t, "user-1", subject)

	// Second consumption fails.
	subject, ok = m.ConsumePairCode(code)
	require.False(t, ok)
	require.Empty(t, subject)
}

func TestPairCodeExpires(t *testing.T) {
	clock := newFakeClock(time.UnixMilli(1_700_000_000_000))
	m := NewPairCodeManager(WithPairClock(clock.Now))
	code := m.GeneratePairCode("user-1", 5*time.Minute)
	clock.Advance(5*time.Minute + time.Second)
	_, ok := m.ConsumePairCode(code)
	require.False(t, ok)
}

func TestPairCodeDefaultTTL(t *testing.T) {
	clock := newFakeClock(time.UnixMilli(1_700_000_000_000))
	m := NewPairCodeManager(WithPairClock(clock.Now))
	code := m.GeneratePairCode("user-1", 0)
	clock.Advance(4*time.Minute + 59*time.Second)
	subject, ok := m.ConsumePairCode(code)
	require.True(t, ok)
	require.Equal(t, "user-1", subject)

	code2 := m.GeneratePairCode("user-2", 0)
	clock.Advance(5*time.Minute + time.Second)
	_, ok = m.ConsumePairCode(code2)
	require.False(t, ok)
}

func TestPairCodeUnknownAndEmpty(t *testing.T) {
	m := NewPairCodeManager()
	_, ok := m.ConsumePairCode("")
	require.False(t, ok)
	_, ok = m.ConsumePairCode("does-not-exist")
	require.False(t, ok)
}

func TestPairCodeConcurrentConsumeExactlyOne(t *testing.T) {
	m := NewPairCodeManager()
	code := m.GeneratePairCode("user-42", 5*time.Minute)
	require.NotEmpty(t, code)

	const workers = 50
	start := make(chan struct{})
	var successes atomic.Int32
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			<-start
			if subject, ok := m.ConsumePairCode(code); ok {
				require.Equal(t, "user-42", subject)
				successes.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()
	require.Equal(t, int32(1), successes.Load())
}

func TestPairCodeMultipleCodesIndependent(t *testing.T) {
	m := NewPairCodeManager()
	c1 := m.GeneratePairCode("u1", time.Minute)
	c2 := m.GeneratePairCode("u2", time.Minute)
	require.NotEqual(t, c1, c2)
	s1, ok := m.ConsumePairCode(c1)
	require.True(t, ok)
	require.Equal(t, "u1", s1)
	s2, ok := m.ConsumePairCode(c2)
	require.True(t, ok)
	require.Equal(t, "u2", s2)
}
