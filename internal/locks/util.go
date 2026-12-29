package locks

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"sync"
	"sync/atomic"
)

var tokenCounter atomic.Uint64

func newToken(prefix string) string {
	var b [12]byte
	if _, err := rand.Read(b[:]); err == nil {
		return prefix + "_" + hex.EncodeToString(b[:])
	}
	return prefix + "_" + hex.EncodeToString([]byte{
		byte(tokenCounter.Add(1)),
		byte(tokenCounter.Add(1)),
		byte(tokenCounter.Add(1)),
	})
}

// keyedMutex is a context-aware per-key mutex used to serialize writes to the
// same (sessionID, field) or queue ordering key without blocking unrelated
// keys. Idle entries are garbage collected when their last user leaves.
type keyedMutex struct {
	mu    sync.Mutex
	locks map[string]*keyedLock
}

type keyedLock struct {
	ch   chan struct{}
	refs int
}

func newKeyedMutex() *keyedMutex {
	return &keyedMutex{locks: make(map[string]*keyedLock)}
}

// acquire blocks until the key is free or ctx is cancelled. On success it
// returns an idempotent release function.
func (km *keyedMutex) acquire(ctx context.Context, key string) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	km.mu.Lock()
	l, ok := km.locks[key]
	if !ok {
		l = &keyedLock{ch: make(chan struct{}, 1)}
		l.ch <- struct{}{}
		km.locks[key] = l
	}
	l.refs++
	km.mu.Unlock()

	select {
	case <-l.ch:
		var once sync.Once
		return func() {
			once.Do(func() {
				km.mu.Lock()
				l.ch <- struct{}{}
				l.refs--
				if l.refs == 0 {
					delete(km.locks, key)
				}
				km.mu.Unlock()
			})
		}, nil
	case <-ctx.Done():
		km.mu.Lock()
		l.refs--
		if l.refs == 0 && len(l.ch) == 1 {
			delete(km.locks, key)
		}
		km.mu.Unlock()
		return nil, ctx.Err()
	}
}
