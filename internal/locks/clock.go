package locks

import "time"

// Clock is the injectable time source used by every lock manager for
// computing TTL deadlines, cache retention windows and diagnostics
// timestamps. The timing wheel itself runs on real wall-clock time; every
// expiry callback re-checks Clock.Now() against the recorded deadline so a
// fake clock can be used to deterministically test long TTL windows (e.g. the
// 10 minute interaction decision cache).
type Clock interface {
	Now() time.Time
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }
