package locks

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// InteractionDecisionStatus enumerates L5 decision outcomes and terminal
// convergence states.
type InteractionDecisionStatus string

const (
	// DecisionApplied: this call really invoked upstreamCall exactly once and
	// upstream succeeded; the decision is cached and broadcast.
	DecisionApplied InteractionDecisionStatus = "applied"
	// DecisionAlreadySame: the interaction was already decided with the same
	// outcome; served idempotently from cache without calling upstream.
	DecisionAlreadySame InteractionDecisionStatus = "already_same"
	// DecisionAlreadyDifferent: the interaction was already decided with a
	// different outcome; returned together with *InteractionAlreadyDecidedError.
	DecisionAlreadyDifferent InteractionDecisionStatus = "already_different"
	// DecisionOutcomeUnknown: upstreamCall failed ambiguously (timeout/network)
	// so the outcome is unknown and must be verified before retrying.
	DecisionOutcomeUnknown InteractionDecisionStatus = "outcome_unknown"
	// InteractionExpired: upstream reported the interaction expired
	// (41001/41002); terminal cached so later requests converge without
	// hammering upstream.
	InteractionExpired InteractionDecisionStatus = "interaction_expired"
	// AlreadyEndedUpstream: upstream reported 40902 (already decided/ended).
	AlreadyEndedUpstream InteractionDecisionStatus = "already_ended_upstream"
)

// InteractionUpstreamResult is returned by upstreamCall on success, or may
// carry a deterministic UpstreamCode instead of an error.
type InteractionUpstreamResult struct {
	Outcome      string
	UpstreamCode int
	Msg          string
}

// InteractionVerifyFn checks the authoritative upstream state after an
// ambiguous decision attempt (docs/PLAN.md §21.2(D) red line: never blindly
// replay an approval). Returning alreadyDecided=false, nil authorizes a retry.
type InteractionVerifyFn func(ctx context.Context) (alreadyDecided bool, outcome string, err error)

// InteractionDecisionResult describes the resulting state of DecideInteraction
// / GetInteractionDecision.
type InteractionDecisionResult struct {
	Status          InteractionDecisionStatus
	InteractionID   string
	SessionID       string
	Outcome         string
	DecidedByUserID string
	DecidedByName   string
	DecidedAtMs     int64
	UpstreamCode    int
	Msg             string
}

// InteractionStats summarizes L5 activity (useful for diagnostics and
// deterministic concurrency tests).
type InteractionStats struct {
	CachedEntries    int
	InFlight         int
	Waiters          int
	UpstreamCalls    uint64
	Applied          uint64
	AlreadySame      uint64
	AlreadyDifferent uint64
	OutcomeUnknown   uint64
	Expired          uint64
	EndedUpstream    uint64
	Broadcasts       uint64
}

type interactionStatus int

const (
	intDecided interactionStatus = iota + 1
	intExpired
	intEnded
	intUncertain
)

type interactionEntry struct {
	interactionID string
	sessionID     string

	status          interactionStatus
	outcome         string
	decidedByUserID string
	decidedByName   string
	decidedAtMs     int64
	upstreamCode    int
	upstreamMsg     string
	expiresAtMs     int64
	gen             uint64

	inflight bool
	done     chan struct{}

	lastAttemptOutcome string
	lastAttemptByID    string
	lastAttemptByName  string
	lastAttemptAtMs    int64
}

// InteractionManager implements L5: atomic single-flight consumption of
// approval/question interactions with a 10 minute terminal decision cache.
type InteractionManager struct {
	eng *engine

	mu      sync.Mutex
	entries map[string]*interactionEntry

	upstreamCalls    uint64
	applied          uint64
	alreadySame      uint64
	alreadyDifferent uint64
	outcomeUnknown   uint64
	expiredCount     uint64
	endedCount       uint64
	broadcasts       uint64
	waiters          int

	verifyMu sync.RWMutex
	verifyFn InteractionVerifyFn
}

// NewInteractionManager constructs a standalone L5 manager. Call Close on
// shutdown.
func NewInteractionManager(cfg ...Option) *InteractionManager {
	return newInteractionManagerWithEngine(newEngine(defaultOptions(cfg)))
}

func newInteractionManagerWithEngine(eng *engine) *InteractionManager {
	return &InteractionManager{
		eng:     eng,
		entries: make(map[string]*interactionEntry),
	}
}

// Close stops the backing engine (standalone managers only).
func (im *InteractionManager) Close() { im.eng.close() }

// SetVerifyFn injects the upstream result verification callback used after
// ambiguous (timeout/network) decision attempts.
func (im *InteractionManager) SetVerifyFn(fn InteractionVerifyFn) {
	im.verifyMu.Lock()
	im.verifyFn = fn
	im.verifyMu.Unlock()
}

func (im *InteractionManager) getVerifyFn() InteractionVerifyFn {
	im.verifyMu.RLock()
	defer im.verifyMu.RUnlock()
	return im.verifyFn
}

// DecideInteraction atomically consumes an approval/question decision.
//
// Return convention (consistent with L1/L3): conflicts are returned as
// structured errors whose GatewayCode/HTTPStatus implement CodedError:
//   - already decided with different outcome -> *InteractionAlreadyDecidedError (409/42006)
//   - ambiguous prior attempt awaiting verification -> *InteractionPendingVerificationError (409/42006)
//   - upstream terminal 40902/41001/41002 -> result Status + *UpstreamError (cached, no repeat calls)
//
// Exactly one caller per interaction executes upstreamCall; concurrent callers
// wait on the in-flight filler. Ambiguous failures are never cached as
// success: they are recorded as OutcomeUnknown and require VerifyFn to
// confirm the upstream did not process the request before any retry.
func (im *InteractionManager) DecideInteraction(ctx context.Context, sessionID, interactionID, outcome, decidedByUserID, decidedByName string, upstreamCall func(ctx context.Context) (InteractionUpstreamResult, error)) (InteractionDecisionResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if im.eng.isClosed() {
		return InteractionDecisionResult{}, ErrManagerClosed
	}
	if sessionID == "" || interactionID == "" || outcome == "" {
		return InteractionDecisionResult{}, fmt.Errorf("%w: sessionID, interactionID and outcome are required", ErrInvalidRequest)
	}
	if upstreamCall == nil {
		return InteractionDecisionResult{}, fmt.Errorf("%w: upstreamCall is required", ErrInvalidRequest)
	}

	for {
		if err := ctx.Err(); err != nil {
			return InteractionDecisionResult{
				Status: DecisionOutcomeUnknown, InteractionID: interactionID,
				SessionID: sessionID, Outcome: outcome,
			}, err
		}

		im.mu.Lock()
		nowMs := im.eng.nowMs()
		e := im.entries[interactionID]
		if e != nil && isTerminalStatus(e.status) && e.expiresAtMs <= nowMs {
			delete(im.entries, interactionID)
			e = nil
		}
		if e != nil && e.inflight {
			done := e.done
			im.waiters++
			im.mu.Unlock()
			select {
			case <-done:
				im.mu.Lock()
				im.waiters--
				im.mu.Unlock()
				continue
			case <-ctx.Done():
				im.mu.Lock()
				im.waiters--
				im.mu.Unlock()
				return InteractionDecisionResult{
					Status: DecisionOutcomeUnknown, InteractionID: interactionID,
					SessionID: sessionID, Outcome: outcome,
				}, ctx.Err()
			}
		}
		if e != nil {
			switch e.status {
			case intDecided:
				if e.outcome == outcome {
					im.alreadySame++
					res := resultFromEntry(e, DecisionAlreadySame)
					im.mu.Unlock()
					return res, nil
				}
				im.alreadyDifferent++
				res := resultFromEntry(e, DecisionAlreadyDifferent)
				err := alreadyDecidedError(e)
				im.mu.Unlock()
				return res, err

			case intExpired, intEnded:
				st := InteractionExpired
				if e.status == intEnded {
					st = AlreadyEndedUpstream
					im.endedCount++
				} else {
					im.expiredCount++
				}
				res := resultFromEntry(e, st)
				res.UpstreamCode = e.upstreamCode
				res.Msg = e.upstreamMsg
				err := &UpstreamError{Code: e.upstreamCode, Msg: e.upstreamMsg}
				im.mu.Unlock()
				return res, err

			case intUncertain:
				verifyFn := im.getVerifyFn()
				if verifyFn == nil {
					if e.lastAttemptOutcome == outcome {
						im.outcomeUnknown++
						res := InteractionDecisionResult{
							Status: DecisionOutcomeUnknown, InteractionID: interactionID,
							SessionID: sessionID, Outcome: outcome,
						}
						im.mu.Unlock()
						return res, ErrInteractionOutcomeUnknown
					}
					res := InteractionDecisionResult{
						Status: DecisionOutcomeUnknown, InteractionID: interactionID,
						SessionID: sessionID, Outcome: outcome,
					}
					perr := pendingVerificationError(e, outcome)
					im.mu.Unlock()
					return res, perr
				}
				// Single-flight the verification itself.
				e.inflight = true
				e.done = make(chan struct{})
				done := e.done
				lastOutcome := e.lastAttemptOutcome
				lastByID := e.lastAttemptByID
				lastByName := e.lastAttemptByName
				lastAtMs := e.lastAttemptAtMs
				im.mu.Unlock()

				verified, verifiedOutcome, verifyErr := verifyFn(ctx)

				im.mu.Lock()
				nowMs = im.eng.nowMs()
				if im.entries[interactionID] != e {
					if e.done == done {
						e.inflight = false
						close(e.done)
						e.done = nil
					}
					im.mu.Unlock()
					continue
				}
				if verifyErr != nil {
					e.inflight = false
					if e.done == done {
						close(e.done)
						e.done = nil
					}
					if lastOutcome == outcome {
						im.outcomeUnknown++
						res := InteractionDecisionResult{
							Status: DecisionOutcomeUnknown, InteractionID: interactionID,
							SessionID: sessionID, Outcome: outcome,
						}
						im.mu.Unlock()
						return res, fmt.Errorf("%w: verify failed: %v", ErrInteractionOutcomeUnknown, verifyErr)
					}
					res := InteractionDecisionResult{
						Status: DecisionOutcomeUnknown, InteractionID: interactionID,
						SessionID: sessionID, Outcome: outcome,
					}
					e.lastAttemptOutcome = lastOutcome
					perr := pendingVerificationError(e, outcome)
					im.mu.Unlock()
					return res, perr
				}
				if verified {
					if verifiedOutcome == "" {
						verifiedOutcome = lastOutcome
					}
					e.status = intDecided
					e.outcome = verifiedOutcome
					e.decidedByUserID = lastByID
					e.decidedByName = lastByName
					if lastAtMs != 0 {
						e.decidedAtMs = lastAtMs
					} else {
						e.decidedAtMs = nowMs
					}
					e.expiresAtMs = nowMs + DefaultInteractionCacheTTL.Milliseconds()
					e.upstreamCode = 0
					e.upstreamMsg = ""
					e.gen++
					gen := e.gen
					e.inflight = false
					if e.done == done {
						close(e.done)
						e.done = nil
					}
					entryCopy := *e
					var res InteractionDecisionResult
					var err error
					if verifiedOutcome == outcome {
						im.applied++ // verified applied decision
						res = resultFromEntry(&entryCopy, DecisionAlreadySame)
					} else {
						im.alreadyDifferent++
						res = resultFromEntry(&entryCopy, DecisionAlreadyDifferent)
						err = alreadyDecidedError(&entryCopy)
					}
					im.mu.Unlock()
					im.scheduleEntryExpiry(interactionID, e, gen)
					im.broadcastDecision(entryCopy.sessionID, entryCopy.interactionID, entryCopy.outcome, entryCopy.decidedByUserID, entryCopy.decidedByName, entryCopy.decidedAtMs)
					return res, err
				}
				// Verify confirmed the upstream did not process: clear the
				// uncertain state and allow a fresh attempt (any outcome).
				delete(im.entries, interactionID)
				e.inflight = false
				if e.done == done {
					close(e.done)
					e.done = nil
				}
				im.mu.Unlock()
				continue
			}
		}

		// Fresh attempt: register in-flight placeholder.
		fresh := &interactionEntry{
			interactionID: interactionID,
			sessionID:     sessionID,
			inflight:      true,
			done:          make(chan struct{}),
		}
		im.entries[interactionID] = fresh
		done := fresh.done
		im.upstreamCalls++
		im.mu.Unlock()

		upRes, upErr := upstreamCall(ctx)

		im.mu.Lock()
		nowMs = im.eng.nowMs()
		terminalCode := 0
		terminalMsg := ""
		if upErr != nil {
			var ue *UpstreamError
			if errors.As(upErr, &ue) && isTerminalInteractionCode(ue.Code) {
				terminalCode = ue.Code
				terminalMsg = ue.Msg
			}
		} else if isTerminalInteractionCode(upRes.UpstreamCode) {
			terminalCode = upRes.UpstreamCode
			terminalMsg = upRes.Msg
		}
		current := im.entries[interactionID] == fresh

		if terminalCode != 0 {
			status := intExpired
			resStatus := InteractionExpired
			if terminalCode == UpstreamCodeAlreadyDecided {
				status = intEnded
				resStatus = AlreadyEndedUpstream
			}
			if current {
				fresh.status = status
				fresh.upstreamCode = terminalCode
				fresh.upstreamMsg = terminalMsg
				fresh.expiresAtMs = nowMs + DefaultInteractionCacheTTL.Milliseconds()
				fresh.gen++
				gen := fresh.gen
				fresh.inflight = false
				if fresh.done == done {
					close(fresh.done)
					fresh.done = nil
				}
				if status == intEnded {
					im.endedCount++
				} else {
					im.expiredCount++
				}
				im.mu.Unlock()
				im.scheduleEntryExpiry(interactionID, fresh, gen)
				return InteractionDecisionResult{
					Status: resStatus, InteractionID: interactionID, SessionID: sessionID,
					Outcome: outcome, UpstreamCode: terminalCode, Msg: terminalMsg,
				}, &UpstreamError{Code: terminalCode, Msg: terminalMsg}
			}
			if fresh.done == done {
				fresh.inflight = false
				close(fresh.done)
				fresh.done = nil
			}
			im.mu.Unlock()
			return InteractionDecisionResult{
				Status: resStatus, InteractionID: interactionID, SessionID: sessionID,
				Outcome: outcome, UpstreamCode: terminalCode, Msg: terminalMsg,
			}, &UpstreamError{Code: terminalCode, Msg: terminalMsg}
		}

		if upErr != nil || upRes.UpstreamCode != 0 {
			retErr := upErr
			if retErr == nil {
				retErr = &UpstreamError{Code: upRes.UpstreamCode, Msg: upRes.Msg}
			}
			if current {
				fresh.status = intUncertain
				fresh.lastAttemptOutcome = outcome
				fresh.lastAttemptByID = decidedByUserID
				fresh.lastAttemptByName = decidedByName
				fresh.lastAttemptAtMs = nowMs
				fresh.inflight = false
				if fresh.done == done {
					close(fresh.done)
					fresh.done = nil
				}
				im.outcomeUnknown++
				im.mu.Unlock()
				return InteractionDecisionResult{
					Status: DecisionOutcomeUnknown, InteractionID: interactionID,
					SessionID: sessionID, Outcome: outcome,
				}, retErr
			}
			if fresh.done == done {
				fresh.inflight = false
				close(fresh.done)
				fresh.done = nil
			}
			im.mu.Unlock()
			return InteractionDecisionResult{
				Status: DecisionOutcomeUnknown, InteractionID: interactionID,
				SessionID: sessionID, Outcome: outcome,
			}, retErr
		}

		// Success.
		finalOutcome := outcome
		if upRes.Outcome != "" {
			finalOutcome = upRes.Outcome
		}
		if current {
			fresh.status = intDecided
			fresh.outcome = finalOutcome
			fresh.decidedByUserID = decidedByUserID
			fresh.decidedByName = decidedByName
			fresh.decidedAtMs = nowMs
			fresh.expiresAtMs = nowMs + DefaultInteractionCacheTTL.Milliseconds()
			fresh.gen++
			gen := fresh.gen
			fresh.inflight = false
			if fresh.done == done {
				close(fresh.done)
				fresh.done = nil
			}
			im.applied++
			entryCopy := *fresh
			res := resultFromEntry(&entryCopy, DecisionApplied)
			im.mu.Unlock()
			im.scheduleEntryExpiry(interactionID, fresh, gen)
			im.broadcastDecision(entryCopy.sessionID, entryCopy.interactionID, entryCopy.outcome, entryCopy.decidedByUserID, entryCopy.decidedByName, entryCopy.decidedAtMs)
			return res, nil
		}
		if fresh.done == done {
			fresh.inflight = false
			close(fresh.done)
			fresh.done = nil
		}
		im.applied++
		res := InteractionDecisionResult{
			Status: DecisionApplied, InteractionID: interactionID, SessionID: sessionID,
			Outcome: finalOutcome, DecidedByUserID: decidedByUserID,
			DecidedByName: decidedByName, DecidedAtMs: nowMs,
		}
		im.mu.Unlock()
		im.broadcastDecision(sessionID, interactionID, finalOutcome, decidedByUserID, decidedByName, nowMs)
		return res, nil
	}
}

func isTerminalStatus(s interactionStatus) bool {
	return s == intDecided || s == intExpired || s == intEnded
}

func resultFromEntry(e *interactionEntry, status InteractionDecisionStatus) InteractionDecisionResult {
	return InteractionDecisionResult{
		Status: status, InteractionID: e.interactionID, SessionID: e.sessionID,
		Outcome: e.outcome, DecidedByUserID: e.decidedByUserID, DecidedByName: e.decidedByName,
		DecidedAtMs: e.decidedAtMs,
	}
}

func alreadyDecidedError(e *interactionEntry) *InteractionAlreadyDecidedError {
	return &InteractionAlreadyDecidedError{
		InteractionID: e.interactionID, ExistingOutcome: e.outcome,
		DecidedByUserID: e.decidedByUserID, DecidedByName: e.decidedByName,
		DecidedAtMs: e.decidedAtMs,
	}
}

func pendingVerificationError(e *interactionEntry, requestedOutcome string) *InteractionPendingVerificationError {
	return &InteractionPendingVerificationError{
		InteractionID: e.interactionID, RequestedOutcome: requestedOutcome,
		LastAttemptOutcome: e.lastAttemptOutcome, LastAttemptByID: e.lastAttemptByID,
		LastAttemptByName: e.lastAttemptByName, LastAttemptAtMs: e.lastAttemptAtMs,
	}
}

func (im *InteractionManager) broadcastDecision(sessionID, interactionID, outcome, byID, byName string, decidedAtMs int64) {
	im.eng.emit(Event{
		Type: EventInteractionDecided, SessionID: sessionID, InteractionID: interactionID,
		Outcome: outcome, DecidedByUserID: byID, DecidedByName: byName,
	})
	im.eng.notifyInteractionDecided(sessionID, interactionID, outcome, byID)
	im.mu.Lock()
	im.broadcasts++
	im.mu.Unlock()
}

func (im *InteractionManager) scheduleEntryExpiry(interactionID string, e *interactionEntry, gen uint64) {
	im.eng.schedule(DefaultInteractionCacheTTL, func() {
		im.expireEntryCache(interactionID, e, gen)
	})
}

func (im *InteractionManager) expireEntryCache(interactionID string, e *interactionEntry, gen uint64) {
	im.mu.Lock()
	cur := im.entries[interactionID]
	if cur != e || cur.gen != gen || !isTerminalStatus(cur.status) {
		im.mu.Unlock()
		return
	}
	nowMs := im.eng.nowMs()
	if nowMs < cur.expiresAtMs {
		remaining := time.Duration(cur.expiresAtMs-nowMs) * time.Millisecond
		im.mu.Unlock()
		im.eng.schedule(remaining, func() { im.expireEntryCache(interactionID, e, gen) })
		return
	}
	delete(im.entries, interactionID)
	im.mu.Unlock()
}

// GetInteractionDecision returns the cached terminal decision (decided,
// expired or ended upstream) for interactionID. Entries older than the
// 10 minute retention window are lazily evicted.
func (im *InteractionManager) GetInteractionDecision(interactionID string) (InteractionDecisionResult, bool) {
	im.mu.Lock()
	defer im.mu.Unlock()
	e := im.entries[interactionID]
	if e == nil || !isTerminalStatus(e.status) {
		return InteractionDecisionResult{}, false
	}
	if e.expiresAtMs <= im.eng.nowMs() {
		delete(im.entries, interactionID)
		return InteractionDecisionResult{}, false
	}
	switch e.status {
	case intDecided:
		return resultFromEntry(e, DecisionApplied), true
	case intEnded:
		res := resultFromEntry(e, AlreadyEndedUpstream)
		res.UpstreamCode = e.upstreamCode
		res.Msg = e.upstreamMsg
		return res, true
	default:
		res := resultFromEntry(e, InteractionExpired)
		res.UpstreamCode = e.upstreamCode
		res.Msg = e.upstreamMsg
		return res, true
	}
}

// ForgetForSession removes every cached/uncertain interaction entry belonging
// to sessionID (called when a session is deleted). In-flight fillers still
// complete for their waiting callers and close their wait channel, but they
// will not write back into the cache.
func (im *InteractionManager) ForgetForSession(sessionID string) {
	im.mu.Lock()
	for id, e := range im.entries {
		if e.sessionID == sessionID {
			delete(im.entries, id)
		}
	}
	im.mu.Unlock()
}

// Stats returns a diagnostic snapshot of L5 counters.
func (im *InteractionManager) Stats() InteractionStats {
	im.mu.Lock()
	defer im.mu.Unlock()
	var inflight int
	for _, e := range im.entries {
		if e.inflight {
			inflight++
		}
	}
	return InteractionStats{
		CachedEntries: len(im.entries), InFlight: inflight, Waiters: im.waiters,
		UpstreamCalls: im.upstreamCalls, Applied: im.applied,
		AlreadySame: im.alreadySame, AlreadyDifferent: im.alreadyDifferent,
		OutcomeUnknown: im.outcomeUnknown, Expired: im.expiredCount,
		EndedUpstream: im.endedCount, Broadcasts: im.broadcasts,
	}
}
