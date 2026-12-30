package delivery

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/oklog/ulid/v2"
	"github.com/simiooo/kimimi-gateway/internal/jobs"
	"github.com/simiooo/kimimi-gateway/internal/store"
	"github.com/uptrace/bun"
)

// Default orchestrator settings (docs/PLAN.md §6.3, §17.4(B), §21.2(C)).
const (
	DefaultMaxAttempts      = 5
	DefaultIntentTTLMs      = int64(30 * 60 * 1000)
	DefaultReconcileTimeout = 3 * time.Second
	DefaultRequestTimeout   = 30 * time.Second
	DefaultMaxBodyRebuilds  = 2
	MaxErrorMessageRunes    = 512
)

// Config tunes Orchestrator behavior. Zero values fall back to defaults.
type Config struct {
	MaxAttempts        int
	IntentTTLDefaultMs int64
	ReconcileTimeout   time.Duration
	RequestTimeout     time.Duration
	NowMs              func() int64
	Logger             *slog.Logger
	MaxBodyRebuilds    int
}

func (c Config) withDefaults() Config {
	if c.MaxAttempts <= 0 {
		c.MaxAttempts = DefaultMaxAttempts
	}
	if c.IntentTTLDefaultMs <= 0 {
		c.IntentTTLDefaultMs = DefaultIntentTTLMs
	}
	if c.ReconcileTimeout <= 0 {
		c.ReconcileTimeout = DefaultReconcileTimeout
	}
	if c.RequestTimeout <= 0 {
		c.RequestTimeout = DefaultRequestTimeout
	}
	if c.NowMs == nil {
		c.NowMs = func() int64 { return time.Now().UnixMilli() }
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	if c.MaxBodyRebuilds <= 0 {
		c.MaxBodyRebuilds = DefaultMaxBodyRebuilds
	}
	return c
}

// Orchestrator implements jobs.PromptDeliverer. It coordinates the three
// cooperative cancellation checkpoints, outbox CAS transitions, fixed-body
// retries, pre-retry reconciliation, 41003 attachment rebuilds and at-most-once
// draft compensation.
type Orchestrator struct {
	db          *bun.DB
	upstream    UpstreamPutter
	refresher   AttachmentRefresher
	reuploader  AttachmentReuploader
	compensator DraftCompensator
	publisher   DeliveryEventPublisher
	newID       func() string
	cfg         Config
	logger      *slog.Logger
}

// Option configures optional Orchestrator collaborators.
type Option func(*Orchestrator)

func WithAttachmentRefresher(r AttachmentRefresher) Option {
	return func(o *Orchestrator) { o.refresher = r }
}

func WithAttachmentReuploader(r AttachmentReuploader) Option {
	return func(o *Orchestrator) { o.reuploader = r }
}

func WithDraftCompensator(c DraftCompensator) Option {
	return func(o *Orchestrator) { o.compensator = c }
}

func WithEventPublisher(p DeliveryEventPublisher) Option {
	return func(o *Orchestrator) { o.publisher = p }
}

func WithIDGenerator(fn func() string) Option {
	return func(o *Orchestrator) {
		if fn != nil {
			o.newID = fn
		}
	}
}

// NewOrchestrator builds a prompt delivery orchestrator over the shared Bun DB.
// upstream is required for DeliverPrompt; pending-only RequestCancel works
// without it.
func NewOrchestrator(db *bun.DB, upstream UpstreamPutter, cfg Config, opts ...Option) *Orchestrator {
	normalized := cfg.withDefaults()
	o := &Orchestrator{
		db:       db,
		upstream: upstream,
		cfg:      normalized,
		logger:   normalized.Logger,
		newID:    func() string { return ulid.Make().String() },
	}
	for _, opt := range opts {
		if opt != nil {
			opt(o)
		}
	}
	return o
}

func (o *Orchestrator) reconcileTimeout() time.Duration { return o.cfg.ReconcileTimeout }
func (o *Orchestrator) requestTimeout() time.Duration   { return o.cfg.RequestTimeout }

var _ jobs.PromptDeliverer = (*Orchestrator)(nil)

// DeliverPrompt implements jobs.PromptDeliverer. Terminal outbox transitions
// and draft compensation are performed here with CAS claims; jobs.Worker's
// terminal state write is idempotent for already-terminal rows and only
// advances the lane.
func (o *Orchestrator) DeliverPrompt(ctx context.Context, promptID string) (jobs.PromptDeliverResult, error) {
	if o == nil || o.db == nil {
		return jobs.PromptDeliverResult{}, errors.New("delivery: orchestrator is not configured")
	}
	if o.upstream == nil {
		return jobs.PromptDeliverResult{}, errors.New("delivery: upstream putter is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	row, err := store.GetOutbox(ctx, o.db, promptID)
	if err != nil {
		if errors.Is(err, store.ErrOutboxNotFound) {
			o.logger.WarnContext(ctx, "delivery: outbox prompt not found", "prompt_id", promptID)
			return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeWithdrawn}, nil
		}
		return jobs.PromptDeliverResult{}, err
	}

	// Checkpoint 1: terminal states never touch upstream.
	if outcome, terminal := terminalOutcome(row.DeliveryState); terminal {
		return jobs.PromptDeliverResult{Outcome: outcome}, nil
	}
	if row.DeliveryState == store.OutboxStateWithdrawRequested {
		cres, err := o.convergeWithdrawRequested(ctx, row, true)
		if err != nil {
			return jobs.PromptDeliverResult{}, err
		}
		return jobs.PromptDeliverResult{Outcome: cres.Outcome}, nil
	}

	// TTL precheck (type 1 semantic expiry).
	nowMs := o.cfg.NowMs()
	if o.isExpired(row, nowMs) {
		res, err := o.settleExpired(ctx, row, []string{store.OutboxStatePending, store.OutboxStateDispatching}, row.AttemptCount)
		if err != nil {
			return jobs.PromptDeliverResult{}, err
		}
		return res, nil
	}

	// Pre-retry reconciliation for unknown previous outcomes (§22.17(D)).
	if row.AttemptCount >= 1 {
		found, location, _, rerr := o.reconcileUpstream(ctx, row)
		if rerr != nil {
			o.logger.WarnContext(ctx, "delivery: pre-retry reconcile failed", "prompt_id", promptID, "error", rerr)
			return o.handleReconcileError(ctx, row, rerr)
		}
		if found {
			return o.settleReconciledFound(ctx, row, location)
		}
	}

	// Checkpoint 2: atomically claim the attempt and move to dispatching.
	nowMs = o.cfg.NowMs()
	attempt, state, moved, err := o.enterDispatching(ctx, promptID, nowMs)
	if err != nil {
		if errors.Is(err, store.ErrOutboxNotFound) {
			o.logger.WarnContext(ctx, "delivery: outbox prompt disappeared during checkpoint 2", "prompt_id", promptID)
			return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeWithdrawn}, nil
		}
		return jobs.PromptDeliverResult{}, err
	}
	if !moved {
		return o.handleNotMoved(ctx, promptID, attempt, state)
	}

	fresh, err := store.GetOutbox(ctx, o.db, promptID)
	if err != nil {
		if errors.Is(err, store.ErrOutboxNotFound) {
			return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeWithdrawn}, nil
		}
		return jobs.PromptDeliverResult{}, err
	}
	if fresh.DeliveryState == store.OutboxStateWithdrawRequested {
		cres, err := o.convergeWithdrawRequested(ctx, fresh, true)
		if err != nil {
			return jobs.PromptDeliverResult{}, err
		}
		return jobs.PromptDeliverResult{Outcome: cres.Outcome}, nil
	}
	if outcome, terminal := terminalOutcome(fresh.DeliveryState); terminal {
		return jobs.PromptDeliverResult{Outcome: outcome}, nil
	}
	if int(fresh.AttemptCount) > o.cfg.MaxAttempts {
		return o.settleFailed(ctx, fresh, 0,
			fmt.Sprintf("max delivery attempts (%d) exhausted", o.cfg.MaxAttempts), fresh.AttemptCount)
	}

	bodyBytes := []byte(fresh.BodyJSON)
	// Pre-flight attachment file_id refresh is only allowed before the very
	// first PUT.
	if fresh.AttemptCount == 1 && o.refresher != nil {
		rctx, cancel := context.WithTimeout(ctx, o.cfg.RequestTimeout)
		newBody, changed, rerr := o.refresher.RefreshPromptFileIDs(rctx, bodyBytes)
		cancel()
		if rerr != nil {
			return o.handleNoPutRetryable(ctx, fresh,
				"attachment preflight refresh failed: "+rerr.Error(), fresh.AttemptCount)
		}
		if changed && len(newBody) > 0 && !bytes.Equal(newBody, bodyBytes) {
			updated, uerr := o.updateBodyAndBumpRev(ctx, promptID, fresh.BodyRev, newBody, o.cfg.NowMs())
			if uerr != nil {
				return jobs.PromptDeliverResult{}, uerr
			}
			if updated {
				bodyBytes = newBody
				fresh.BodyJSON = string(newBody)
				fresh.BodyRev++
			} else {
				latest, lerr := store.GetOutbox(ctx, o.db, promptID)
				if lerr != nil {
					if errors.Is(lerr, store.ErrOutboxNotFound) {
						return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeWithdrawn}, nil
					}
					return jobs.PromptDeliverResult{}, lerr
				}
				if outcome, terminal := terminalOutcome(latest.DeliveryState); terminal {
					return jobs.PromptDeliverResult{Outcome: outcome}, nil
				}
				if latest.DeliveryState == store.OutboxStateWithdrawRequested {
					cres, cerr := o.convergeWithdrawRequested(ctx, latest, false)
					if cerr != nil {
						return jobs.PromptDeliverResult{}, cerr
					}
					return jobs.PromptDeliverResult{Outcome: cres.Outcome}, nil
				}
				bodyBytes = []byte(latest.BodyJSON)
			}
		}
	}

	// Execute the upstream PUT with verbatim fixed body bytes.
	putCtx, cancel := context.WithTimeout(ctx, o.cfg.RequestTimeout)
	res, putErr := o.upstream.PutPrompt(putCtx, fresh.SessionID, fresh.UpstreamPromptID, bodyBytes)
	cancel()
	decision := classifyPutResult(res, putErr)

	cur, err := store.GetOutbox(ctx, o.db, promptID)
	if err != nil {
		if errors.Is(err, store.ErrOutboxNotFound) {
			return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeWithdrawn}, nil
		}
		return jobs.PromptDeliverResult{}, err
	}
	attemptNow := cur.AttemptCount
	switch decision.kind {
	case putKindSuccess:
		return o.handlePutSuccess(ctx, cur, decision, attemptNow)
	case putKindAbortedFalse:
		return o.handlePutAbortedFalse(ctx, cur, decision, attemptNow)
	case putKindFileExpired:
		return o.handlePutFileExpired(ctx, cur, decision, attemptNow, bodyBytes)
	case putKindPermanent:
		return o.handlePutPermanent(ctx, cur, decision, attemptNow)
	default:
		return o.handlePutRetryable(ctx, cur, decision, attemptNow)
	}
}

func (o *Orchestrator) handleReconcileError(ctx context.Context, row *store.OutboxPrompt, rerr error) (jobs.PromptDeliverResult, error) {
	attempt, _, moved, err := o.bumpAttempt(ctx, row.PromptID, o.cfg.NowMs())
	if err != nil {
		if errors.Is(err, store.ErrOutboxNotFound) {
			return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeWithdrawn}, nil
		}
		return jobs.PromptDeliverResult{}, err
	}
	if !moved {
		return o.handleNotMoved(ctx, row.PromptID, attempt, "")
	}
	latest, err := store.GetOutbox(ctx, o.db, row.PromptID)
	if err != nil {
		if errors.Is(err, store.ErrOutboxNotFound) {
			return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeWithdrawn}, nil
		}
		return jobs.PromptDeliverResult{}, err
	}
	if outcome, terminal := terminalOutcome(latest.DeliveryState); terminal {
		return jobs.PromptDeliverResult{Outcome: outcome}, nil
	}
	if latest.DeliveryState == store.OutboxStateWithdrawRequested {
		cres, cerr := o.convergeWithdrawRequested(ctx, latest, false)
		if cerr != nil {
			return jobs.PromptDeliverResult{}, cerr
		}
		return jobs.PromptDeliverResult{Outcome: cres.Outcome}, nil
	}
	msg := "pre-retry reconcile failed: " + rerr.Error()
	if int(latest.AttemptCount) >= o.cfg.MaxAttempts {
		return o.settleFailed(ctx, latest, 0, msg, latest.AttemptCount)
	}
	o.publish(ctx, o.makeEvent(latest, EventStateRetrying, "", latest.AttemptCount, 0, msg))
	return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeRetry}, nil
}

func (o *Orchestrator) settleReconciledFound(ctx context.Context, row *store.OutboxPrompt, location string) (jobs.PromptDeliverResult, error) {
	latest, err := store.GetOutbox(ctx, o.db, row.PromptID)
	if err != nil {
		if errors.Is(err, store.ErrOutboxNotFound) {
			return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeSubmitted}, nil
		}
		return jobs.PromptDeliverResult{}, err
	}
	if outcome, terminal := terminalOutcome(latest.DeliveryState); terminal {
		return jobs.PromptDeliverResult{Outcome: outcome}, nil
	}
	acceptedAs := acceptedAsForLocation(location)
	attempt := latest.AttemptCount
	if latest.DeliveryState == store.OutboxStateWithdrawRequested {
		if location == promptLocationQueued {
			if ok, aerr := o.tryAbort(ctx, latest); aerr != nil {
				o.logger.WarnContext(ctx, "delivery: abort during reconcile-found withdraw failed",
					"prompt_id", latest.PromptID, "error", aerr)
			} else if ok {
				return o.settleWithdrawn(ctx, latest, []string{store.OutboxStateWithdrawRequested}, attempt)
			}
		}
		return o.settleSubmitted(ctx, latest, acceptedAs, true, attempt)
	}
	return o.settleSubmitted(ctx, latest, acceptedAs, false, attempt)
}

func (o *Orchestrator) handleNotMoved(ctx context.Context, promptID string, attempt int64, state string) (jobs.PromptDeliverResult, error) {
	latest, err := store.GetOutbox(ctx, o.db, promptID)
	if err != nil {
		if errors.Is(err, store.ErrOutboxNotFound) {
			return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeWithdrawn}, nil
		}
		return jobs.PromptDeliverResult{}, err
	}
	if outcome, terminal := terminalOutcome(latest.DeliveryState); terminal {
		return jobs.PromptDeliverResult{Outcome: outcome}, nil
	}
	if latest.DeliveryState == store.OutboxStateWithdrawRequested {
		cres, cerr := o.convergeWithdrawRequested(ctx, latest, false)
		if cerr != nil {
			return jobs.PromptDeliverResult{}, cerr
		}
		return jobs.PromptDeliverResult{Outcome: cres.Outcome}, nil
	}
	o.logger.WarnContext(ctx, "delivery: checkpoint 2 did not move outbox row",
		"prompt_id", promptID, "attempt", attempt, "state", state)
	return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeRetry}, nil
}

func (o *Orchestrator) handleNoPutRetryable(ctx context.Context, row *store.OutboxPrompt, message string, attempt int64) (jobs.PromptDeliverResult, error) {
	latest, err := store.GetOutbox(ctx, o.db, row.PromptID)
	if err != nil {
		if errors.Is(err, store.ErrOutboxNotFound) {
			return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeWithdrawn}, nil
		}
		return jobs.PromptDeliverResult{}, err
	}
	if outcome, terminal := terminalOutcome(latest.DeliveryState); terminal {
		return jobs.PromptDeliverResult{Outcome: outcome}, nil
	}
	if latest.DeliveryState == store.OutboxStateWithdrawRequested {
		cres, cerr := o.convergeWithdrawRequested(ctx, latest, false)
		if cerr != nil {
			return jobs.PromptDeliverResult{}, cerr
		}
		return jobs.PromptDeliverResult{Outcome: cres.Outcome}, nil
	}
	if int(attempt) >= o.cfg.MaxAttempts {
		return o.settleFailed(ctx, latest, 0, message, attempt)
	}
	o.publish(ctx, o.makeEvent(latest, EventStateRetrying, "", attempt, 0, message))
	return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeRetry}, nil
}

func (o *Orchestrator) handlePutSuccess(ctx context.Context, cur *store.OutboxPrompt, decision putDecision, attempt int64) (jobs.PromptDeliverResult, error) {
	switch cur.DeliveryState {
	case store.OutboxStateSubmitted:
		return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeSubmitted}, nil
	case store.OutboxStateWithdrawn:
		// Late PUT ack after a concurrent withdraw settled: make sure the prompt
		// does not stay orphaned on upstream.
		_, _ = o.tryAbort(ctx, cur)
		return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeWithdrawn}, nil
	case store.OutboxStateExpiredToDraft:
		_, _ = o.tryAbort(ctx, cur)
		return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeExpiredToDraft}, nil
	case store.OutboxStateFailed:
		return o.settleSubmitted(ctx, cur, decision.acceptedAs, true, attempt)
	case store.OutboxStateWithdrawRequested:
		ok, aerr := o.tryAbort(ctx, cur)
		if aerr != nil {
			o.logger.WarnContext(ctx, "delivery: abort after late ack failed", "prompt_id", cur.PromptID, "error", aerr)
		} else if ok {
			return o.settleWithdrawn(ctx, cur, []string{store.OutboxStateWithdrawRequested}, attempt)
		}
		return o.settleSubmitted(ctx, cur, decision.acceptedAs, true, attempt)
	default:
		return o.settleSubmitted(ctx, cur, decision.acceptedAs, false, attempt)
	}
}

func (o *Orchestrator) handlePutAbortedFalse(ctx context.Context, cur *store.OutboxPrompt, decision putDecision, attempt int64) (jobs.PromptDeliverResult, error) {
	if outcome, terminal := terminalOutcome(cur.DeliveryState); terminal {
		return jobs.PromptDeliverResult{Outcome: outcome}, nil
	}
	if cur.DeliveryState == store.OutboxStateWithdrawRequested {
		return o.settleWithdrawn(ctx, cur, []string{store.OutboxStateWithdrawRequested}, attempt)
	}
	found, location, _, rerr := o.reconcileUpstream(ctx, cur)
	if rerr != nil {
		return o.finishRetryable(ctx, cur, 0, "reconcile after aborted/false ack failed: "+rerr.Error(), attempt)
	}
	if found {
		return o.settleSubmitted(ctx, cur, acceptedAsForLocation(location), false, attempt)
	}
	if int(attempt) < o.cfg.MaxAttempts {
		newID := o.nextUpstreamPromptID(cur.UpstreamPromptID)
		updated, uerr := o.rotateUpstreamPromptID(ctx, cur.PromptID, cur.UpstreamPromptID, newID, o.cfg.NowMs())
		if uerr != nil {
			return jobs.PromptDeliverResult{}, uerr
		}
		if !updated {
			latest, lerr := store.GetOutbox(ctx, o.db, cur.PromptID)
			if lerr != nil {
				if errors.Is(lerr, store.ErrOutboxNotFound) {
					return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeWithdrawn}, nil
				}
				return jobs.PromptDeliverResult{}, lerr
			}
			if outcome, terminal := terminalOutcome(latest.DeliveryState); terminal {
				return jobs.PromptDeliverResult{Outcome: outcome}, nil
			}
			if latest.DeliveryState == store.OutboxStateWithdrawRequested {
				return o.settleWithdrawn(ctx, latest, []string{store.OutboxStateWithdrawRequested}, attempt)
			}
			return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeRetry}, nil
		}
		o.publish(ctx, o.makeEvent(cur, EventStateRetrying, "", attempt, decision.code,
			"upstream returned aborted/false; rotating upstream_prompt_id"))
		return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeRetry}, nil
	}
	return o.settleFailed(ctx, cur, decision.code,
		"upstream returned aborted/false and max attempts reached", attempt)
}

func (o *Orchestrator) handlePutFileExpired(ctx context.Context, cur *store.OutboxPrompt, decision putDecision, attempt int64, bodyBytes []byte) (jobs.PromptDeliverResult, error) {
	if outcome, terminal := terminalOutcome(cur.DeliveryState); terminal {
		return jobs.PromptDeliverResult{Outcome: outcome}, nil
	}
	if cur.DeliveryState == store.OutboxStateWithdrawRequested {
		return o.settleWithdrawn(ctx, cur, []string{store.OutboxStateWithdrawRequested}, attempt)
	}
	rebuildsUsed := cur.BodyRev - 1
	if rebuildsUsed < 0 {
		rebuildsUsed = 0
	}
	if o.reuploader != nil && int(rebuildsUsed) < o.cfg.MaxBodyRebuilds {
		rctx, cancel := context.WithTimeout(ctx, o.cfg.RequestTimeout)
		newBody, changed, rerr := o.reuploader.ReuploadStaleFiles(rctx, bodyBytes)
		cancel()
		if rerr != nil {
			o.logger.WarnContext(ctx, "delivery: attachment reupload failed", "prompt_id", cur.PromptID, "error", rerr)
		} else if changed && len(newBody) > 0 && !bytes.Equal(newBody, bodyBytes) {
			updated, uerr := o.updateBodyAndBumpRev(ctx, cur.PromptID, cur.BodyRev, newBody, o.cfg.NowMs())
			if uerr != nil {
				return jobs.PromptDeliverResult{}, uerr
			}
			if updated {
				if int(attempt) < o.cfg.MaxAttempts {
					o.publish(ctx, o.makeEvent(cur, EventStateRetrying, "", attempt, decision.code,
						decision.message+" (attachments refreshed)"))
					return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeRetry}, nil
				}
				return o.settleFailed(ctx, cur, decision.code, decision.message, attempt)
			}
			latest, lerr := store.GetOutbox(ctx, o.db, cur.PromptID)
			if lerr != nil {
				if errors.Is(lerr, store.ErrOutboxNotFound) {
					return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeWithdrawn}, nil
				}
				return jobs.PromptDeliverResult{}, lerr
			}
			if outcome, terminal := terminalOutcome(latest.DeliveryState); terminal {
				return jobs.PromptDeliverResult{Outcome: outcome}, nil
			}
			if latest.DeliveryState == store.OutboxStateWithdrawRequested {
				return o.settleWithdrawn(ctx, latest, []string{store.OutboxStateWithdrawRequested}, attempt)
			}
			return o.settleFailed(ctx, latest, decision.code, decision.message, attempt)
		}
	}
	return o.settleFailed(ctx, cur, decision.code, decision.message, attempt)
}

func (o *Orchestrator) handlePutPermanent(ctx context.Context, cur *store.OutboxPrompt, decision putDecision, attempt int64) (jobs.PromptDeliverResult, error) {
	if outcome, terminal := terminalOutcome(cur.DeliveryState); terminal {
		return jobs.PromptDeliverResult{Outcome: outcome}, nil
	}
	if cur.DeliveryState == store.OutboxStateWithdrawRequested {
		return o.settleWithdrawn(ctx, cur, []string{store.OutboxStateWithdrawRequested}, attempt)
	}
	return o.settleFailed(ctx, cur, decision.code, decision.message, attempt)
}

func (o *Orchestrator) handlePutRetryable(ctx context.Context, cur *store.OutboxPrompt, decision putDecision, attempt int64) (jobs.PromptDeliverResult, error) {
	if outcome, terminal := terminalOutcome(cur.DeliveryState); terminal {
		return jobs.PromptDeliverResult{Outcome: outcome}, nil
	}
	if cur.DeliveryState == store.OutboxStateWithdrawRequested {
		cres, err := o.convergeWithdrawRequested(ctx, cur, false)
		if err != nil {
			return jobs.PromptDeliverResult{}, err
		}
		return jobs.PromptDeliverResult{Outcome: cres.Outcome}, nil
	}
	return o.finishRetryable(ctx, cur, decision.code, decision.message, attempt)
}

func (o *Orchestrator) finishRetryable(ctx context.Context, cur *store.OutboxPrompt, errorCode int, message string, attempt int64) (jobs.PromptDeliverResult, error) {
	if latest, err := store.GetOutbox(ctx, o.db, cur.PromptID); err == nil {
		if outcome, terminal := terminalOutcome(latest.DeliveryState); terminal {
			return jobs.PromptDeliverResult{Outcome: outcome}, nil
		}
		if latest.DeliveryState == store.OutboxStateWithdrawRequested {
			cres, cerr := o.convergeWithdrawRequested(ctx, latest, false)
			if cerr != nil {
				return jobs.PromptDeliverResult{}, cerr
			}
			return jobs.PromptDeliverResult{Outcome: cres.Outcome}, nil
		}
		cur = latest
		if cur.AttemptCount > attempt {
			attempt = cur.AttemptCount
		}
	}
	if int(attempt) >= o.cfg.MaxAttempts {
		return o.settleFailed(ctx, cur, errorCode, message, attempt)
	}
	o.publish(ctx, o.makeEvent(cur, EventStateRetrying, "", attempt, errorCode, message))
	return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeRetry}, nil
}

func (o *Orchestrator) isExpired(row *store.OutboxPrompt, nowMs int64) bool {
	ttl := row.IntentTTLMs
	if ttl <= 0 {
		ttl = o.cfg.IntentTTLDefaultMs
	}
	return row.CreatedAtMs+ttl <= nowMs
}

func terminalOutcome(state string) (jobs.DeliveryOutcome, bool) {
	switch state {
	case store.OutboxStateSubmitted:
		return jobs.DeliveryOutcomeSubmitted, true
	case store.OutboxStateWithdrawn:
		return jobs.DeliveryOutcomeWithdrawn, true
	case store.OutboxStateExpiredToDraft:
		return jobs.DeliveryOutcomeExpiredToDraft, true
	case store.OutboxStateFailed:
		return jobs.DeliveryOutcomeFailed, true
	default:
		return "", false
	}
}

func (o *Orchestrator) settleSubmitted(ctx context.Context, row *store.OutboxPrompt, acceptedAs string, late bool, attempt int64) (jobs.PromptDeliverResult, error) {
	nowMs := o.cfg.NowMs()
	claimed, err := o.claimSubmitted(ctx, row.PromptID, acceptedAs, nowMs)
	if err != nil {
		return jobs.PromptDeliverResult{}, err
	}
	if !claimed {
		latest, lerr := store.GetOutbox(ctx, o.db, row.PromptID)
		if lerr != nil {
			if errors.Is(lerr, store.ErrOutboxNotFound) {
				return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeWithdrawn}, nil
			}
			return jobs.PromptDeliverResult{}, lerr
		}
		switch latest.DeliveryState {
		case store.OutboxStateSubmitted:
			return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeSubmitted}, nil
		case store.OutboxStateWithdrawn, store.OutboxStateExpiredToDraft:
			// Lost race to a terminal withdraw/expiry transition. Never overwrite
			// terminal state with 'submitted'; best-effort abort upstream in case
			// the late PUT landed after the withdrawer's abort ran.
			_, _ = o.tryAbort(ctx, latest)
			outcome := jobs.DeliveryOutcomeWithdrawn
			if latest.DeliveryState == store.OutboxStateExpiredToDraft {
				outcome = jobs.DeliveryOutcomeExpiredToDraft
			}
			return jobs.PromptDeliverResult{Outcome: outcome}, nil
		default:
			// Rare non-terminal state (e.g. moved back to pending): retry CAS once.
			claimed, err = o.claimSubmitted(ctx, row.PromptID, acceptedAs, o.cfg.NowMs())
			if err != nil {
				return jobs.PromptDeliverResult{}, err
			}
			if !claimed {
				return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeRetry}, nil
			}
		}
	}
	snap := *row
	snap.DeliveryState = store.OutboxStateSubmitted
	snap.UpdatedAtMs = nowMs
	if acceptedAs != "" {
		v := acceptedAs
		snap.AcceptedAs = &v
	}
	ev := o.makeEvent(&snap, EventStateSubmitted, acceptedAs, attempt, 0, "")
	ev.LateDelivery = late || row.DeliveryState == store.OutboxStateWithdrawRequested || row.DeliveryState == store.OutboxStateWithdrawn
	o.publish(ctx, ev)
	return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeSubmitted}, nil
}

func (o *Orchestrator) settleFailed(ctx context.Context, row *store.OutboxPrompt, errorCode int, message string, attempt int64) (jobs.PromptDeliverResult, error) {
	nowMs := o.cfg.NowMs()
	claimed, err := o.claimTransition(ctx, row.PromptID,
		[]string{store.OutboxStatePending, store.OutboxStateDispatching},
		store.OutboxStateFailed, nil, &errorCode, nowMs)
	if err != nil {
		return jobs.PromptDeliverResult{}, err
	}
	if !claimed {
		latest, lerr := store.GetOutbox(ctx, o.db, row.PromptID)
		if lerr != nil {
			if errors.Is(lerr, store.ErrOutboxNotFound) {
				return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeFailed}, nil
			}
			return jobs.PromptDeliverResult{}, lerr
		}
		if outcome, terminal := terminalOutcome(latest.DeliveryState); terminal {
			return jobs.PromptDeliverResult{Outcome: outcome}, nil
		}
		if latest.DeliveryState == store.OutboxStateWithdrawRequested {
			cres, cerr := o.convergeWithdrawRequested(ctx, latest, false)
			if cerr != nil {
				return jobs.PromptDeliverResult{}, cerr
			}
			return jobs.PromptDeliverResult{Outcome: cres.Outcome}, nil
		}
		claimed, err = o.claimTransition(ctx, latest.PromptID,
			[]string{store.OutboxStatePending, store.OutboxStateDispatching},
			store.OutboxStateFailed, nil, &errorCode, o.cfg.NowMs())
		if err != nil {
			return jobs.PromptDeliverResult{}, err
		}
		if !claimed {
			return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeFailed}, nil
		}
		row = latest
	}
	snap := *row
	snap.DeliveryState = store.OutboxStateFailed
	snap.UpdatedAtMs = nowMs
	codeCopy := errorCode
	snap.LastErrorCode = &codeCopy
	o.compensate(ctx, &snap, CompensateReasonFailed)
	o.publish(ctx, o.makeEvent(&snap, EventStateFailed, "", attempt, errorCode, message))
	return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeFailed}, nil
}

func (o *Orchestrator) settleWithdrawn(ctx context.Context, row *store.OutboxPrompt, fromStates []string, attempt int64) (jobs.PromptDeliverResult, error) {
	nowMs := o.cfg.NowMs()
	claimed, err := o.claimTransition(ctx, row.PromptID, fromStates, store.OutboxStateWithdrawn, nil, nil, nowMs)
	if err != nil {
		return jobs.PromptDeliverResult{}, err
	}
	if !claimed {
		latest, lerr := store.GetOutbox(ctx, o.db, row.PromptID)
		if lerr != nil {
			if errors.Is(lerr, store.ErrOutboxNotFound) {
				return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeWithdrawn}, nil
			}
			return jobs.PromptDeliverResult{}, lerr
		}
		if outcome, terminal := terminalOutcome(latest.DeliveryState); terminal {
			return jobs.PromptDeliverResult{Outcome: outcome}, nil
		}
		return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeRetry}, nil
	}
	snap := *row
	snap.DeliveryState = store.OutboxStateWithdrawn
	snap.UpdatedAtMs = nowMs
	o.compensate(ctx, &snap, CompensateReasonWithdrawn)
	o.publish(ctx, o.makeEvent(&snap, EventStateWithdrawn, "", attempt, 0, ""))
	return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeWithdrawn}, nil
}

func (o *Orchestrator) settleExpired(ctx context.Context, row *store.OutboxPrompt, fromStates []string, attempt int64) (jobs.PromptDeliverResult, error) {
	nowMs := o.cfg.NowMs()
	claimed, err := o.claimTransition(ctx, row.PromptID, fromStates, store.OutboxStateExpiredToDraft, nil, nil, nowMs)
	if err != nil {
		return jobs.PromptDeliverResult{}, err
	}
	if !claimed {
		latest, lerr := store.GetOutbox(ctx, o.db, row.PromptID)
		if lerr != nil {
			if errors.Is(lerr, store.ErrOutboxNotFound) {
				return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeExpiredToDraft}, nil
			}
			return jobs.PromptDeliverResult{}, lerr
		}
		if outcome, terminal := terminalOutcome(latest.DeliveryState); terminal {
			return jobs.PromptDeliverResult{Outcome: outcome}, nil
		}
		if latest.DeliveryState == store.OutboxStateWithdrawRequested {
			cres, cerr := o.convergeWithdrawRequested(ctx, latest, false)
			if cerr != nil {
				return jobs.PromptDeliverResult{}, cerr
			}
			return jobs.PromptDeliverResult{Outcome: cres.Outcome}, nil
		}
		return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeRetry}, nil
	}
	snap := *row
	snap.DeliveryState = store.OutboxStateExpiredToDraft
	snap.UpdatedAtMs = nowMs
	o.compensate(ctx, &snap, CompensateReasonExpiredToDraft)
	o.publish(ctx, o.makeEvent(&snap, EventStateExpiredToDraft, "", attempt, 0, ""))
	return jobs.PromptDeliverResult{Outcome: jobs.DeliveryOutcomeExpiredToDraft}, nil
}

type convergeResult struct {
	Outcome      jobs.DeliveryOutcome
	State        string
	LateDelivery bool
}

// convergeWithdrawRequested resolves a withdraw_requested row by reconciling
// upstream state and issuing a best-effort :abort. Active/turn prompts are
// recorded honestly as late deliveries rather than falsely marked withdrawn.
func (o *Orchestrator) convergeWithdrawRequested(ctx context.Context, row *store.OutboxPrompt, settleIfAbsent bool) (convergeResult, error) {
	latest, err := store.GetOutbox(ctx, o.db, row.PromptID)
	if err != nil {
		if errors.Is(err, store.ErrOutboxNotFound) {
			return convergeResult{Outcome: jobs.DeliveryOutcomeWithdrawn, State: store.OutboxStateWithdrawn}, nil
		}
		return convergeResult{}, err
	}
	if outcome, terminal := terminalOutcome(latest.DeliveryState); terminal {
		return convergeResult{Outcome: outcome, State: latest.DeliveryState}, nil
	}
	if latest.DeliveryState != store.OutboxStateWithdrawRequested {
		return convergeResult{Outcome: jobs.DeliveryOutcomeRetry, State: latest.DeliveryState}, nil
	}
	attempt := latest.AttemptCount
	found, location, _, rerr := o.reconcileUpstream(ctx, latest)
	if rerr != nil {
		o.logger.WarnContext(ctx, "delivery: reconcile during withdraw failed", "prompt_id", latest.PromptID, "error", rerr)
		return convergeResult{Outcome: jobs.DeliveryOutcomeRetry, State: store.OutboxStateWithdrawRequested}, nil
	}
	if found && (location == promptLocationActive || location == promptLocationTurn) {
		res, serr := o.settleSubmitted(ctx, latest, acceptedAsForLocation(location), true, attempt)
		if serr != nil {
			return convergeResult{}, serr
		}
		return convergeResult{Outcome: res.Outcome, State: store.OutboxStateSubmitted, LateDelivery: true}, nil
	}
	ok, absent, aerr := o.tryAbortDetailed(ctx, latest)
	if aerr != nil {
		o.logger.WarnContext(ctx, "delivery: abort during withdraw failed", "prompt_id", latest.PromptID, "error", aerr)
	}
	if ok || (settleIfAbsent && absent && !found) {
		res, werr := o.settleWithdrawn(ctx, latest, []string{store.OutboxStateWithdrawRequested}, attempt)
		if werr != nil {
			return convergeResult{}, werr
		}
		return convergeResult{Outcome: res.Outcome, State: store.OutboxStateWithdrawn}, nil
	}
	return convergeResult{Outcome: jobs.DeliveryOutcomeRetry, State: store.OutboxStateWithdrawRequested}, nil
}

func (o *Orchestrator) makeEvent(row *store.OutboxPrompt, state, acceptedAs string, attempt int64, errorCode int, errMsg string) PromptDeliveryEvent {
	if attempt <= 0 && row != nil {
		attempt = row.AttemptCount
	}
	ev := PromptDeliveryEvent{
		State:        state,
		AcceptedAs:   acceptedAs,
		Attempt:      int(attempt),
		MaxAttempts:  o.cfg.MaxAttempts,
		ErrorCode:    errorCode,
		ErrorMessage: sanitizeErrorMessage(errMsg),
	}
	if row != nil {
		ev.PromptID = row.PromptID
		ev.SessionID = row.SessionID
		ev.AgentID = row.AgentID
		if ev.AcceptedAs == "" && row.AcceptedAs != nil {
			ev.AcceptedAs = *row.AcceptedAs
		}
	}
	return ev
}

func (o *Orchestrator) publish(ctx context.Context, ev PromptDeliveryEvent) {
	if o.publisher == nil {
		return
	}
	defer func() {
		if r := recover(); r != nil {
			o.logger.WarnContext(ctx, "delivery: event publisher panicked",
				"prompt_id", ev.PromptID, "state", ev.State, "panic", fmt.Sprint(r))
		}
	}()
	o.publisher.PublishPromptDelivery(ctx, ev)
}

func (o *Orchestrator) compensate(ctx context.Context, row *store.OutboxPrompt, reason string) {
	if o.compensator == nil || row == nil {
		return
	}
	snap := *row
	if err := o.compensator.Compensate(ctx, &snap, reason); err != nil {
		o.logger.WarnContext(ctx, "delivery: draft compensation failed",
			"prompt_id", row.PromptID, "reason", reason, "error", err)
	}
}

func (o *Orchestrator) nextUpstreamPromptID(current string) string {
	for i := 0; i < 4; i++ {
		id := o.newID()
		if id != "" && id != current {
			return id
		}
	}
	return o.newID()
}

func sanitizeErrorMessage(msg string) string {
	if msg == "" {
		return ""
	}
	cleaned := strings.Map(func(r rune) rune {
		switch r {
		case '\r', '\n', '\t':
			return ' '
		default:
			return r
		}
	}, msg)
	cleaned = strings.Join(strings.Fields(cleaned), " ")
	runes := []rune(cleaned)
	if len(runes) > MaxErrorMessageRunes {
		return string(runes[:MaxErrorMessageRunes])
	}
	return cleaned
}

// --- database helpers (short transactions only) ---

func (o *Orchestrator) claimTransition(ctx context.Context, promptID string, fromStates []string, toState string, acceptedAs *string, errorCode *int, nowMs int64) (bool, error) {
	if len(fromStates) == 0 {
		return false, errors.New("delivery: claimTransition requires fromStates")
	}
	placeholders := strings.TrimSuffix(strings.Repeat("?,", len(fromStates)), ",")
	acceptedArg := any(nil)
	if acceptedAs != nil {
		acceptedArg = *acceptedAs
	}
	codeArg := any(nil)
	if errorCode != nil {
		codeArg = *errorCode
	}
	args := []any{toState, acceptedArg, codeArg, nowMs, promptID}
	for _, s := range fromStates {
		args = append(args, s)
	}
	res, err := o.db.ExecContext(ctx,
		`UPDATE outbox_prompts
		 SET delivery_state = ?,
		     accepted_as = COALESCE(?, accepted_as),
		     last_error_code = COALESCE(?, last_error_code),
		     updated_at_ms = ?
		 WHERE prompt_id = ? AND delivery_state IN (`+placeholders+`)`,
		args...)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

func (o *Orchestrator) claimSubmitted(ctx context.Context, promptID, acceptedAs string, nowMs int64) (bool, error) {
	res, err := o.db.ExecContext(ctx,
		`UPDATE outbox_prompts
		 SET delivery_state = 'submitted',
		     accepted_as = CASE WHEN ? <> '' THEN ? ELSE accepted_as END,
		     last_error_code = NULL,
		     updated_at_ms = ?
		 WHERE prompt_id = ? AND delivery_state IN ('pending', 'dispatching', 'withdraw_requested', 'failed')`,
		acceptedAs, acceptedAs, nowMs, promptID)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

func (o *Orchestrator) enterDispatching(ctx context.Context, promptID string, nowMs int64) (attempt int64, state string, moved bool, err error) {
	err = o.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		res, execErr := tx.ExecContext(ctx,
			`UPDATE outbox_prompts
			 SET delivery_state = 'dispatching', attempt_count = attempt_count + 1, updated_at_ms = ?
			 WHERE prompt_id = ? AND delivery_state IN ('pending', 'dispatching')`,
			nowMs, promptID)
		if execErr != nil {
			return execErr
		}
		n, rowsErr := res.RowsAffected()
		if rowsErr != nil {
			return rowsErr
		}
		moved = n > 0
		return tx.QueryRowContext(ctx,
			`SELECT delivery_state, attempt_count FROM outbox_prompts WHERE prompt_id = ?`,
			promptID).Scan(&state, &attempt)
	})
	if errors.Is(err, sql.ErrNoRows) {
		return 0, "", false, fmt.Errorf("%w: %s", store.ErrOutboxNotFound, promptID)
	}
	return attempt, state, moved, err
}

func (o *Orchestrator) bumpAttempt(ctx context.Context, promptID string, nowMs int64) (attempt int64, state string, moved bool, err error) {
	err = o.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		res, execErr := tx.ExecContext(ctx,
			`UPDATE outbox_prompts
			 SET attempt_count = attempt_count + 1, updated_at_ms = ?
			 WHERE prompt_id = ? AND delivery_state IN ('pending', 'dispatching')`,
			nowMs, promptID)
		if execErr != nil {
			return execErr
		}
		n, rowsErr := res.RowsAffected()
		if rowsErr != nil {
			return rowsErr
		}
		moved = n > 0
		return tx.QueryRowContext(ctx,
			`SELECT delivery_state, attempt_count FROM outbox_prompts WHERE prompt_id = ?`,
			promptID).Scan(&state, &attempt)
	})
	if errors.Is(err, sql.ErrNoRows) {
		return 0, "", false, fmt.Errorf("%w: %s", store.ErrOutboxNotFound, promptID)
	}
	return attempt, state, moved, err
}

func (o *Orchestrator) updateBodyAndBumpRev(ctx context.Context, promptID string, expectedRev int64, newBody []byte, nowMs int64) (bool, error) {
	res, err := o.db.ExecContext(ctx,
		`UPDATE outbox_prompts
		 SET body_json = ?, body_rev = body_rev + 1, updated_at_ms = ?
		 WHERE prompt_id = ? AND delivery_state IN ('pending', 'dispatching') AND body_rev = ?`,
		string(newBody), nowMs, promptID, expectedRev)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

func (o *Orchestrator) rotateUpstreamPromptID(ctx context.Context, promptID, oldID, newID string, nowMs int64) (bool, error) {
	res, err := o.db.ExecContext(ctx,
		`UPDATE outbox_prompts
		 SET upstream_prompt_id = ?, updated_at_ms = ?
		 WHERE prompt_id = ? AND delivery_state IN ('pending', 'dispatching') AND upstream_prompt_id = ?`,
		newID, nowMs, promptID, oldID)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}
