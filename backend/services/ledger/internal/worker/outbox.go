package worker

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrAlreadyStarted = errors.New(
		"outbox relay already started",
	)

	errInvalidClaim = errors.New(
		"invalid outbox claim result",
	)

	errInvalidPublishResult = errors.New(
		"invalid publisher result",
	)

	errLeaseBudget = errors.New(
		"outbox lease budget exhausted",
	)
)

type Relay struct {
	cfg Config

	store     Store
	publisher Publisher

	logger *slog.Logger

	breaker circuit

	metrics []metricShard

	started atomic.Bool
}

func New(
	cfg Config,
	store Store,
	publisher Publisher,
	logger *slog.Logger,
) (*Relay, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}

	if store == nil || publisher == nil {
		return nil, errors.New(
			"worker: store and publisher are required",
		)
	}

	if logger == nil {
		logger = slog.Default()
	}

	return &Relay{
		cfg: cfg,

		store:     store,
		publisher: publisher,

		logger: logger,

		breaker: circuit{
			cfg: cfg,
		},

		metrics: make(
			[]metricShard,
			cfg.Workers,
		),
	}, nil
}

// workerState belongs exclusively to one goroutine.
//
// No locks are necessary for its scheduler,
// reusable scratch buffers or retry counters.
type workerState struct {
	scheduler scheduler

	dbFailures uint8

	results     [MaxBatch]PublishStatus
	completions [MaxBatch]Completion

	lastWarning time.Time
}

func (r *Relay) Run(ctx context.Context) error {
	if !r.started.CompareAndSwap(false, true) {
		return ErrAlreadyStarted
	}

	var wg sync.WaitGroup

	for i := 0; i < r.cfg.Workers; i++ {
		wg.Add(1)

		go func(index int) {
			defer wg.Done()

			r.runWorker(ctx, index)
		}(i)
	}

	wg.Wait()

	return nil
}

func (r *Relay) runWorker(
	ctx context.Context,
	index int,
) {
	state := workerState{
		scheduler: newScheduler(r.cfg),
	}

	metrics := &r.metrics[index]

	timer := time.NewTimer(time.Hour)

	timer.Stop()

	defer timer.Stop()

	// Desynchronize workers at startup.
	if !wait(
		ctx,
		timer,
		fullJitter(r.cfg.PollMax),
	) {
		return
	}

	for ctx.Err() == nil {
		delay := r.cycle(
			ctx,
			index,
			&state,
			metrics,
		)

		if !wait(ctx, timer, delay) {
			return
		}
	}
}

func earlierTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}

	return b
}

func (r *Relay) databaseBackoff(
	state *workerState,
) time.Duration {
	state.dbFailures = incrementFailures(
		state.dbFailures,
	)

	return retryDelay(
		r.cfg,
		state.dbFailures,
	)
}

func (r *Relay) warn(
	index int,
	state *workerState,
	reason string,
) {
	now := time.Now()

	// Avoid a log storm during prolonged outages.
	if !state.lastWarning.IsZero() &&
		now.Sub(state.lastWarning) < 5*time.Second {
		return
	}

	state.lastWarning = now

	r.logger.Warn(
		"outbox relay degraded",

		slog.Int("worker", index),
		slog.String("reason", reason),
	)
}

func (r *Relay) cycle(
	ctx context.Context,
	index int,
	state *workerState,
	metrics *metricShard,
) time.Duration {
	ticket, delay, allowed := r.breaker.acquire(
		time.Now(),
	)

	if !allowed {
		metrics.add(mBreakerWaits, 1)

		return delay + fullJitter(r.cfg.PollMin)
	}

	requested := state.scheduler.batch

	if ticket.probe {
		// Recovery must not immediately flood Redis
		// with another full-size batch.
		requested = 1
	}

	startedAt := time.Now()

	// ========================================================
	// PHASE 1: DURABLE CLAIM
	// ========================================================

	claimCtx, cancelClaim := context.WithTimeout(
		ctx,
		r.cfg.ClaimTimeout,
	)

	events, err := r.store.Claim(
		claimCtx,
		requested,
		r.cfg.LeaseDuration,
	)

	cancelClaim()

	metrics.add(
		mClaimNanos,
		uint64(time.Since(startedAt)),
	)

	if err == nil && len(events) > requested {
		err = errInvalidClaim
	}

	if err != nil {
		r.breaker.complete(
			ticket,
			brokerNeutral,
			time.Now(),
		)

		metrics.add(mClaimErrors, 1)

		if ctx.Err() != nil {
			return 0
		}

		state.scheduler.observe(
			requested,
			0,
			time.Since(startedAt),
			false,
			ticket.probe,
		)

		r.warn(index, state, "CLAIM_FAILED")

		return r.databaseBackoff(state)
	}

	count := len(events)

	if count == 0 {
		r.breaker.complete(
			ticket,
			brokerNeutral,
			time.Now(),
		)

		metrics.add(mEmptyPolls, 1)

		state.dbFailures = 0

		return state.scheduler.onEmpty()
	}

	metrics.add(mClaimed, uint64(count))
	metrics.add(mBatches, 1)

	state.scheduler.resetIdle()

	results := state.results[:count]

	for i := range results {
		results[i] = PublishNotAttempted
	}

	// ========================================================
	// LEASE BUDGET
	// ========================================================

	// The lease is assigned by PostgreSQL during Claim.
	//
	// Measuring from before Claim is deliberately conservative:
	// it avoids relying on synchronized wall clocks between
	// PostgreSQL and the worker.
	finishDeadline := startedAt.Add(
		r.cfg.LeaseDuration - r.cfg.LeaseSafety,
	)

	// Reserve sufficient time for durable finalization.
	publishDeadline := earlierTime(
		time.Now().Add(r.cfg.PublishTimeout),

		finishDeadline.Add(
			-r.cfg.FinishTimeout,
		),
	)

	// During graceful shutdown, allow already claimed work
	// to finish within explicitly bounded deadlines.
	inFlight := context.WithoutCancel(ctx)

	// ========================================================
	// PHASE 2: REDIS PUBLICATION
	// ========================================================

	publishStarted := time.Now()

	var (
		attempted  int
		publishErr error
	)

	if publishStarted.Before(publishDeadline) {
		publishCtx, cancelPublish := context.WithDeadline(
			inFlight,
			publishDeadline,
		)

		attempted, publishErr = r.publisher.Publish(
			publishCtx,
			events,
			results,
		)

		cancelPublish()

	} else {
		publishErr = errLeaseBudget
	}

	metrics.add(
		mPublishNanos,
		uint64(time.Since(publishStarted)),
	)

	// Validate the publisher contract before treating any
	// individual outcome as a confirmed publication.
	if attempted < 0 || attempted > count {
		attempted = 0
		publishErr = errInvalidPublishResult

		for i := range results {
			results[i] = PublishUnconfirmed
		}
	}

	var outcomeCounts [4]uint64

	for i, result := range results {
		if result > PublishNotAttempted {
			result = PublishUnconfirmed
			results[i] = result

			publishErr = errInvalidPublishResult
		}

		outcomeCounts[result]++
	}

	if outcomeCounts[PublishConfirmed] >
		uint64(attempted) {
		publishErr = errInvalidPublishResult

		for i := range results {
			if results[i] == PublishConfirmed {
				results[i] = PublishUnconfirmed
			}
		}

		outcomeCounts[PublishUnconfirmed] +=
			outcomeCounts[PublishConfirmed]

		outcomeCounts[PublishConfirmed] = 0
	}

	metrics.add(mAttempted, uint64(attempted))

	metrics.add(
		mConfirmed,
		outcomeCounts[PublishConfirmed],
	)

	metrics.add(
		mUnconfirmed,
		outcomeCounts[PublishUnconfirmed],
	)

	metrics.add(
		mInvalid,
		outcomeCounts[PublishInvalid],
	)

	metrics.add(
		mNotAttempted,
		outcomeCounts[PublishNotAttempted],
	)

	result := brokerNeutral

	if attempted > 0 {
		if publishErr != nil ||
			outcomeCounts[PublishUnconfirmed] != 0 ||
			outcomeCounts[PublishNotAttempted] != 0 {

			result = brokerFailed

			metrics.add(mBrokerErrors, 1)

			r.warn(index, state, "REDIS_PUBLISH_FAILED")

		} else {
			result = brokerHealthy
		}
	}

	if outcomeCounts[PublishInvalid] > 0 {
		r.warn(index, state, "INVALID_EVENT")
	}

	cooldown := r.breaker.complete(
		ticket,
		result,
		time.Now(),
	)

	// ========================================================
	// PHASE 3: VECTORIZED FINALIZATION
	// ========================================================

	completions := state.completions[:count]

	for i, event := range events {
		completions[i] = makeCompletion(
			event,
			results[i],
			r.cfg,
			cooldown,
		)
	}

	finishStarted := time.Now()

	var (
		applied   int
		finishErr error
	)

	if finishStarted.Before(finishDeadline) {
		deadline := earlierTime(
			finishStarted.Add(r.cfg.FinishTimeout),
			finishDeadline,
		)

		finishCtx, cancelFinish := context.WithDeadline(
			inFlight,
			deadline,
		)

		applied, finishErr = r.store.Finish(
			finishCtx,
			completions,
		)

		cancelFinish()

	} else {
		finishErr = errLeaseBudget
	}

	metrics.add(
		mFinishNanos,
		uint64(time.Since(finishStarted)),
	)

	if finishErr == nil &&
		(applied < 0 || applied > count) {
		finishErr = errInvalidClaim
	}

	if finishErr != nil {
		// Do not issue another XADD here.
		//
		// If finalization failed or its result is unknown,
		// the existing lease and durable retry schedule
		// determine when these events become eligible again.
		metrics.add(mFinishErrors, 1)

		r.warn(index, state, "FINISH_FAILED")

		state.scheduler.observe(
			requested,
			count,
			time.Since(startedAt),
			false,
			ticket.probe,
		)

		return max(
			cooldown,
			r.databaseBackoff(state),
		)
	}

	metrics.add(
		mFinishApplied,
		uint64(applied),
	)

	metrics.add(
		mFinishSkipped,
		uint64(count-applied),
	)

	state.dbFailures = 0

	healthy := publishErr == nil &&
		outcomeCounts[PublishConfirmed] == uint64(count)

	state.scheduler.observe(
		requested,
		count,
		time.Since(startedAt),
		healthy,
		ticket.probe,
	)

	// ========================================================
	// PHASE 4: ADAPTIVE SCHEDULING
	// ========================================================

	if cooldown > 0 {
		return cooldown
	}

	if healthy && count == requested {
		// Saturated healthy pipeline:
		// immediately claim the next batch.
		return 0
	}

	return r.cfg.PollMin +
		fullJitter(r.cfg.PollMin)
}
