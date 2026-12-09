package worker

import (
	"math/rand/v2"
	"sync"
	"time"
)

// exponentialCap computes a saturating exponential delay.
func exponentialCap(
	base time.Duration,
	limit time.Duration,
	attempt uint8,
) time.Duration {
	delay := base

	for i := uint8(0); i < attempt && delay < limit; i++ {
		if delay > limit/2 {
			return limit
		}

		delay *= 2
	}

	return min(delay, limit)
}

func fullJitter(capacity time.Duration) time.Duration {
	if capacity <= 1 {
		return 0
	}

	return time.Duration(
		rand.Int64N(int64(capacity)),
	)
}

func retryDelay(
	cfg Config,
	failures uint8,
) time.Duration {
	var exponent uint8

	if failures > 0 {
		exponent = failures - 1
	}

	capacity := exponentialCap(
		cfg.RetryBase,
		cfg.RetryCap,
		exponent,
	)

	return max(
		cfg.PollMin,
		fullJitter(capacity),
	)
}

func incrementFailures(value uint8) uint8 {
	if value < 32 {
		return value + 1
	}

	return value
}

type brokerResult uint8

const (
	brokerNeutral brokerResult = iota
	brokerHealthy
	brokerFailed
)

type permit struct {
	generation uint64
	probe      bool
}

// circuit protects Redis from synchronized retry storms.
//
// The mutex protects only a few scalar fields.
// It is never held during SQL, Redis I/O or sleeping.
type circuit struct {
	mu sync.Mutex

	cfg Config

	generation uint64
	failures   uint8

	probing bool
	until   time.Time
}

func (b *circuit) acquire(
	now time.Time,
) (permit, time.Duration, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.failures == 0 {
		return permit{
			generation: b.generation,
		}, 0, true
	}

	if now.Before(b.until) {
		return permit{},
			b.until.Sub(now),
			false
	}

	if b.probing {
		return permit{},
			b.cfg.PollMax,
			false
	}

	// Only one worker receives the half-open permit.
	b.probing = true

	return permit{
		generation: b.generation,
		probe:      true,
	}, 0, true
}

// complete applies the result only to the breaker generation
// in which the batch was admitted.
func (b *circuit) complete(
	p permit,
	result brokerResult,
	now time.Time,
) time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()

	if p.generation != b.generation {
		// A late result from an older generation must not
		// close a breaker opened by a newer failure.
		return max(
			time.Duration(0),
			b.until.Sub(now),
		)
	}

	switch result {
	case brokerNeutral:
		if p.probe {
			b.probing = false
			b.generation++

			// An empty queue or a database error says
			// nothing about Redis health.
			b.until = now.Add(b.cfg.PollMax)
		}

	case brokerHealthy:
		if p.probe {
			b.failures = 0
			b.probing = false
			b.until = time.Time{}

			b.generation++
		}

	case brokerFailed:
		b.failures = incrementFailures(b.failures)

		delay := retryDelay(
			b.cfg,
			b.failures,
		)

		b.until = now.Add(delay)
		b.probing = false
		b.generation++

		return delay
	}

	return max(
		time.Duration(0),
		b.until.Sub(now),
	)
}
