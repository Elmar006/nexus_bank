package worker

import (
	"context"
	"time"
)

type EventID [16]byte

type Event struct {
	ID EventID

	Payload []byte

	LeaseToken int64
	LeaseUntil time.Time

	CreatedAt time.Time
}

type PublishStatus uint8

const (
	PublishUnconfirmed PublishStatus = iota
	PublishConfirmed
	PublishInvalid
	PublishNotAttempted
)

type Completion struct {
	ID         EventID
	LeaseToken int64

	RetryAfter  time.Duration
	FailureCode string
}

type Store interface {
	Claim(
		ctx context.Context,
		limit int,
		lease time.Duration,
	) ([]Event, error)

	// Finish persists results of publication attempts.
	//
	// The returned count can be lower than len(completions)
	// because leases expired, fencing tokens changed,
	// or all consumers acknowledged an event concurrently.
	Finish(
		ctx context.Context,
		completions []Completion,
	) (int, error)
}

type Publisher interface {
	// Publish writes per-event outcomes into caller-owned storage.
	//
	// attempted is the number of commands submitted to Redis,
	// not necessarily executed or successfully acknowledged.
	Publish(
		ctx context.Context,
		events []Event,
		results []PublishStatus,
	) (attempted int, err error)
}

func makeCompletion(
	event Event,
	result PublishStatus,
	cfg Config,
	cooldown time.Duration,
) Completion {
	c := Completion{
		ID:         event.ID,
		LeaseToken: event.LeaseToken,
	}

	switch result {
	case PublishConfirmed:
		// XADD confirmation is not a durable consumer ACK.
		c.RetryAfter = cfg.RepublishAfter +
			fullJitter(cfg.RepublishAfter/6)

	case PublishInvalid:
		// Do not drop malformed or oversized events.
		// Keep them durable and retry slowly until repaired.
		c.RetryAfter = cfg.InvalidAfter
		c.FailureCode = "EVENT_INVALID"

	case PublishNotAttempted:
		c.RetryAfter = max(
			cfg.RetryBase,
			cooldown,
		)

		c.FailureCode = "NOT_ATTEMPTED"

	default:
		c.RetryAfter = max(
			cfg.RetryBase,
			cooldown,
		)

		c.FailureCode = "REDIS_UNCONFIRMED"
	}

	return c
}
