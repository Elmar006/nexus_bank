package postgres

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/Elmar006/nexus-bank/services/ledger/internal/worker"
)

type RelayAdapter struct {
	store *Store
}

func NewRelayAdapter(store *Store) *RelayAdapter {
	return &RelayAdapter{
		store: store,
	}
}

var _ worker.Store = (*RelayAdapter)(nil)

func (a *RelayAdapter) Claim(
	ctx context.Context,
	limit int,
	lease time.Duration,
) ([]worker.Event, error) {
	events, err := a.store.ClaimOutbox(
		ctx,
		limit,
		lease,
	)

	if err != nil {
		return nil, err
	}

	if len(events) == 0 {
		return nil, nil
	}

	result := make(
		[]worker.Event,
		len(events),
	)

	for i := range events {
		e := &events[i]

		result[i] = worker.Event{
			ID: worker.EventID(e.ID),

			// Transfer ownership of immutable bytes.
			// No JSON encoding or payload copying.
			Payload: e.Payload,

			LeaseToken: e.LeaseToken,
			LeaseUntil: e.LeaseUntil,
			CreatedAt:  e.CreatedAt,
		}
	}

	return result, nil
}

const finishOutboxBatchSQL = `
	WITH input AS MATERIALIZED (
		SELECT *
		FROM unnest(
			$1::uuid[],
			$2::bigint[],
			$3::bigint[],
			$4::text[]
		) AS v(
			event_id,
			lease_token,
			delay_ms,
			failure_code
		)
	),
	locked AS MATERIALIZED (
		SELECT e.event_id

		FROM public.outbox_events AS e

		JOIN input AS v
		  ON e.event_id = v.event_id

		WHERE e.lease_token = v.lease_token
		  AND e.lease_until > clock_timestamp()
		  AND e.completed_at IS NULL

		ORDER BY e.event_id

		FOR NO KEY UPDATE OF e
	)

	UPDATE public.outbox_events AS e

	SET
		lease_until = NULL,

		next_publish_at = clock_timestamp()
			+ (v.delay_ms * interval '1 millisecond'),

		last_publish_error =
			NULLIF(v.failure_code, '')

	FROM input AS v

	JOIN locked AS l
	  ON l.event_id = v.event_id

	WHERE e.event_id = v.event_id
	  AND e.lease_token = v.lease_token
	  AND e.lease_until > clock_timestamp()
	  AND e.completed_at IS NULL
`

func (a *RelayAdapter) Finish(
	ctx context.Context,
	completions []worker.Completion,
) (int, error) {
	count := len(completions)

	if count == 0 {
		return 0, nil
	}

	if count > worker.MaxBatch {
		return 0, ErrInvalidArgument
	}

	// Fixed-size scratch storage.
	//
	// Do not mutate the worker-owned input slice.
	var ordered [worker.MaxBatch]worker.Completion

	copy(
		ordered[:count],
		completions,
	)

	// Canonical UUID ordering and adjacent duplicate detection.
	slices.SortFunc(
		ordered[:count],

		func(
			a, b worker.Completion,
		) int {
			return bytes.Compare(
				a.ID[:],
				b.ID[:],
			)
		},
	)

	var (
		ids      [worker.MaxBatch]pgtype.UUID
		tokens   [worker.MaxBatch]int64
		delays   [worker.MaxBatch]int64
		failures [worker.MaxBatch]string
	)

	for i, c := range ordered[:count] {
		if c.ID == (worker.EventID{}) ||
			c.LeaseToken <= 0 ||
			c.RetryAfter < time.Millisecond ||
			c.RetryAfter > 24*time.Hour ||
			!validFailureCode(c.FailureCode) {

			return 0, ErrInvalidArgument
		}

		if i > 0 &&
			ordered[i-1].ID == c.ID {
			return 0, errors.New(
				"duplicate outbox completion",
			)
		}

		ids[i] = pgUUID(c.ID)

		tokens[i] = c.LeaseToken
		delays[i] = c.RetryAfter.Milliseconds()
		failures[i] = c.FailureCode
	}

	ctx, cancel := a.store.requestContext(ctx)
	defer cancel()

	if err := a.store.enterBackground(ctx); err != nil {
		return 0, err
	}

	defer a.store.leaveBackground()

	// One atomic SQL statement in an implicit transaction.
	//
	// No explicit BEGIN/COMMIT round trips are required
	// for this single UPDATE.
	tag, err := a.store.pool.Exec(
		ctx,

		finishOutboxBatchSQL,

		ids[:count],
		tokens[:count],
		delays[:count],
		failures[:count],
	)

	if err != nil {
		// The outcome may be unknown after a network failure.
		// The worker does not immediately repeat XADD.
		return 0, classifyError(err)
	}

	affected := tag.RowsAffected()

	if affected < 0 ||
		affected > int64(count) {
		return 0, ErrInvariantViolation
	}

	return int(affected), nil
}
