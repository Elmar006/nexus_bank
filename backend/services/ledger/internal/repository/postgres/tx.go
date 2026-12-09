package postgres

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
)

type txOutcome uint8

const (
	txAborted txOutcome = iota + 1
	txCommitted
	txUnknown
)

type txStore struct {
	tx pgx.Tx
}

// transact executes a database-only callback.
//
// The callback may be repeated after a confirmed abort.
// It MUST NOT execute Redis, HTTP, gRPC or any irreversible
// external side effects.
func transact[T any](
	ctx context.Context,
	s *Store,
	fn func(context.Context, *txStore) (T, error),
) (T, error) {
	var zero T

	ctx, cancel := s.requestContext(ctx)
	defer cancel()

	for attempt := 0; attempt < s.cfg.MaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return zero, err
		}

		value, outcome, err := executeOnce(ctx, s, fn)

		if err == nil && outcome == txCommitted {
			return value, nil
		}

		if outcome == txUnknown {
			return zero, fmt.Errorf(
				"%w: %w",
				ErrCommitUnknown,
				err,
			)
		}

		if !isRetryable(err) {
			return zero, classifyError(err)
		}

		if attempt+1 == s.cfg.MaxAttempts {
			return zero, fmt.Errorf(
				"%w: %w",
				ErrRetryExhausted,
				err,
			)
		}

		delay := retryDelay(
			s.cfg.RetryBase,
			s.cfg.RetryCap,
			attempt,
		)

		if err := sleepContext(ctx, delay); err != nil {
			return zero, err
		}
	}

	return zero, ErrRetryExhausted
}

func executeOnce[T any](
	ctx context.Context,
	s *Store,
	fn func(context.Context, *txStore) (T, error),
) (T, txOutcome, error) {
	var zero T

	acquireCtx, cancel := context.WithTimeout(
		ctx,
		s.cfg.AcquireTimeout,
	)

	conn, err := s.pool.Acquire(acquireCtx)
	cancel()

	if err != nil {
		return zero, txAborted, fmt.Errorf(
			"%w: acquire connection: %w",
			ErrStorageUnavailable,
			err,
		)
	}

	// Executed only after transaction cleanup.
	defer conn.Release()

	tx, err := conn.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.ReadCommitted,
		AccessMode: pgx.ReadWrite,
	})

	if err != nil {
		return zero, txAborted, err
	}

	committed := false

	defer func() {
		if committed {
			return
		}

		cleanupCtx, cleanupCancel := context.WithTimeout(
			context.WithoutCancel(ctx),
			s.cfg.CleanupTimeout,
		)
		defer cleanupCancel()

		err := tx.Rollback(cleanupCtx)

		if err != nil && !errors.Is(err, pgx.ErrTxClosed) {
			// Do not return a potentially broken connection
			// to the usable connection pool.
			_ = conn.Conn().Close(cleanupCtx)
		}
	}()

	result, err := fn(ctx, &txStore{
		tx: tx,
	})

	if err != nil {
		return zero, txAborted, err
	}

	if err := ctx.Err(); err != nil {
		// COMMIT was not invoked.
		return zero, txAborted, err
	}

	err = tx.Commit(ctx)

	if err == nil {
		committed = true
		return result, txCommitted, nil
	}

	if commitDefinitelyFailed(err) {
		return zero, txAborted, err
	}

	// COMMIT might have completed on PostgreSQL,
	// while its response was lost.
	return zero, txUnknown, err
}

// Saturating exponential backoff with full jitter.
//
// No shift overflow, no floating-point arithmetic.
func retryDelay(
	base time.Duration,
	limit time.Duration,
	attempt int,
) time.Duration {
	capacity := base

	for i := 0; i < attempt && capacity < limit; i++ {
		if capacity > limit/2 {
			capacity = limit
			break
		}

		capacity *= 2
	}

	if capacity > limit {
		capacity = limit
	}

	if capacity <= 1 {
		return 0
	}

	return time.Duration(rand.Int64N(int64(capacity)))
}

func sleepContext(
	ctx context.Context,
	delay time.Duration,
) error {
	if delay <= 0 {
		return ctx.Err()
	}

	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-timer.C:
		return nil

	case <-ctx.Done():
		return ctx.Err()
	}
}
