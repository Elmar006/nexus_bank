package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

var (
	ErrNotFound = errors.New(
		"postgres: record not found",
	)

	ErrInvalidArgument = errors.New(
		"postgres: invalid argument",
	)

	ErrIdempotencyConflict = errors.New(
		"postgres: idempotency conflict",
	)

	ErrInvariantViolation = errors.New(
		"postgres: invariant violation",
	)

	ErrStaleVersion = errors.New(
		"postgres: stale account version",
	)

	ErrStaleLease = errors.New(
		"postgres: stale outbox lease",
	)

	ErrCommitUnknown = errors.New(
		"postgres: commit outcome unknown",
	)

	ErrStorageUnavailable = errors.New(
		"postgres: storage unavailable",
	)

	ErrRetryExhausted = errors.New(
		"postgres: transaction retry budget exhausted",
	)
)

func pgError(err error) *pgconn.PgError {
	var target *pgconn.PgError

	if errors.As(err, &target) {
		return target
	}

	return nil
}

func sqlState(err error) string {
	if pgErr := pgError(err); pgErr != nil {
		return pgErr.Code
	}

	return ""
}

func isRetryable(err error) bool {
	switch sqlState(err) {
	case "40001": // serialization_failure
		return true
	case "40P01": // deadlock_detected
		return true
	case "55P03": // lock_not_available
		return true
	default:
		return false
	}
}

// A conservative classification.
//
// Unknown connection/protocol errors during COMMIT
// must never be interpreted as a guaranteed rollback.
func commitDefinitelyFailed(err error) bool {
	if errors.Is(err, pgx.ErrTxCommitRollback) {
		return true
	}

	code := sqlState(err)

	switch code {
	case "40001", "40P01", "55P03", "25P02":
		return true
	}

	// Deferred constraints or numeric checks rejected COMMIT.
	return strings.HasPrefix(code, "23") ||
		strings.HasPrefix(code, "22")
}

func classifyError(err error) error {
	if err == nil {
		return nil
	}

	switch {
	case errors.Is(err, ErrCommitUnknown):
		return err

	case errors.Is(err, context.Canceled):
		return err

	case errors.Is(err, context.DeadlineExceeded):
		return err

	case errors.Is(err, pgx.ErrNoRows):
		return ErrNotFound
	}

	pgErr := pgError(err)
	if pgErr == nil {
		return err
	}

	switch pgErr.Code {
	case "40003":
		return fmt.Errorf("%w: %w", ErrCommitUnknown, err)

	case "23505":
		return fmt.Errorf(
			"%w: unique constraint %s: %w",
			ErrInvariantViolation,
			pgErr.ConstraintName,
			err,
		)

	case "23502", "23503", "23514", "22003":
		return fmt.Errorf(
			"%w: SQLSTATE %s: %w",
			ErrInvariantViolation,
			pgErr.Code,
			err,
		)
	}

	if strings.HasPrefix(pgErr.Code, "08") ||
		pgErr.Code == "57P01" ||
		pgErr.Code == "57P02" ||
		pgErr.Code == "57P03" {
		return fmt.Errorf(
			"%w: %w",
			ErrStorageUnavailable,
			err,
		)
	}

	return err
}

func isOperationIDCollision(err error) bool {
	e := pgError(err)

	return e != nil &&
		e.Code == "23505" &&
		e.ConstraintName == "ledger_operations_pkey"
}

func expectRows(actual, expected int64) error {
	if actual != expected {
		return fmt.Errorf(
			"%w: expected %d affected rows, got %d",
			ErrInvariantViolation,
			expected,
			actual,
		)
	}

	return nil
}
