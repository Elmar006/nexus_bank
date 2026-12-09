package service

import (
	"context"
	"errors"
)

var (
	ErrInvalidArgument = errors.New(
		"invalid argument",
	)

	ErrUnauthenticated = errors.New(
		"authentication required",
	)

	ErrPermissionDenied = errors.New(
		"permission denied",
	)

	ErrNotFound = errors.New(
		"resource not found",
	)

	ErrConflict = errors.New(
		"operation conflict",
	)

	ErrOverloaded = errors.New(
		"service overloaded",
	)

	ErrUnavailable = errors.New(
		"service temporarily unavailable",
	)

	ErrOutcomeUnknown = errors.New(
		"operation outcome unknown",
	)

	ErrInternal = errors.New(
		"internal service error",
	)
)

// Fault preserves the original error for internal diagnostics,
// while exposing only a sanitized application-level message.
type Fault struct {
	kind  error
	cause error
}

func (f *Fault) Error() string {
	return f.kind.Error()
}

func (f *Fault) Unwrap() []error {
	return []error{
		f.kind,
		f.cause,
	}
}

func (f *Fault) Cause() error {
	return f.cause
}

func Wrap(kind, cause error) error {
	if cause == nil {
		return kind
	}

	return &Fault{
		kind:  kind,
		cause: cause,
	}
}

// normalizeError is the final error boundary of Application Layer.
//
// Unknown outcome has priority over context cancellation.
// A canceled request can still have committed successfully.
func normalizeError(err error) error {
	if err == nil {
		return nil
	}

	switch {
	case errors.Is(err, ErrOutcomeUnknown):
		return Wrap(ErrOutcomeUnknown, err)

	case errors.Is(err, ErrInvalidArgument):
		return Wrap(ErrInvalidArgument, err)

	case errors.Is(err, ErrUnauthenticated):
		return Wrap(ErrUnauthenticated, err)

	case errors.Is(err, ErrPermissionDenied):
		return Wrap(ErrPermissionDenied, err)

	case errors.Is(err, ErrNotFound):
		return Wrap(ErrNotFound, err)

	case errors.Is(err, ErrConflict):
		return Wrap(ErrConflict, err)

	case errors.Is(err, ErrOverloaded):
		return Wrap(ErrOverloaded, err)

	case errors.Is(err, context.DeadlineExceeded):
		return Wrap(context.DeadlineExceeded, err)

	case errors.Is(err, context.Canceled):
		return Wrap(context.Canceled, err)

	case errors.Is(err, ErrUnavailable):
		return Wrap(ErrUnavailable, err)

	case errors.Is(err, ErrInternal):
		return Wrap(ErrInternal, err)

	default:
		return Wrap(ErrInternal, err)
	}
}
