package grpctransport

import (
	"context"
	"errors"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Elmar006/nexus-bank/services/ledger/internal/service"
)

func rpcError(err error) error {
	if err == nil {
		return nil
	}

	switch {
	// Must be checked before context errors.
	// An expired deadline does not prove transaction rollback.
	case errors.Is(err, service.ErrOutcomeUnknown):
		return detailedStatus(
			codes.Unavailable,
			"operation outcome unknown",
			"OUTCOME_UNKNOWN",
		)

	case errors.Is(err, service.ErrInvalidArgument):
		return status.Error(
			codes.InvalidArgument,
			"invalid request",
		)

	case errors.Is(err, service.ErrUnauthenticated):
		return status.Error(
			codes.Unauthenticated,
			"authentication required",
		)

	case errors.Is(err, service.ErrPermissionDenied):
		return status.Error(
			codes.PermissionDenied,
			"permission denied",
		)

	case errors.Is(err, service.ErrNotFound):
		return status.Error(
			codes.NotFound,
			"resource not found",
		)

	case errors.Is(err, service.ErrConflict):
		return detailedStatus(
			codes.AlreadyExists,
			"operation conflict",
			"OPERATION_CONFLICT",
		)

	case errors.Is(err, service.ErrOverloaded):
		return detailedStatus(
			codes.ResourceExhausted,
			"service overloaded",
			"SERVICE_OVERLOADED",
		)

	case errors.Is(err, service.ErrInternal):
		return status.Error(
			codes.Internal,
			"internal service error",
		)

	case errors.Is(err, context.Canceled):
		return status.Error(
			codes.Canceled,
			"request canceled",
		)

	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(
			codes.DeadlineExceeded,
			"request deadline exceeded",
		)

	case errors.Is(err, service.ErrUnavailable):
		return status.Error(
			codes.Unavailable,
			"service temporarily unavailable",
		)

	default:
		return status.Error(
			codes.Internal,
			"internal service error",
		)
	}
}

func detailedStatus(
	code codes.Code,
	message string,
	reason string,
) error {
	base := status.New(code, message)

	detailed, err := base.WithDetails(
		&errdetails.ErrorInfo{
			Reason: reason,
			Domain: "nexus.ledger",
		},
	)

	if err != nil {
		return base.Err()
	}

	return detailed.Err()
}

// A mapping error after a successful write does not mean
// the financial transaction was rolled back.
//
// The client must recover the durable result using the
// original operation identity or idempotency key.
func writeResultError() error {
	return detailedStatus(
		codes.Unavailable,
		"durable operation result unavailable",
		"OUTCOME_UNKNOWN",
	)
}

func readResultError() error {
	return status.Error(
		codes.Internal,
		"stored result unavailable",
	)
}
