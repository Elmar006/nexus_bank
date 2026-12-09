package service

import (
	"context"

	"github.com/Elmar006/nexus-bank/services/ledger/internal/domain"
)

func (s *Service) GetOperation(
	ctx context.Context,
	caller Caller,
	query GetOperationQuery,
) (Decision, error) {
	if err := caller.requireAny(
		capReadOwnOperation | capReadTransferOperation,
	); err != nil {
		return Decision{}, err
	}

	if query.OperationID.IsZero() {
		return Decision{}, ErrInvalidArgument
	}

	var lookup OperationLookup

	lookup.OperationID = query.OperationID

	switch {
	case caller.hasAny(capReadTransferOperation):
		// Transfer Service queries results using the actor
		// stored in its previously accepted durable command.
		if query.ActorID.IsZero() {
			return Decision{}, ErrInvalidArgument
		}

		lookup.ActorID = query.ActorID
		lookup.TransferOnly = true

	default:
		// Gateway callers cannot supply a different actor.
		if !query.ActorID.IsZero() {
			return Decision{}, ErrInvalidArgument
		}

		lookup.ActorID = caller.actorID
		lookup.TransferOnly = false
	}

	return run(
		ctx,
		s,
		s.reads,
		func(ctx context.Context) (Decision, error) {
			result, err := s.repo.GetOperation(
				ctx,
				lookup,
			)

			if err != nil {
				return Decision{}, err
			}

			expected := Outcome("")

			if lookup.TransferOnly {
				expected = OutcomePosted
			}

			return validateDecision(
				result,
				expected,
				query.OperationID,
			)
		},
	)
}

// Compile-time documentation of the identity used by reconciliation.
var _ domain.OperationID = domain.OperationID{}
