package service

import (
	"context"

	"github.com/Elmar006/nexus-bank/services/ledger/internal/domain"
)

// Must match the issuance account seeded by migration 000001.
//
// This identifier is never supplied by an external client.
func issuanceAccountID() domain.AccountID {
	return domain.AccountID{
		6:  0x40,
		8:  0x80,
		15: 0x01,
	}
}

func (s *Service) Deposit(
	ctx context.Context,
	caller Caller,
	cmd DepositCommand,
) (Decision, error) {
	if err := caller.requireAny(capDeposit); err != nil {
		return Decision{}, err
	}

	source := issuanceAccountID()

	if cmd.AccountID.IsZero() ||
		cmd.AccountID == source {
		return Decision{}, ErrInvalidArgument
	}

	if err := validateKey(cmd.IdempotencyKey); err != nil {
		return Decision{}, err
	}

	if err := domain.ValidateOperationAmount(
		cmd.Amount,
	); err != nil {
		return Decision{}, Wrap(
			ErrInvalidArgument,
			err,
		)
	}

	return run(
		ctx,
		s,
		s.writes,
		func(ctx context.Context) (Decision, error) {
			operation, err := s.newOperation(
				caller.actorID,
				cmd.IdempotencyKey,
			)

			if err != nil {
				return Decision{}, err
			}

			params, err := s.newPostingParams(
				operation,
				domain.TransactionDeposit,
				source,
				cmd.AccountID,
				cmd.Amount,
			)

			if err != nil {
				return Decision{}, err
			}

			result, err := s.repo.ExecutePosting(
				ctx,
				params,
			)

			if err != nil {
				return Decision{}, err
			}

			return validateDecision(
				result,
				OutcomePosted,
				domain.OperationID{},
			)
		},
	)
}
