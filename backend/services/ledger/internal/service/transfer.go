package service

import (
	"context"

	"github.com/Elmar006/nexus-bank/services/ledger/internal/domain"
)

func (s *Service) ExecuteTransfer(
	ctx context.Context,
	caller Caller,
	cmd ExecuteTransferCommand,
) (Decision, error) {
	if err := caller.requireAny(
		capExecuteTransfer,
	); err != nil {
		return Decision{}, err
	}

	if cmd.TransferID.IsZero() ||
		cmd.ActorID.IsZero() ||
		cmd.SourceAccountID.IsZero() ||
		cmd.TargetAccountID.IsZero() {
		return Decision{}, ErrInvalidArgument
	}

	if cmd.SourceAccountID == cmd.TargetAccountID {
		return Decision{}, ErrInvalidArgument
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
			// Never generate a replacement OperationID for a transfer.
			// TransferID is inherited from the upstream durable command.
			identity := OperationIdentity{
				ID:      cmd.TransferID,
				ActorID: cmd.ActorID,

				// PostgreSQL repository derives the canonical
				// idempotency key from the transfer UUID.
				IdempotencyKey: "",
			}

			params, err := s.newPostingParams(
				identity,
				domain.TransactionTransfer,
				cmd.SourceAccountID,
				cmd.TargetAccountID,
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
				// No application-level retry.
				//
				// ErrOutcomeUnknown must propagate to Transfer Service.
				// The same TransferID must be reused during reconciliation.
				return Decision{}, err
			}

			return validateDecision(
				result,
				OutcomePosted,
				cmd.TransferID,
			)
		},
	)
}

// newPostingParams prepares identifiers before the repository
// starts its database transaction and retry loop.
//
// Journal and event IDs remain stable across repository retries.
func (s *Service) newPostingParams(
	identity OperationIdentity,
	kind domain.TransactionKind,
	source domain.AccountID,
	target domain.AccountID,
	amount domain.Money,
) (PostingParams, error) {
	journalID, err := s.nextID()
	if err != nil {
		return PostingParams{}, err
	}

	eventID, err := s.nextID()
	if err != nil {
		return PostingParams{}, err
	}

	return PostingParams{
		Command: domain.PostingCommand{
			OperationID: identity.ID,
			JournalID:   domain.JournalID(journalID),
			ActorID:     identity.ActorID,

			Kind: kind,

			SourceAccountID: source,
			TargetAccountID: target,
			Amount:          amount,

			// RecordedAt is assigned inside the repository
			// after both account locks have been acquired.
		},

		IdempotencyKey: identity.IdempotencyKey,
		EventID:        EventID(eventID),
	}, nil
}
