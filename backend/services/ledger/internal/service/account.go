package service

import (
	"context"
	"errors"

	"github.com/Elmar006/nexus-bank/services/ledger/internal/domain"
)

func (s *Service) CreateAccount(
	ctx context.Context,
	caller Caller,
	cmd CreateAccountCommand,
) (Decision, error) {
	if err := caller.requireAny(capCreateAccount); err != nil {
		return Decision{}, err
	}

	if err := validateKey(cmd.IdempotencyKey); err != nil {
		return Decision{}, err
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

			id, err := s.nextID()
			if err != nil {
				return Decision{}, err
			}

			result, err := s.repo.CreateAccount(
				ctx,
				CreateAccountParams{
					Operation: operation,
					AccountID: domain.AccountID(id),
				},
			)

			if err != nil {
				return Decision{}, err
			}

			// Idempotent replay may return the original
			// operation ID instead of our newly generated ID.
			return validateDecision(
				result,
				OutcomeSucceeded,
				domain.OperationID{},
			)
		},
	)
}

// GetAccount exposes only authorized customer accounts.
//
// Missing and unauthorized resources have the same response,
// preventing ordinary users from enumerating foreign accounts.
func (s *Service) GetAccount(
	ctx context.Context,
	caller Caller,
	id domain.AccountID,
) (domain.Account, error) {
	if err := caller.requireAny(
		capReadOwnAccount | capReadCustomerAccount,
	); err != nil {
		return domain.Account{}, err
	}

	if id.IsZero() {
		return domain.Account{}, ErrInvalidArgument
	}

	return run(
		ctx,
		s,
		s.reads,
		func(ctx context.Context) (domain.Account, error) {
			account, err := s.repo.GetAccount(ctx, id)
			if err != nil {
				return domain.Account{}, err
			}

			if account.ID() != id {
				return domain.Account{}, ErrInternal
			}

			if !canReadAccount(caller, account) {
				return domain.Account{}, ErrNotFound
			}

			return account, nil
		},
	)
}

// GetBalance performs exactly one repository read.
//
// There is no balance cache in Application Layer:
// PostgreSQL Ledger is the authoritative source of truth.
func (s *Service) GetBalance(
	ctx context.Context,
	caller Caller,
	id domain.AccountID,
) (Balance, error) {
	account, err := s.GetAccount(ctx, caller, id)
	if err != nil {
		return Balance{}, err
	}

	state := account.Snapshot()

	return Balance{
		AccountID:      state.ID,
		Currency:       state.Currency,
		Amount:         state.Balance,
		PostingVersion: state.PostingVersion,
		UpdatedAt:      state.UpdatedAt,
	}, nil
}

func (s *Service) SetAccountStatus(
	ctx context.Context,
	caller Caller,
	cmd SetAccountStatusCommand,
) (Decision, error) {
	if err := caller.requireAny(
		capSetAccountStatus,
	); err != nil {
		return Decision{}, err
	}

	if cmd.AccountID.IsZero() ||
		cmd.ExpectedVersion < 0 {
		return Decision{}, ErrInvalidArgument
	}

	switch cmd.Status {
	case domain.AccountActive, domain.AccountBlocked:
	default:
		return Decision{}, ErrInvalidArgument
	}

	if err := validateKey(cmd.IdempotencyKey); err != nil {
		return Decision{}, err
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

			result, err := s.repo.SetAccountStatus(
				ctx,
				SetAccountStatusParams{
					Operation: operation,

					AccountID:       cmd.AccountID,
					ExpectedVersion: cmd.ExpectedVersion,
					Status:          cmd.Status,
				},
			)

			if err != nil {
				return Decision{}, err
			}

			return validateDecision(
				result,
				OutcomeSucceeded,
				domain.OperationID{},
			)
		},
	)
}

// CheckAccountAccess is an internal authorization operation
// used by Statement Service for a verified delegated user.
//
// It returns ownership information, not the account snapshot.
// Blocked accounts remain readable by their owners.
func (s *Service) CheckAccountAccess(
	ctx context.Context,
	caller Caller,
	id domain.AccountID,
) (bool, error) {
	if err := caller.requireAny(
		capCheckAccountAccess,
	); err != nil {
		return false, err
	}

	if id.IsZero() {
		return false, ErrInvalidArgument
	}

	return run(
		ctx,
		s,
		s.reads,
		func(ctx context.Context) (bool, error) {
			account, err := s.repo.GetAccount(ctx, id)

			if errors.Is(err, ErrNotFound) {
				return false, nil
			}

			if err != nil {
				return false, err
			}

			if account.ID() != id {
				return false, ErrInternal
			}

			return account.Kind() == domain.AccountCustomer &&
				account.OwnerID() == caller.actorID, nil
		},
	)
}
