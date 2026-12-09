package postgres

import (
	"context"
	"errors"
	"io"
	"net"

	"github.com/Elmar006/nexus-bank/services/ledger/internal/domain"
	"github.com/Elmar006/nexus-bank/services/ledger/internal/service"
)

type ServiceAdapter struct {
	store *Store
}

func NewServiceAdapter(store *Store) *ServiceAdapter {
	return &ServiceAdapter{
		store: store,
	}
}

// Compile-time interface verification.
var _ service.Repository = (*ServiceAdapter)(nil)

func toStorageIdentity(
	id service.OperationIdentity,
) OperationIdentity {
	return OperationIdentity{
		ID:             id.ID,
		ActorID:        id.ActorID,
		IdempotencyKey: id.IdempotencyKey,
	}
}

func toServiceDecision(
	d Decision,
	err error,
) (service.Decision, error) {
	if err != nil {
		return service.Decision{}, toServiceError(err)
	}

	return service.Decision{
		OperationID: d.OperationID,
		Outcome:     service.Outcome(d.Outcome),
		Code:        d.Code,

		// No additional JSON serialization.
		Payload:   d.Payload,
		DecidedAt: d.DecidedAt,
	}, nil
}

func toServiceError(err error) error {
	if err == nil {
		return nil
	}

	switch {
	case errors.Is(err, ErrCommitUnknown):
		return service.Wrap(
			service.ErrOutcomeUnknown,
			err,
		)

	case errors.Is(err, ErrNotFound):
		return service.Wrap(
			service.ErrNotFound,
			err,
		)

	case errors.Is(err, ErrIdempotencyConflict),
		errors.Is(err, ErrStaleVersion),
		errors.Is(err, ErrStaleLease):
		return service.Wrap(
			service.ErrConflict,
			err,
		)

	case errors.Is(err, ErrInvalidArgument):
		return service.Wrap(
			service.ErrInvalidArgument,
			err,
		)

	case errors.Is(err, context.Canceled):
		return service.Wrap(
			context.Canceled,
			err,
		)

	case errors.Is(err, context.DeadlineExceeded):
		return service.Wrap(
			context.DeadlineExceeded,
			err,
		)

	case errors.Is(err, ErrRetryExhausted),
		errors.Is(err, ErrStorageUnavailable):
		return service.Wrap(
			service.ErrUnavailable,
			err,
		)

	case errors.Is(err, ErrInvariantViolation):
		return service.Wrap(
			service.ErrInternal,
			err,
		)
	}

	switch sqlState(err) {
	case "40001", "40P01", "55P03", "57014":
		return service.Wrap(
			service.ErrUnavailable,
			err,
		)
	}

	var networkErr net.Error

	if errors.As(err, &networkErr) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) {
		return service.Wrap(
			service.ErrUnavailable,
			err,
		)
	}

	return service.Wrap(
		service.ErrInternal,
		err,
	)
}

func (a *ServiceAdapter) CreateAccount(
	ctx context.Context,
	p service.CreateAccountParams,
) (service.Decision, error) {
	return toServiceDecision(
		a.store.CreateAccount(
			ctx,
			CreateAccountRequest{
				Operation: toStorageIdentity(p.Operation),
				AccountID: p.AccountID,
			},
		),
	)
}

func (a *ServiceAdapter) GetAccount(
	ctx context.Context,
	id domain.AccountID,
) (domain.Account, error) {
	account, err := a.store.GetAccount(ctx, id)

	return account, toServiceError(err)
}

func (a *ServiceAdapter) SetAccountStatus(
	ctx context.Context,
	p service.SetAccountStatusParams,
) (service.Decision, error) {
	return toServiceDecision(
		a.store.SetAccountStatus(
			ctx,
			SetAccountStatusRequest{
				Operation: toStorageIdentity(p.Operation),

				AccountID:       p.AccountID,
				ExpectedVersion: p.ExpectedVersion,
				Status:          p.Status,
			},
		),
	)
}

func (a *ServiceAdapter) ExecutePosting(
	ctx context.Context,
	p service.PostingParams,
) (service.Decision, error) {
	return toServiceDecision(
		a.store.ExecutePosting(
			ctx,
			PostingRequest{
				Command:        p.Command,
				IdempotencyKey: p.IdempotencyKey,
				EventID:        EventID(p.EventID),
			},
		),
	)
}

// Restrict transfer reconciliation at SQL level.
//
// Existing operationByIDSQL already filters by actor and operation ID.
const transferOperationByIDSQL = operationByIDSQL + `
	AND kind = 'TRANSFER'
`

func (a *ServiceAdapter) GetOperation(
	ctx context.Context,
	q service.OperationLookup,
) (service.Decision, error) {
	if !q.TransferOnly {
		return toServiceDecision(
			a.store.GetOperation(
				ctx,
				q.OperationID,
				q.ActorID,
			),
		)
	}

	ctx, cancel := a.store.requestContext(ctx)
	defer cancel()

	record, err := scanOperation(
		a.store.pool.QueryRow(
			ctx,
			transferOperationByIDSQL,

			pgUUID(q.OperationID),
			pgUUID(q.ActorID),
		),
	)

	if err != nil {
		return service.Decision{}, toServiceError(err)
	}

	return toServiceDecision(
		record.Decision,
		nil,
	)
}

func (a *ServiceAdapter) AckEvent(
	ctx context.Context,
	id service.EventID,
	consumer service.Consumer,
) error {
	return toServiceError(
		a.store.AckEvent(
			ctx,
			EventID(id),
			Consumer(consumer),
		),
	)
}

func (a *ServiceAdapter) ReadEventArchive(
	ctx context.Context,
	after service.EventID,
	limit int,
) ([]service.ArchivedEvent, service.EventID, error) {
	events, cursor, err := a.store.ReadEventArchive(
		ctx,
		EventID(after),
		limit,
	)

	if err != nil {
		return nil, after, toServiceError(err)
	}

	if len(events) == 0 {
		return nil, service.EventID(cursor), nil
	}

	result := make(
		[]service.ArchivedEvent,
		len(events),
	)

	for i := range events {
		event := events[i]

		result[i] = service.ArchivedEvent{
			ID:        service.EventID(event.ID),
			JournalID: event.JournalID,

			Type:          event.Type,
			SchemaVersion: event.SchemaVersion,

			Payload:   event.Payload,
			CreatedAt: event.CreatedAt,
		}
	}

	return result, service.EventID(cursor), nil
}
