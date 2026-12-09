package grpctransport

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	ledgerv1 "github.com/Elmar006/nexus-bank/api/gen/nexus/ledger/v1"
	"github.com/Elmar006/nexus-bank/services/ledger/internal/domain"
	"github.com/Elmar006/nexus-bank/services/ledger/internal/service"
)

type Application interface {
	CreateAccount(
		context.Context,
		service.Caller,
		service.CreateAccountCommand,
	) (service.Decision, error)

	GetAccount(
		context.Context,
		service.Caller,
		domain.AccountID,
	) (domain.Account, error)

	GetBalance(
		context.Context,
		service.Caller,
		domain.AccountID,
	) (service.Balance, error)

	SetAccountStatus(
		context.Context,
		service.Caller,
		service.SetAccountStatusCommand,
	) (service.Decision, error)

	ExecuteTransfer(
		context.Context,
		service.Caller,
		service.ExecuteTransferCommand,
	) (service.Decision, error)

	Deposit(
		context.Context,
		service.Caller,
		service.DepositCommand,
	) (service.Decision, error)

	GetOperation(
		context.Context,
		service.Caller,
		service.GetOperationQuery,
	) (service.Decision, error)

	CheckAccountAccess(
		context.Context,
		service.Caller,
		domain.AccountID,
	) (bool, error)

	AckEvent(
		context.Context,
		service.Caller,
		service.EventID,
	) error

	ReadEventArchive(
		context.Context,
		service.Caller,
		service.EventArchiveQuery,
	) (service.EventArchivePage, error)
}

type Handler struct {
	ledgerv1.UnimplementedLedgerServiceServer

	app Application

	archiveResponseLimit int
}

func newHandler(
	app Application,
	archiveResponseLimit int,
) *Handler {
	return &Handler{
		app:                  app,
		archiveResponseLimit: archiveResponseLimit,
	}
}

var _ Application = (*service.Service)(nil)

var _ ledgerv1.LedgerServiceServer = (*Handler)(nil)

func mapWriteDecision(
	d service.Decision,
	err error,
) (*ledgerv1.OperationDecision, error) {
	if err != nil {
		return nil, rpcError(err)
	}

	result, err := protoDecision(d)

	if err != nil {
		return nil, writeResultError()
	}

	return result, nil
}

// ============================================================
// ACCOUNT CREATION
// ============================================================

func (h *Handler) CreateAccount(
	ctx context.Context,
	req *ledgerv1.CreateAccountRequest,
) (*ledgerv1.CreateAccountResponse, error) {
	caller, err := callerFromContext(ctx)
	if err != nil {
		return nil, err
	}

	if req == nil {
		return nil, invalidField("request")
	}

	key := req.GetIdempotencyKey()

	if err := validateIdempotencyKey(key); err != nil {
		return nil, err
	}

	decision, err := mapWriteDecision(
		h.app.CreateAccount(
			ctx,
			caller,
			service.CreateAccountCommand{
				IdempotencyKey: key,
			},
		),
	)

	if err != nil {
		return nil, err
	}

	return &ledgerv1.CreateAccountResponse{
		Decision: decision,
	}, nil
}

// ============================================================
// ACCOUNT READ
// ============================================================

func (h *Handler) GetAccount(
	ctx context.Context,
	req *ledgerv1.GetAccountRequest,
) (*ledgerv1.GetAccountResponse, error) {
	caller, err := callerFromContext(ctx)
	if err != nil {
		return nil, err
	}

	if req == nil {
		return nil, invalidField("request")
	}

	id, err := parseID[domain.AccountID](
		req.GetAccountId(),
		"account_id",
	)

	if err != nil {
		return nil, err
	}

	account, err := h.app.GetAccount(
		ctx,
		caller,
		id,
	)

	if err != nil {
		return nil, rpcError(err)
	}

	result, err := protoAccount(account)

	if err != nil {
		return nil, readResultError()
	}

	return &ledgerv1.GetAccountResponse{
		Account: result,
	}, nil
}

// ============================================================
// BALANCE READ
// ============================================================

func (h *Handler) GetBalance(
	ctx context.Context,
	req *ledgerv1.GetBalanceRequest,
) (*ledgerv1.GetBalanceResponse, error) {
	caller, err := callerFromContext(ctx)
	if err != nil {
		return nil, err
	}

	if req == nil {
		return nil, invalidField("request")
	}

	id, err := parseID[domain.AccountID](
		req.GetAccountId(),
		"account_id",
	)

	if err != nil {
		return nil, err
	}

	balance, err := h.app.GetBalance(
		ctx,
		caller,
		id,
	)

	if err != nil {
		return nil, rpcError(err)
	}

	result, err := protoBalance(balance)

	if err != nil {
		return nil, readResultError()
	}

	return &ledgerv1.GetBalanceResponse{
		Balance: result,
	}, nil
}

// ============================================================
// ACCOUNT STATUS
// ============================================================

func (h *Handler) SetAccountStatus(
	ctx context.Context,
	req *ledgerv1.SetAccountStatusRequest,
) (*ledgerv1.SetAccountStatusResponse, error) {
	caller, err := callerFromContext(ctx)
	if err != nil {
		return nil, err
	}

	if req == nil {
		return nil, invalidField("request")
	}

	id, err := parseID[domain.AccountID](
		req.GetAccountId(),
		"account_id",
	)

	if err != nil {
		return nil, err
	}

	// A missing version is not equivalent to version zero.
	if req.ExpectedStatusVersion == nil ||
		req.GetExpectedStatusVersion() < 0 {
		return nil, invalidField(
			"expected_status_version",
		)
	}

	nextStatus, err := parseAccountStatus(
		req.GetStatus(),
	)

	if err != nil {
		return nil, err
	}

	key := req.GetIdempotencyKey()

	if err := validateIdempotencyKey(key); err != nil {
		return nil, err
	}

	decision, err := mapWriteDecision(
		h.app.SetAccountStatus(
			ctx,
			caller,
			service.SetAccountStatusCommand{
				AccountID: id,

				ExpectedVersion: req.GetExpectedStatusVersion(),

				Status:         nextStatus,
				IdempotencyKey: key,
			},
		),
	)

	if err != nil {
		return nil, err
	}

	return &ledgerv1.SetAccountStatusResponse{
		Decision: decision,
	}, nil
}

// ============================================================
// TRANSFER EXECUTION
// ============================================================

func (h *Handler) ExecuteTransfer(
	ctx context.Context,
	req *ledgerv1.ExecuteTransferRequest,
) (*ledgerv1.ExecuteTransferResponse, error) {
	caller, err := callerFromContext(ctx)
	if err != nil {
		return nil, err
	}

	if req == nil {
		return nil, invalidField("request")
	}

	transferID, err := parseID[domain.OperationID](
		req.GetTransferId(),
		"transfer_id",
	)

	if err != nil {
		return nil, err
	}

	actorID, err := parseID[domain.PrincipalID](
		req.GetActorId(),
		"actor_id",
	)

	if err != nil {
		return nil, err
	}

	sourceID, err := parseID[domain.AccountID](
		req.GetSourceAccountId(),
		"source_account_id",
	)

	if err != nil {
		return nil, err
	}

	targetID, err := parseID[domain.AccountID](
		req.GetTargetAccountId(),
		"target_account_id",
	)

	if err != nil {
		return nil, err
	}

	if sourceID == targetID {
		return nil, status.Error(
			codes.InvalidArgument,
			"source and target accounts must differ",
		)
	}

	amount, err := parseMoney(req.GetAmount())

	if err != nil {
		return nil, err
	}

	decision, err := mapWriteDecision(
		h.app.ExecuteTransfer(
			ctx,
			caller,
			service.ExecuteTransferCommand{
				TransferID: transferID,
				ActorID:    actorID,

				SourceAccountID: sourceID,
				TargetAccountID: targetID,

				Amount: amount,
			},
		),
	)

	if err != nil {
		return nil, err
	}

	return &ledgerv1.ExecuteTransferResponse{
		Decision: decision,
	}, nil
}

// ============================================================
// VIRTUAL ISSUANCE
// ============================================================

func (h *Handler) Deposit(
	ctx context.Context,
	req *ledgerv1.DepositRequest,
) (*ledgerv1.DepositResponse, error) {
	caller, err := callerFromContext(ctx)
	if err != nil {
		return nil, err
	}

	if req == nil {
		return nil, invalidField("request")
	}

	id, err := parseID[domain.AccountID](
		req.GetAccountId(),
		"account_id",
	)

	if err != nil {
		return nil, err
	}

	amount, err := parseMoney(req.GetAmount())

	if err != nil {
		return nil, err
	}

	key := req.GetIdempotencyKey()

	if err := validateIdempotencyKey(key); err != nil {
		return nil, err
	}

	decision, err := mapWriteDecision(
		h.app.Deposit(
			ctx,
			caller,
			service.DepositCommand{
				AccountID:      id,
				Amount:         amount,
				IdempotencyKey: key,
			},
		),
	)

	if err != nil {
		return nil, err
	}

	return &ledgerv1.DepositResponse{
		Decision: decision,
	}, nil
}

// ============================================================
// DURABLE OPERATION LOOKUP
// ============================================================

func (h *Handler) GetOperation(
	ctx context.Context,
	req *ledgerv1.GetOperationRequest,
) (*ledgerv1.GetOperationResponse, error) {
	caller, err := callerFromContext(ctx)
	if err != nil {
		return nil, err
	}

	if req == nil {
		return nil, invalidField("request")
	}

	id, err := parseID[domain.OperationID](
		req.GetOperationId(),
		"operation_id",
	)

	if err != nil {
		return nil, err
	}

	query := service.GetOperationQuery{
		OperationID: id,
	}

	if caller.Peer() == service.PeerTransfer {
		if req.ActorId == nil {
			return nil, invalidField("actor_id")
		}

		actorID, err := parseID[domain.PrincipalID](
			req.GetActorId(),
			"actor_id",
		)

		if err != nil {
			return nil, err
		}

		query.ActorID = actorID
	} else if req.ActorId != nil {
		// External user identity comes from the
		// verified JWT, not the request body.
		return nil, invalidField("actor_id")
	}

	decision, err := h.app.GetOperation(
		ctx,
		caller,
		query,
	)

	if err != nil {
		return nil, rpcError(err)
	}

	result, err := protoDecision(decision)

	if err != nil {
		return nil, readResultError()
	}

	return &ledgerv1.GetOperationResponse{
		Decision: result,
	}, nil
}

// ============================================================
// DELEGATED ACCOUNT ACCESS
// ============================================================

func (h *Handler) CheckAccountAccess(
	ctx context.Context,
	req *ledgerv1.CheckAccountAccessRequest,
) (*ledgerv1.CheckAccountAccessResponse, error) {
	caller, err := callerFromContext(ctx)
	if err != nil {
		return nil, err
	}

	if req == nil {
		return nil, invalidField("request")
	}

	id, err := parseID[domain.AccountID](
		req.GetAccountId(),
		"account_id",
	)

	if err != nil {
		return nil, err
	}

	allowed, err := h.app.CheckAccountAccess(
		ctx,
		caller,
		id,
	)

	if err != nil {
		return nil, rpcError(err)
	}

	return &ledgerv1.CheckAccountAccessResponse{
		Allowed: allowed,
	}, nil
}

// ============================================================
// DURABLE EVENT ACKNOWLEDGMENT
// ============================================================

func (h *Handler) AckEvent(
	ctx context.Context,
	req *ledgerv1.AckEventRequest,
) (*ledgerv1.AckEventResponse, error) {
	caller, err := callerFromContext(ctx)
	if err != nil {
		return nil, err
	}

	if req == nil {
		return nil, invalidField("request")
	}

	id, err := parseID[service.EventID](
		req.GetEventId(),
		"event_id",
	)

	if err != nil {
		return nil, err
	}

	// Consumer identity is derived inside Application Layer.
	if err := h.app.AckEvent(ctx, caller, id); err != nil {
		return nil, rpcError(err)
	}

	return &ledgerv1.AckEventResponse{}, nil
}

// ============================================================
// IMMUTABLE EVENT ARCHIVE
// ============================================================

func (h *Handler) ReadEventArchive(
	ctx context.Context,
	req *ledgerv1.ReadEventArchiveRequest,
) (*ledgerv1.ReadEventArchiveResponse, error) {
	caller, err := callerFromContext(ctx)
	if err != nil {
		return nil, err
	}

	if req == nil {
		return nil, invalidField("request")
	}

	limit := req.GetLimit()

	if err := validateArchiveLimit(limit); err != nil {
		return nil, err
	}

	var after service.EventID

	if raw := req.GetAfterEventId(); raw != "" {
		after, err = parseID[service.EventID](
			raw,
			"after_event_id",
		)

		if err != nil {
			return nil, err
		}
	}

	page, err := h.app.ReadEventArchive(
		ctx,
		caller,
		service.EventArchiveQuery{
			After: after,
			Limit: int(limit),
		},
	)

	if err != nil {
		return nil, rpcError(err)
	}

	result, err := protoArchivePage(
		page,
		after,
		h.archiveResponseLimit,
	)

	if err != nil {
		if status.Code(err) == codes.ResourceExhausted {
			return nil, err
		}

		return nil, readResultError()
	}

	return result, nil
}
