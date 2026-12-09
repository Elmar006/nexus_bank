package grpctransport

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	ledgerv1 "github.com/Elmar006/nexus-bank/api/gen/nexus/ledger/v1"
	"github.com/Elmar006/nexus-bank/services/ledger/internal/domain"
	"github.com/Elmar006/nexus-bank/services/ledger/internal/service"
)

var errInvalidStoredResult = errors.New(
	"invalid stored ledger result",
)

// uuidString uses a fixed 36-byte output buffer.
func uuidString[T ~[16]byte](id T) string {
	var out [36]byte

	hex.Encode(out[0:8], id[0:4])
	out[8] = '-'

	hex.Encode(out[9:13], id[4:6])
	out[13] = '-'

	hex.Encode(out[14:18], id[6:8])
	out[18] = '-'

	hex.Encode(out[19:23], id[8:10])
	out[23] = '-'

	hex.Encode(out[24:36], id[10:16])

	return string(out[:])
}

func optionalUUIDString[T ~[16]byte](id T) string {
	if id == (T{}) {
		return ""
	}

	return uuidString(id)
}

func protoTimestamp(
	value time.Time,
) (*timestamppb.Timestamp, error) {
	if value.IsZero() {
		return nil, errInvalidStoredResult
	}

	ts := timestamppb.New(value.UTC())

	if err := ts.CheckValid(); err != nil {
		return nil, err
	}

	return ts, nil
}

func protoMoney(
	value domain.Money,
	currency domain.Currency,
) *ledgerv1.Money {
	return &ledgerv1.Money{
		AmountMinor: value.Amount(),
		Currency:    string(currency),
	}
}

func protoAccount(
	account domain.Account,
) (*ledgerv1.Account, error) {
	s := account.Snapshot()

	if s.ID.IsZero() ||
		string(s.Currency) != currencyRUB {
		return nil, errInvalidStoredResult
	}

	var kind ledgerv1.AccountKind

	switch s.Kind {
	case domain.AccountCustomer:
		kind = ledgerv1.AccountKind_ACCOUNT_KIND_CUSTOMER

	case domain.AccountIssuance:
		kind = ledgerv1.AccountKind_ACCOUNT_KIND_ISSUANCE

	default:
		return nil, errInvalidStoredResult
	}

	var accountStatus ledgerv1.AccountStatus

	switch s.Status {
	case domain.AccountActive:
		accountStatus =
			ledgerv1.AccountStatus_ACCOUNT_STATUS_ACTIVE

	case domain.AccountBlocked:
		accountStatus =
			ledgerv1.AccountStatus_ACCOUNT_STATUS_BLOCKED

	default:
		return nil, errInvalidStoredResult
	}

	createdAt, err := protoTimestamp(s.CreatedAt)
	if err != nil {
		return nil, err
	}

	updatedAt, err := protoTimestamp(s.UpdatedAt)
	if err != nil {
		return nil, err
	}

	return &ledgerv1.Account{
		Id:      uuidString(s.ID),
		OwnerId: optionalUUIDString(s.OwnerID),

		Kind:   kind,
		Status: accountStatus,

		Balance: protoMoney(
			s.Balance,
			s.Currency,
		),

		PostingVersion: s.PostingVersion,
		StatusVersion:  s.StatusVersion,

		CreatedAt: createdAt,
		UpdatedAt: updatedAt,
	}, nil
}

func protoBalance(
	balance service.Balance,
) (*ledgerv1.Balance, error) {
	if balance.AccountID.IsZero() ||
		balance.PostingVersion < 0 ||
		string(balance.Currency) != currencyRUB {
		return nil, errInvalidStoredResult
	}

	updatedAt, err := protoTimestamp(
		balance.UpdatedAt,
	)

	if err != nil {
		return nil, err
	}

	return &ledgerv1.Balance{
		AccountId: uuidString(balance.AccountID),

		Amount: protoMoney(
			balance.Amount,
			balance.Currency,
		),

		PostingVersion: balance.PostingVersion,
		UpdatedAt:      updatedAt,
	}, nil
}

// These DTOs match the durable JSON payloads already
// persisted by PostgreSQL Persistence Engine.

type storedAccountResult struct {
	ID       string `json:"id"`
	OwnerID  string `json:"owner_id"`
	Kind     string `json:"kind"`
	Currency string `json:"currency"`
	Status   string `json:"status"`

	BalanceMinor   string `json:"balance_minor"`
	PostingVersion string `json:"posting_version"`
	StatusVersion  string `json:"status_version"`

	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

func decodeStoredAccount(
	data []byte,
) (domain.Account, error) {
	var result storedAccountResult

	if err := json.Unmarshal(data, &result); err != nil {
		return domain.Account{}, err
	}

	id, err := decodeUUID[domain.AccountID](result.ID)
	if err != nil {
		return domain.Account{}, err
	}

	var owner domain.PrincipalID

	if result.OwnerID != "" {
		owner, err = decodeUUID[domain.PrincipalID](
			result.OwnerID,
		)

		if err != nil {
			return domain.Account{}, err
		}
	}

	balance, err := strconv.ParseInt(
		result.BalanceMinor, 10, 64,
	)

	if err != nil {
		return domain.Account{}, err
	}

	postingVersion, err := strconv.ParseInt(
		result.PostingVersion, 10, 64,
	)

	if err != nil {
		return domain.Account{}, err
	}

	statusVersion, err := strconv.ParseInt(
		result.StatusVersion, 10, 64,
	)

	if err != nil {
		return domain.Account{}, err
	}

	return domain.RestoreAccount(
		domain.AccountState{
			ID:      id,
			OwnerID: owner,

			Kind:     domain.AccountKind(result.Kind),
			Currency: domain.Currency(result.Currency),
			Status:   domain.AccountStatus(result.Status),

			Balance: domain.NewMoney(balance),

			PostingVersion: postingVersion,
			StatusVersion:  statusVersion,

			CreatedAt: result.CreatedAt,
			UpdatedAt: result.UpdatedAt,
		},
	)
}

type storedPostingResult struct {
	OperationID string `json:"operation_id"`
	JournalID   string `json:"journal_id"`
	EventID     string `json:"event_id"`

	Kind     string `json:"kind"`
	Currency string `json:"currency"`

	SourceAccountID string `json:"source_account_id"`
	TargetAccountID string `json:"target_account_id"`

	AmountMinor string    `json:"amount_minor"`
	RecordedAt  time.Time `json:"recorded_at"`
}

func decodeStoredPosting(
	data []byte,
	expectedOperation domain.OperationID,
) (*ledgerv1.PostingResult, error) {
	var result storedPostingResult

	if err := json.Unmarshal(data, &result); err != nil {
		return nil, err
	}

	operationID, err := decodeUUID[domain.OperationID](
		result.OperationID,
	)

	if err != nil {
		return nil, err
	}

	if operationID != expectedOperation {
		return nil, errInvalidStoredResult
	}

	journalID, err := decodeUUID[domain.JournalID](
		result.JournalID,
	)

	if err != nil {
		return nil, err
	}

	eventID, err := decodeUUID[service.EventID](
		result.EventID,
	)

	if err != nil {
		return nil, err
	}

	sourceID, err := decodeUUID[domain.AccountID](
		result.SourceAccountID,
	)

	if err != nil {
		return nil, err
	}

	targetID, err := decodeUUID[domain.AccountID](
		result.TargetAccountID,
	)

	if err != nil {
		return nil, err
	}

	if sourceID == targetID ||
		result.Currency != currencyRUB {
		return nil, errInvalidStoredResult
	}

	amountMinor, err := strconv.ParseInt(
		result.AmountMinor, 10, 64,
	)

	if err != nil {
		return nil, err
	}

	amount := domain.NewMoney(amountMinor)

	if err := domain.ValidateOperationAmount(amount); err != nil {
		return nil, err
	}

	var kind ledgerv1.TransactionKind

	switch domain.TransactionKind(result.Kind) {
	case domain.TransactionTransfer:
		kind =
			ledgerv1.TransactionKind_TRANSACTION_KIND_TRANSFER

	case domain.TransactionDeposit:
		kind =
			ledgerv1.TransactionKind_TRANSACTION_KIND_DEPOSIT

	default:
		return nil, errInvalidStoredResult
	}

	recordedAt, err := protoTimestamp(
		result.RecordedAt,
	)

	if err != nil {
		return nil, err
	}

	return &ledgerv1.PostingResult{
		JournalId: uuidString(journalID),
		EventId:   uuidString(eventID),

		Kind: kind,

		SourceAccountId: uuidString(sourceID),
		TargetAccountId: uuidString(targetID),

		Amount: &ledgerv1.Money{
			AmountMinor: amountMinor,
			Currency:    currencyRUB,
		},

		RecordedAt: recordedAt,
	}, nil
}

func protoDecision(
	d service.Decision,
) (*ledgerv1.OperationDecision, error) {
	if d.OperationID.IsZero() ||
		d.Code == "" ||
		len(d.Code) > 128 {
		return nil, errInvalidStoredResult
	}

	decidedAt, err := protoTimestamp(d.DecidedAt)
	if err != nil {
		return nil, err
	}

	result := &ledgerv1.OperationDecision{
		OperationId: uuidString(d.OperationID),
		ReasonCode:  d.Code,
		DecidedAt:   decidedAt,
	}

	switch d.Outcome {
	case service.OutcomeRejected:
		result.Outcome =
			ledgerv1.Outcome_OUTCOME_REJECTED

		// No success payload for rejected operations.
		return result, nil

	case service.OutcomePosted:
		if d.Code != "POSTED" {
			return nil, errInvalidStoredResult
		}

		posting, err := decodeStoredPosting(
			d.Payload,
			d.OperationID,
		)

		if err != nil {
			return nil, err
		}

		result.Outcome =
			ledgerv1.Outcome_OUTCOME_POSTED

		result.Result =
			&ledgerv1.OperationDecision_Posting{
				Posting: posting,
			}

	case service.OutcomeSucceeded:
		switch d.Code {
		case "ACCOUNT_CREATED", "ACCOUNT_STATUS_SET":
		default:
			return nil, errInvalidStoredResult
		}

		account, err := decodeStoredAccount(d.Payload)
		if err != nil {
			return nil, err
		}

		value, err := protoAccount(account)
		if err != nil {
			return nil, err
		}

		result.Outcome =
			ledgerv1.Outcome_OUTCOME_SUCCEEDED

		result.Result =
			&ledgerv1.OperationDecision_Account{
				Account: value,
			}

	default:
		return nil, errInvalidStoredResult
	}

	return result, nil
}

func protoArchivedEvent(
	event service.ArchivedEvent,
) (*ledgerv1.ArchivedEvent, error) {
	if event.ID == (service.EventID{}) ||
		event.JournalID.IsZero() ||
		event.Type == "" ||
		event.SchemaVersion <= 0 ||
		len(event.Payload) == 0 {
		return nil, errInvalidStoredResult
	}

	createdAt, err := protoTimestamp(event.CreatedAt)
	if err != nil {
		return nil, err
	}

	return &ledgerv1.ArchivedEvent{
		EventId:   uuidString(event.ID),
		JournalId: uuidString(event.JournalID),

		EventType:     event.Type,
		SchemaVersion: event.SchemaVersion,

		// The repository owns an independent immutable payload.
		// No JSON re-encoding or defensive copy is required.
		EventJson: event.Payload,

		CreatedAt: createdAt,
	}, nil
}

// protoArchivePage uses byte-aware pagination.
//
// It can return fewer records than requested when the
// serialized response would exceed MaxSendMsgSize.
func protoArchivePage(
	page service.EventArchivePage,
	after service.EventID,
	maxBytes int,
) (*ledgerv1.ReadEventArchiveResponse, error) {
	result := &ledgerv1.ReadEventArchiveResponse{
		Events: make(
			[]*ledgerv1.ArchivedEvent,
			0,
			len(page.Events),
		),
	}

	// Reserve space for the next_cursor field:
	// tag + length prefix + canonical 36-byte UUID.
	budget := maxBytes -
		protowire.SizeTag(2) -
		protowire.SizeBytes(36)

	if budget <= 0 {
		return nil, errInvalidStoredResult
	}

	cursor := after

	for _, event := range page.Events {
		// Archive ordering must match PostgreSQL UUID ordering.
		if bytes.Compare(event.ID[:], cursor[:]) <= 0 {
			return nil, errInvalidStoredResult
		}

		// Avoid walking an oversized message with proto.Size.
		if len(event.Payload) > budget {
			if len(result.Events) == 0 {
				return nil, status.Error(
					codes.ResourceExhausted,
					"event exceeds archive response limit",
				)
			}

			break
		}

		value, err := protoArchivedEvent(event)
		if err != nil {
			return nil, err
		}

		size := proto.Size(value)

		fieldSize := protowire.SizeTag(1) +
			protowire.SizeBytes(size)

		if fieldSize > budget {
			if len(result.Events) == 0 {
				return nil, status.Error(
					codes.ResourceExhausted,
					"event exceeds archive response limit",
				)
			}

			break
		}

		result.Events = append(result.Events, value)
		budget -= fieldSize

		// Advance only past records actually returned.
		cursor = event.ID
	}

	result.NextCursor = optionalUUIDString(cursor)

	return result, nil
}
