package service

import (
	"encoding/json"
	"time"

	"github.com/Elmar006/nexus-bank/services/ledger/internal/domain"
)

type EventID [16]byte

type Consumer string

const (
	ConsumerStatement    Consumer = "statement-v1"
	ConsumerNotification Consumer = "notification-v1"
)

type Outcome string

const (
	OutcomePosted    Outcome = "POSTED"
	OutcomeRejected  Outcome = "REJECTED"
	OutcomeSucceeded Outcome = "SUCCEEDED"
)

// Decision is the durable result of a command.
//
// REJECTED represents a committed business rejection,
// not an infrastructure failure.
type Decision struct {
	OperationID domain.OperationID
	Outcome     Outcome
	Code        string
	Payload     json.RawMessage
	DecidedAt   time.Time
}

func (d Decision) Successful() bool {
	return d.Outcome == OutcomePosted ||
		d.Outcome == OutcomeSucceeded
}

func (d Decision) Rejected() bool {
	return d.Outcome == OutcomeRejected
}

func (d Decision) Terminal() bool {
	return d.Successful() || d.Rejected()
}

type CreateAccountCommand struct {
	IdempotencyKey string
}

type SetAccountStatusCommand struct {
	AccountID       domain.AccountID
	ExpectedVersion int64
	Status          domain.AccountStatus
	IdempotencyKey  string
}

type ExecuteTransferCommand struct {
	// Stable identity assigned by Transfer Service.
	TransferID domain.OperationID

	// Actor of the previously accepted durable transfer.
	ActorID domain.PrincipalID

	SourceAccountID domain.AccountID
	TargetAccountID domain.AccountID

	Amount domain.Money
}

type DepositCommand struct {
	AccountID      domain.AccountID
	Amount         domain.Money
	IdempotencyKey string
}

type GetOperationQuery struct {
	OperationID domain.OperationID

	// Only authenticated Transfer Service may supply this field.
	// Other callers derive ActorID from their authenticated identity.
	ActorID domain.PrincipalID
}

type Balance struct {
	AccountID      domain.AccountID
	Currency       domain.Currency
	Amount         domain.Money
	PostingVersion int64
	UpdatedAt      time.Time
}

type ArchivedEvent struct {
	ID        EventID
	JournalID domain.JournalID

	Type          string
	SchemaVersion int32
	Payload       json.RawMessage

	CreatedAt time.Time
}

type EventArchiveQuery struct {
	After EventID
	Limit int
}

type EventArchivePage struct {
	Events     []ArchivedEvent
	NextCursor EventID
}
