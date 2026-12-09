package domain

import "time"

type OperationID [16]byte

func (id OperationID) IsZero() bool { return id == OperationID{} }

type TransactionKind string

const (
	TransactionTransfer TransactionKind = "TRANSFER"
	TransactionDeposit  TransactionKind = "DEPOSIT"
)

// TransactionState is the journal plus its exact two entries. A fixed array
// encodes cardinality in the type and avoids allocating a variable-length slice.
type TransactionState struct {
	ID              JournalID
	OperationID     OperationID
	Kind            TransactionKind
	Currency        Currency
	Amount          Money
	SourceAccountID AccountID
	TargetAccountID AccountID
	RecordedAt      time.Time
	Entries         [2]Entry
}

type Transaction struct{ state TransactionState }

// RestoreTransaction validates a journal read from durable storage. It verifies
// exact signed amounts, distinct accounts, journal identity and currency.
// It cannot prove historical ownership, balance, or DB uniqueness by itself.
func RestoreTransaction(s TransactionState) (Transaction, error) {
	if s.ID.IsZero() || s.OperationID.IsZero() || s.SourceAccountID.IsZero() || s.TargetAccountID.IsZero() {
		return Transaction{}, ErrInvalidID
	}
	if s.SourceAccountID == s.TargetAccountID {
		return Transaction{}, ErrSameAccount
	}
	if !validTransactionKind(s.Kind) {
		return Transaction{}, ErrInvalidTransactionKind
	}
	if s.Currency != CurrencyRUB {
		return Transaction{}, ErrInvalidCurrency
	}
	if err := ValidateOperationAmount(s.Amount); err != nil {
		return Transaction{}, err
	}
	if s.RecordedAt.IsZero() {
		return Transaction{}, ErrInvalidTimestamp
	}
	for _, e := range s.Entries {
		if err := validateEntry(e.state); err != nil {
			return Transaction{}, err
		}
		if e.JournalID() != s.ID || e.Currency() != s.Currency || !e.RecordedAt().Equal(s.RecordedAt) {
			return Transaction{}, ErrInvalidEntry
		}
	}
	// SQL row order is not an invariant. Canonicalize source before target.
	if s.Entries[0].AccountID() == s.TargetAccountID {
		s.Entries[0], s.Entries[1] = s.Entries[1], s.Entries[0]
	}
	if s.Entries[0].AccountID() != s.SourceAccountID || s.Entries[1].AccountID() != s.TargetAccountID {
		return Transaction{}, ErrInvalidEntry
	}
	// Because amount > 0 and bounded, negation here is safe. Exact opposites
	// imply a zero sum without a generic summation or overflow risk.
	if s.Entries[0].Delta().Amount() != -s.Amount.Amount() || s.Entries[1].Delta() != s.Amount {
		return Transaction{}, ErrUnbalancedTransaction
	}
	s.RecordedAt = s.RecordedAt.UTC()
	return Transaction{state: s}, nil
}

func (t Transaction) Snapshot() TransactionState { return t.state }
func (t Transaction) ID() JournalID              { return t.state.ID }
func (t Transaction) OperationID() OperationID   { return t.state.OperationID }
func (t Transaction) Entries() [2]Entry          { return t.state.Entries }

func validTransactionKind(k TransactionKind) bool {
	return k == TransactionTransfer || k == TransactionDeposit
}

// PostingCommand is supplied by a trusted application use case. The caller
// generates stable IDs, authenticates ActorID, and authorizes operator deposits.
// A client must never be allowed to set the actor or issuance source arbitrarily.
type PostingCommand struct {
	JournalID       JournalID
	OperationID     OperationID
	ActorID         PrincipalID
	Kind            TransactionKind
	SourceAccountID AccountID
	TargetAccountID AccountID
	Amount          Money
	RecordedAt      time.Time
}

// Posting describes a proposed journal and the next account snapshots. It is
// NOT proof of commit. Persist everything plus outbox and operation outcome in
// ONE PostgreSQL transaction, or persist none of it.
type Posting struct {
	Transaction Transaction
	Source      Account
	Target      Account
}

// PlanPosting is pure: O(1) in the number of accounts and entries; no I/O,
// shared mutable state, locks, clock reads, randomness or external dependencies.
// Preconditions at the application boundary: durable idempotency reserved,
// both accounts loaded under ordered FOR UPDATE locks, operator authorized for
// DEPOSIT. Repeating this function is not durable idempotency.
func PlanPosting(cmd PostingCommand, source, target Account) (Posting, error) {
	if cmd.JournalID.IsZero() || cmd.OperationID.IsZero() || cmd.ActorID.IsZero() {
		return Posting{}, ErrInvalidID
	}
	if _, _, err := OrderAccountIDs(cmd.SourceAccountID, cmd.TargetAccountID); err != nil {
		return Posting{}, err
	}
	if !validTransactionKind(cmd.Kind) {
		return Posting{}, ErrInvalidTransactionKind
	}
	if err := ValidateOperationAmount(cmd.Amount); err != nil {
		return Posting{}, err
	}
	if cmd.RecordedAt.IsZero() {
		return Posting{}, ErrInvalidTimestamp
	}
	if source.ID() != cmd.SourceAccountID || target.ID() != cmd.TargetAccountID {
		return Posting{}, ErrAccountMismatch
	}
	if err := validateAccountState(source.state); err != nil {
		return Posting{}, err
	}
	if err := validateAccountState(target.state); err != nil {
		return Posting{}, err
	}
	switch cmd.Kind {
	case TransactionTransfer:
		if source.Kind() != AccountCustomer || target.Kind() != AccountCustomer {
			return Posting{}, ErrInvalidAccountKind
		}
		if source.OwnerID() != cmd.ActorID {
			return Posting{}, ErrAccountOwnership
		}
	case TransactionDeposit:
		if source.Kind() != AccountIssuance || target.Kind() != AccountCustomer {
			return Posting{}, ErrInvalidAccountKind
		}
	}
	if source.Status() != AccountActive || target.Status() != AccountActive {
		return Posting{}, ErrAccountBlocked
	}
	at := cmd.RecordedAt.UTC()
	// Safe because ValidateOperationAmount has bounded the positive amount.
	debit := NewMoney(-cmd.Amount.Amount())
	nextSource, err := source.applyPosting(debit, at)
	if err != nil {
		return Posting{}, err
	}
	nextTarget, err := target.applyPosting(cmd.Amount, at)
	if err != nil {
		return Posting{}, err
	}
	// Both snapshots are values. A target-side error cannot modify source.
	a := Entry{state: EntryState{
		JournalID: cmd.JournalID, AccountID: source.ID(), Currency: CurrencyRUB,
		Delta: debit, AccountVersion: nextSource.PostingVersion(), RecordedAt: at,
	}}
	b := Entry{state: EntryState{
		JournalID: cmd.JournalID, AccountID: target.ID(), Currency: CurrencyRUB,
		Delta: cmd.Amount, AccountVersion: nextTarget.PostingVersion(), RecordedAt: at,
	}}
	// All invariants were established above, by construction. No second full
	// validation pass is necessary on this trusted construction path.
	journal := Transaction{state: TransactionState{
		ID: cmd.JournalID, OperationID: cmd.OperationID, Kind: cmd.Kind,
		Currency: CurrencyRUB, Amount: cmd.Amount, SourceAccountID: source.ID(),
		TargetAccountID: target.ID(), RecordedAt: at, Entries: [2]Entry{a, b},
	}}
	return Posting{Transaction: journal, Source: nextSource, Target: nextTarget}, nil
}
