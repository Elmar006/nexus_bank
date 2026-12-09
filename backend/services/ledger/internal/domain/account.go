package domain

import (
	"bytes"
	"math"
	"time"
)

// Fixed-width, comparable UUID values. The all-zero UUID is reserved for
// absence. Generation, textual parsing and PostgreSQL encoding belong to adapters.
type AccountID [16]byte
type PrincipalID [16]byte

func (id AccountID) IsZero() bool   { return id == AccountID{} }
func (id PrincipalID) IsZero() bool { return id == PrincipalID{} }

// OrderAccountIDs defines the same unsigned bytewise total order for every
// transfer. The repository must actually acquire row locks in that order.
// Ordering values here alone does not acquire any database locks.
func OrderAccountIDs(a, b AccountID) (first, second AccountID, err error) {
	if a.IsZero() || b.IsZero() {
		return AccountID{}, AccountID{}, ErrInvalidID
	}
	if a == b {
		return AccountID{}, AccountID{}, ErrSameAccount
	}
	if bytes.Compare(a[:], b[:]) < 0 {
		return a, b, nil
	}
	return b, a, nil
}

type AccountKind string

const (
	AccountCustomer AccountKind = "CUSTOMER"
	AccountIssuance AccountKind = "ISSUANCE"
)

type AccountStatus string

const (
	AccountActive  AccountStatus = "ACTIVE"
	AccountBlocked AccountStatus = "BLOCKED"
)

// AccountState is a value DTO for repository hydration and persistence.
// A zero OwnerID denotes SQL NULL for an issuance account only.
type AccountState struct {
	ID             AccountID
	OwnerID        PrincipalID
	Kind           AccountKind
	Currency       Currency
	Status         AccountStatus
	Balance        Money
	PostingVersion int64
	StatusVersion  int64
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

// Account is an immutable snapshot. It is not a concurrent shared balance.
// A snapshot used to plan a posting must have been read under a DB row lock.
type Account struct{ state AccountState }

func NewAccount(id AccountID, owner PrincipalID, kind AccountKind, now time.Time) (Account, error) {
	return RestoreAccount(AccountState{
		ID: id, OwnerID: owner, Kind: kind, Currency: CurrencyRUB,
		Status: AccountActive, CreatedAt: now, UpdatedAt: now,
	})
}

// RestoreAccount validates local invariants. Reconciliation of the balance
// against historical entries is a persistence-layer responsibility.
func RestoreAccount(s AccountState) (Account, error) {
	if err := validateAccountState(s); err != nil {
		return Account{}, err
	}
	s.CreatedAt, s.UpdatedAt = s.CreatedAt.UTC(), s.UpdatedAt.UTC()
	return Account{state: s}, nil
}

func (a Account) Snapshot() AccountState { return a.state }
func (a Account) ID() AccountID          { return a.state.ID }
func (a Account) OwnerID() PrincipalID   { return a.state.OwnerID }
func (a Account) Kind() AccountKind      { return a.state.Kind }
func (a Account) Currency() Currency     { return a.state.Currency }
func (a Account) Status() AccountStatus  { return a.state.Status }
func (a Account) Balance() Money         { return a.state.Balance }
func (a Account) PostingVersion() int64  { return a.state.PostingVersion }
func (a Account) StatusVersion() int64   { return a.state.StatusVersion }

func validStatus(s AccountStatus) bool { return s == AccountActive || s == AccountBlocked }

func validateAccountState(s AccountState) error {
	if s.ID.IsZero() {
		return ErrInvalidID
	}
	if s.Currency != CurrencyRUB {
		return ErrInvalidCurrency
	}
	if !validStatus(s.Status) {
		return ErrInvalidAccountStatus
	}
	switch s.Kind {
	case AccountCustomer:
		if s.OwnerID.IsZero() {
			return ErrInvalidID
		}
	case AccountIssuance:
		if !s.OwnerID.IsZero() || s.Status != AccountActive || s.StatusVersion != 0 {
			return ErrInvalidAccount
		}
	default:
		return ErrInvalidAccountKind
	}
	if s.PostingVersion < 0 || s.StatusVersion < 0 {
		return ErrInvalidVersion
	}
	if s.PostingVersion == 0 && !s.Balance.IsZero() {
		return ErrInvalidAccount
	}
	if s.StatusVersion == 0 && s.Status != AccountActive {
		return ErrInvalidAccount
	}
	if s.CreatedAt.IsZero() || s.UpdatedAt.IsZero() || s.UpdatedAt.Before(s.CreatedAt) {
		return ErrInvalidTimestamp
	}
	return validateBalance(s.Kind, s.Balance)
}

func validateBalance(kind AccountKind, balance Money) error {
	v := balance.Amount()
	if kind == AccountCustomer && v < 0 {
		return ErrInsufficientFunds
	}
	if v > MaxBalanceMinor || v < -MaxBalanceMinor {
		return ErrBalanceLimit
	}
	return nil
}

// WithStatus is a conditional state transition, not a toggle. The caller must
// authorize operator access and persist under a row lock in the same transaction
// as the durable idempotency decision. A no-op does not increment versions.
func (a Account) WithStatus(expectedVersion int64, next AccountStatus, now time.Time) (Account, error) {
	s := a.state
	if err := validateAccountState(s); err != nil {
		return Account{}, err
	}
	if s.Kind != AccountCustomer {
		return Account{}, ErrInvalidAccountKind
	}
	if !validStatus(next) {
		return Account{}, ErrInvalidAccountStatus
	}
	if now.IsZero() {
		return Account{}, ErrInvalidTimestamp
	}
	if expectedVersion < 0 {
		return Account{}, ErrInvalidVersion
	}
	if s.StatusVersion != expectedVersion {
		return Account{}, ErrStaleAccountStatus
	}
	if s.Status == next {
		return a, nil
	}
	if s.StatusVersion == math.MaxInt64 {
		return Account{}, ErrVersionOverflow
	}
	s.Status, s.StatusVersion = next, s.StatusVersion+1
	s.UpdatedAt = laterUTC(s.UpdatedAt, now)
	return Account{state: s}, nil
}

// applyPosting is intentionally unexported. Only PlanPosting can create new
// financial state; callers cannot use a public Credit/Debit to bypass pairing.
// It accepts already validated snapshots and only changes the posting version.
func (a Account) applyPosting(delta Money, at time.Time) (Account, error) {
	s := a.state
	if s.Status != AccountActive {
		return Account{}, ErrAccountBlocked
	}
	if delta.IsZero() {
		return Account{}, ErrInvalidEntry
	}
	if s.PostingVersion == math.MaxInt64 {
		return Account{}, ErrVersionOverflow
	}
	balance, err := s.Balance.Add(delta)
	if err != nil {
		return Account{}, err
	}
	if err := validateBalance(s.Kind, balance); err != nil {
		return Account{}, err
	}
	s.Balance, s.PostingVersion = balance, s.PostingVersion+1
	s.UpdatedAt = laterUTC(s.UpdatedAt, at)
	return Account{state: s}, nil
}

// Wall-clock time is not a commit ordering mechanism. Keep updated_at from
// moving backwards on clock corrections; posting_version defines ordering.
func laterUTC(a, b time.Time) time.Time {
	if b.After(a) {
		return b.UTC()
	}
	return a.UTC()
}
