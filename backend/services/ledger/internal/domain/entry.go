package domain

import "time"

// JournalID identifies a journal, distinct from the durable operation ID.
type JournalID [16]byte

func (id JournalID) IsZero() bool { return id == JournalID{} }

// EntryState is the persisted representation of one append-only posting.
// Currency is inherited from the journal in storage, but validated here.
type EntryState struct {
	JournalID      JournalID
	AccountID      AccountID
	Currency       Currency
	Delta          Money
	AccountVersion int64
	RecordedAt     time.Time
}

// Entry is immutable. A standalone Entry is not a posted financial operation.
// A valid Transaction must contain both matching entries.
type Entry struct{ state EntryState }

func NewEntry(s EntryState) (Entry, error) {
	if err := validateEntry(s); err != nil {
		return Entry{}, err
	}
	s.RecordedAt = s.RecordedAt.UTC()
	return Entry{state: s}, nil
}

func (e Entry) Snapshot() EntryState  { return e.state }
func (e Entry) JournalID() JournalID  { return e.state.JournalID }
func (e Entry) AccountID() AccountID  { return e.state.AccountID }
func (e Entry) Currency() Currency    { return e.state.Currency }
func (e Entry) Delta() Money          { return e.state.Delta }
func (e Entry) AccountVersion() int64 { return e.state.AccountVersion }
func (e Entry) RecordedAt() time.Time { return e.state.RecordedAt }

func validateEntry(s EntryState) error {
	if s.JournalID.IsZero() || s.AccountID.IsZero() {
		return ErrInvalidID
	}
	if s.Currency != CurrencyRUB {
		return ErrInvalidCurrency
	}
	// Compare against signed bounds directly; never abs(MinInt64).
	d := s.Delta.Amount()
	if d == 0 || d < -MaxOperationMinor || d > MaxOperationMinor {
		return ErrInvalidEntry
	}
	if s.AccountVersion <= 0 {
		return ErrInvalidVersion
	}
	if s.RecordedAt.IsZero() {
		return ErrInvalidTimestamp
	}
	return nil
}
