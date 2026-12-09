package domain

import (
	"errors"
	"math"
	"testing"
	"time"
)

var testTime = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func accountID(n byte) AccountID     { return AccountID{15: n} }
func principalID(n byte) PrincipalID { return PrincipalID{15: n} }
func mustRestore(t testing.TB, s AccountState) Account {
	t.Helper()
	a, err := RestoreAccount(s)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

// Fixtures hydrate existing balances; funding real accounts requires posting.
func fixture(t testing.TB, id byte, balance int64, kind AccountKind) Account {
	t.Helper()
	s := AccountState{ID: accountID(id), Kind: kind, Currency: CurrencyRUB, Status: AccountActive, Balance: NewMoney(balance), CreatedAt: testTime, UpdatedAt: testTime}
	if kind == AccountCustomer {
		s.OwnerID = principalID(id)
	}
	if balance != 0 {
		s.PostingVersion = 1
	}
	return mustRestore(t, s)
}
func command(a, b Account, amount int64) PostingCommand {
	return PostingCommand{JournalID: JournalID{15: 1}, OperationID: OperationID{15: 2}, ActorID: a.OwnerID(), Kind: TransactionTransfer, SourceAccountID: a.ID(), TargetAccountID: b.ID(), Amount: NewMoney(amount), RecordedAt: testTime.Add(time.Second)}
}

func TestNewAccount(t *testing.T) {
	t.Parallel()
	a, err := NewAccount(accountID(1), principalID(1), AccountCustomer, testTime)
	if err != nil || !a.Balance().IsZero() || a.PostingVersion() != 0 || a.StatusVersion() != 0 || a.Status() != AccountActive || a.Currency() != CurrencyRUB {
		t.Fatalf("unexpected account %v %v", a, err)
	}
	if _, err := NewAccount(accountID(2), PrincipalID{}, AccountCustomer, testTime); !errors.Is(err, ErrInvalidID) {
		t.Fatal(err)
	}
	if _, err := NewAccount(accountID(2), principalID(2), AccountIssuance, testTime); !errors.Is(err, ErrInvalidAccount) {
		t.Fatal(err)
	}
	if _, err := NewAccount(accountID(2), PrincipalID{}, AccountIssuance, testTime); err != nil {
		t.Fatal(err)
	}
}

func TestRestoreAccountRejectsInvalidState(t *testing.T) {
	t.Parallel()
	base := fixture(t, 1, 100, AccountCustomer).Snapshot()
	for _, tc := range []struct {
		name string
		edit func(*AccountState)
		want error
	}{
		{"nil id", func(s *AccountState) { s.ID = AccountID{} }, ErrInvalidID},
		{"negative customer", func(s *AccountState) { s.Balance = NewMoney(-1) }, ErrInsufficientFunds},
		{"balance cap", func(s *AccountState) { s.Balance = NewMoney(MaxBalanceMinor + 1) }, ErrBalanceLimit},
		{"nonzero initial", func(s *AccountState) { s.PostingVersion = 0 }, ErrInvalidAccount},
		{"negative version", func(s *AccountState) { s.PostingVersion = -1 }, ErrInvalidVersion},
		{"unknown currency", func(s *AccountState) { s.Currency = "USD" }, ErrInvalidCurrency},
		{"unknown kind", func(s *AccountState) { s.Kind = "OTHER" }, ErrInvalidAccountKind},
		{"unknown status", func(s *AccountState) { s.Status = "CLOSED" }, ErrInvalidAccountStatus},
		{"zero time", func(s *AccountState) { s.CreatedAt = time.Time{} }, ErrInvalidTimestamp},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := base
			tc.edit(&s)
			if _, err := RestoreAccount(s); !errors.Is(err, tc.want) {
				t.Fatalf("got %v want %v", err, tc.want)
			}
		})
	}
}

func TestAccountStatusTransitions(t *testing.T) {
	t.Parallel()
	a := fixture(t, 1, 100, AccountCustomer)
	at := testTime.Add(time.Second)
	blocked, err := a.WithStatus(0, AccountBlocked, at)
	if err != nil || blocked.Status() != AccountBlocked || blocked.StatusVersion() != 1 || blocked.PostingVersion() != a.PostingVersion() || blocked.Balance() != a.Balance() || a.Status() != AccountActive {
		t.Fatal("incorrect block", err)
	}
	if _, err := blocked.WithStatus(0, AccountActive, at); !errors.Is(err, ErrStaleAccountStatus) {
		t.Fatal("stale transition", err)
	}
	same, err := blocked.WithStatus(1, AccountBlocked, at.Add(time.Second))
	if err != nil || same != blocked {
		t.Fatal("no-op changed account")
	}
	active, err := blocked.WithStatus(1, AccountActive, at)
	if err != nil || active.StatusVersion() != 2 || active.Status() != AccountActive {
		t.Fatal("unblock failed", err)
	}
	s := active.Snapshot()
	s.StatusVersion = math.MaxInt64
	if _, err := mustRestore(t, s).WithStatus(math.MaxInt64, AccountBlocked, at); !errors.Is(err, ErrVersionOverflow) {
		t.Fatal("status version overflow", err)
	}
	if _, err := fixture(t, 2, 0, AccountIssuance).WithStatus(0, AccountBlocked, at); !errors.Is(err, ErrInvalidAccountKind) {
		t.Fatal("issuance block", err)
	}
}

func TestOrderAccountIDs(t *testing.T) {
	t.Parallel()
	a, b := accountID(1), accountID(2)
	for _, p := range [][2]AccountID{{a, b}, {b, a}} {
		x, y, err := OrderAccountIDs(p[0], p[1])
		if err != nil || x != a || y != b {
			t.Fatal("noncanonical order", err)
		}
	}
	if _, _, err := OrderAccountIDs(a, a); !errors.Is(err, ErrSameAccount) {
		t.Fatal(err)
	}
	if _, _, err := OrderAccountIDs(a, AccountID{}); !errors.Is(err, ErrInvalidID) {
		t.Fatal(err)
	}
	lo, hi := AccountID{0x7f}, AccountID{0x80}
	if x, y, err := OrderAccountIDs(hi, lo); err != nil || x != lo || y != hi {
		t.Fatal("incorrect unsigned UUID order")
	}
}

func TestPlanPostingTransfer(t *testing.T) {
	t.Parallel()
	a, b := fixture(t, 1, 1_000_000, AccountCustomer), fixture(t, 2, 500_000, AccountCustomer)
	cmd := command(a, b, 250_000)
	p, err := PlanPosting(cmd, a, b)
	if err != nil {
		t.Fatal(err)
	}
	if p.Source.Balance().Amount() != 750_000 || p.Target.Balance().Amount() != 750_000 || a.Balance().Amount() != 1_000_000 || b.Balance().Amount() != 500_000 {
		t.Fatal("conservation or immutability violated")
	}
	if p.Source.PostingVersion() != a.PostingVersion()+1 || p.Target.PostingVersion() != b.PostingVersion()+1 || p.Source.StatusVersion() != a.StatusVersion() || p.Target.StatusVersion() != b.StatusVersion() {
		t.Fatal("incorrect versions")
	}
	e := p.Transaction.Entries()
	if e[0].Delta().Amount() != -250_000 || e[1].Delta().Amount() != 250_000 || e[0].AccountID() != a.ID() || e[1].AccountID() != b.ID() || e[0].AccountVersion() != p.Source.PostingVersion() || e[1].AccountVersion() != p.Target.PostingVersion() {
		t.Fatal("incorrect entries")
	}
	if restored, err := RestoreTransaction(p.Transaction.Snapshot()); err != nil || restored != p.Transaction {
		t.Fatal("restore failed", err)
	}
	if again, err := PlanPosting(cmd, a, b); err != nil || again != p {
		t.Fatal("nondeterministic planner", err)
	}
	e[0] = Entry{}
	if p.Transaction.Entries()[0].Delta().IsZero() {
		t.Fatal("entries alias storage")
	}
}

func TestPlanPostingDeposit(t *testing.T) {
	t.Parallel()
	a, b := fixture(t, 1, 0, AccountIssuance), fixture(t, 2, 0, AccountCustomer)
	c := command(a, b, MaxOperationMinor)
	c.Kind, c.ActorID = TransactionDeposit, principalID(99)
	p, err := PlanPosting(c, a, b)
	if err != nil {
		t.Fatal(err)
	}
	if p.Source.Balance().Amount() != -MaxOperationMinor || p.Target.Balance().Amount() != MaxOperationMinor || p.Source.PostingVersion() != 1 || p.Target.PostingVersion() != 1 {
		t.Fatal("incorrect issuance accounting")
	}
}

func TestPlanPostingRejectsWithoutMutation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		edit func(*PostingCommand, *AccountState, *AccountState)
		want error
	}{
		{"zero amount", func(c *PostingCommand, a, b *AccountState) { c.Amount = NewMoney(0) }, ErrInvalidAmount},
		{"negative amount", func(c *PostingCommand, a, b *AccountState) { c.Amount = NewMoney(-1) }, ErrInvalidAmount},
		{"over cap", func(c *PostingCommand, a, b *AccountState) { c.Amount = NewMoney(MaxOperationMinor + 1) }, ErrInvalidAmount},
		{"insufficient funds", func(c *PostingCommand, a, b *AccountState) { c.Amount = NewMoney(101) }, ErrInsufficientFunds},
		{"target cap", func(c *PostingCommand, a, b *AccountState) { b.Balance = NewMoney(MaxBalanceMinor) }, ErrBalanceLimit},
		{"blocked source", func(c *PostingCommand, a, b *AccountState) { a.Status = AccountBlocked; a.StatusVersion = 1 }, ErrAccountBlocked},
		{"blocked target", func(c *PostingCommand, a, b *AccountState) { b.Status = AccountBlocked; b.StatusVersion = 1 }, ErrAccountBlocked},
		{"foreign source", func(c *PostingCommand, a, b *AccountState) { c.ActorID = principalID(3) }, ErrAccountOwnership},
		{"self transfer", func(c *PostingCommand, a, b *AccountState) { c.TargetAccountID = c.SourceAccountID }, ErrSameAccount},
		{"wrong target", func(c *PostingCommand, a, b *AccountState) { c.TargetAccountID = accountID(3) }, ErrAccountMismatch},
		{"invalid actor", func(c *PostingCommand, a, b *AccountState) { c.ActorID = PrincipalID{} }, ErrInvalidID},
		{"invalid operation", func(c *PostingCommand, a, b *AccountState) { c.OperationID = OperationID{} }, ErrInvalidID},
		{"invalid journal", func(c *PostingCommand, a, b *AccountState) { c.JournalID = JournalID{} }, ErrInvalidID},
		{"invalid time", func(c *PostingCommand, a, b *AccountState) { c.RecordedAt = time.Time{} }, ErrInvalidTimestamp},
		{"invalid kind", func(c *PostingCommand, a, b *AccountState) { c.Kind = "OTHER" }, ErrInvalidTransactionKind},
		{"source version overflow", func(c *PostingCommand, a, b *AccountState) { a.PostingVersion = math.MaxInt64 }, ErrVersionOverflow},
		{"target version overflow", func(c *PostingCommand, a, b *AccountState) { b.PostingVersion = math.MaxInt64 }, ErrVersionOverflow},
		{"transfer into issuance", func(c *PostingCommand, a, b *AccountState) {
			b.Kind = AccountIssuance
			b.OwnerID = PrincipalID{}
			b.Balance = NewMoney(0)
		}, ErrInvalidAccountKind},
		{"deposit from customer", func(c *PostingCommand, a, b *AccountState) { c.Kind = TransactionDeposit }, ErrInvalidAccountKind},
		{"issuance floor", func(c *PostingCommand, a, b *AccountState) {
			c.Kind = TransactionDeposit
			a.Kind = AccountIssuance
			a.OwnerID = PrincipalID{}
			a.Balance = NewMoney(-MaxBalanceMinor)
		}, ErrBalanceLimit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b := fixture(t, 1, 100, AccountCustomer), fixture(t, 2, 50, AccountCustomer)
			c := command(a, b, 10)
			x, y := a.Snapshot(), b.Snapshot()
			tc.edit(&c, &x, &y)
			a, b = mustRestore(t, x), mustRestore(t, y)
			beforeA, beforeB := a, b
			p, err := PlanPosting(c, a, b)
			if !errors.Is(err, tc.want) || p != (Posting{}) || a != beforeA || b != beforeB {
				t.Fatalf("got %v, want %v and no mutation", err, tc.want)
			}
		})
	}
}

func TestRestoreTransactionInvariants(t *testing.T) {
	t.Parallel()
	a, b := fixture(t, 1, 100, AccountCustomer), fixture(t, 2, 50, AccountCustomer)
	p, err := PlanPosting(command(a, b, 10), a, b)
	if err != nil {
		t.Fatal(err)
	}
	base := p.Transaction.Snapshot()
	for _, tc := range []struct {
		name string
		edit func(*TransactionState)
		want error
	}{
		{"missing entry", func(s *TransactionState) { s.Entries[1] = Entry{} }, ErrInvalidID},
		{"duplicate account", func(s *TransactionState) { s.Entries[1] = s.Entries[0] }, ErrInvalidEntry},
		{"different journal", func(s *TransactionState) { s.Entries[1].state.JournalID = JournalID{15: 99} }, ErrInvalidEntry},
		{"different time", func(s *TransactionState) { s.Entries[1].state.RecordedAt = s.RecordedAt.Add(time.Second) }, ErrInvalidEntry},
		{"wrong currency", func(s *TransactionState) { s.Entries[1].state.Currency = "USD" }, ErrInvalidCurrency},
		{"wrong version", func(s *TransactionState) { s.Entries[1].state.AccountVersion = 0 }, ErrInvalidVersion},
		{"zero delta", func(s *TransactionState) { s.Entries[1].state.Delta = NewMoney(0) }, ErrInvalidEntry},
		{"extreme delta", func(s *TransactionState) { s.Entries[1].state.Delta = NewMoney(math.MinInt64) }, ErrInvalidEntry},
		{"unbalanced", func(s *TransactionState) { s.Entries[1].state.Delta = NewMoney(9) }, ErrUnbalancedTransaction},
		{"balanced wrong amount", func(s *TransactionState) {
			s.Entries[0].state.Delta = NewMoney(-9)
			s.Entries[1].state.Delta = NewMoney(9)
		}, ErrUnbalancedTransaction},
		{"balanced reversed signs", func(s *TransactionState) {
			s.Entries[0].state.Delta = NewMoney(10)
			s.Entries[1].state.Delta = NewMoney(-10)
		}, ErrUnbalancedTransaction},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := base
			tc.edit(&s)
			if _, err := RestoreTransaction(s); !errors.Is(err, tc.want) {
				t.Fatalf("got %v want %v", err, tc.want)
			}
		})
	}
	reversed := base
	reversed.Entries[0], reversed.Entries[1] = reversed.Entries[1], reversed.Entries[0]
	if restored, err := RestoreTransaction(reversed); err != nil || restored != p.Transaction {
		t.Fatal("noncanonical restored order", err)
	}
}

func TestEntryConstruction(t *testing.T) {
	t.Parallel()
	s := EntryState{JournalID: JournalID{15: 1}, AccountID: accountID(1), Currency: CurrencyRUB, Delta: NewMoney(-1), AccountVersion: 1, RecordedAt: testTime}
	e, err := NewEntry(s)
	if err != nil || e.Snapshot() != s {
		t.Fatal("entry construction", err)
	}
	s.Delta = NewMoney(0)
	if _, err := NewEntry(s); !errors.Is(err, ErrInvalidEntry) {
		t.Fatal("zero delta", err)
	}
}

func FuzzPostingConservation(f *testing.F) {
	f.Add(uint64(0), uint64(0), uint64(0))
	f.Add(uint64(100), uint64(50), uint64(10))
	f.Add(uint64(MaxBalanceMinor), uint64(MaxBalanceMinor), uint64(MaxOperationMinor))
	f.Fuzz(func(t *testing.T, x, y, z uint64) {
		a, b := fixture(t, 1, int64(x%uint64(MaxBalanceMinor+1)), AccountCustomer), fixture(t, 2, int64(y%uint64(MaxBalanceMinor+1)), AccountCustomer)
		amount := int64(z % uint64(MaxOperationMinor+1))
		p, err := PlanPosting(command(a, b, amount), a, b)
		valid := amount > 0 && amount <= a.Balance().Amount() && amount <= MaxBalanceMinor-b.Balance().Amount()
		if !valid {
			if err == nil || p != (Posting{}) {
				t.Fatal("invalid posting accepted")
			}
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		if p.Source.Balance().Amount()+p.Target.Balance().Amount() != a.Balance().Amount()+b.Balance().Amount() || p.Source.Balance().IsNegative() || p.Target.Balance().Amount() > MaxBalanceMinor {
			t.Fatal("conservation violated")
		}
		if _, err := RestoreTransaction(p.Transaction.Snapshot()); err != nil {
			t.Fatal(err)
		}
	})
}

var postingBenchmarkSink Posting
var postingBenchmarkErr error

func BenchmarkPlanPosting(b *testing.B) {
	a, z := fixture(b, 1, 1_000_000, AccountCustomer), fixture(b, 2, 500_000, AccountCustomer)
	c := command(a, z, 250_000)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		postingBenchmarkSink, postingBenchmarkErr = PlanPosting(c, a, z)
	}
}
