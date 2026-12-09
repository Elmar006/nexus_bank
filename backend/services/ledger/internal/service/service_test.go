package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Elmar006/nexus-bank/services/ledger/internal/domain"
)

type fakeRepository struct {
	Repository

	create func(
		context.Context,
		CreateAccountParams,
	) (Decision, error)

	account func(
		context.Context,
		domain.AccountID,
	) (domain.Account, error)

	status func(
		context.Context,
		SetAccountStatusParams,
	) (Decision, error)

	post func(
		context.Context,
		PostingParams,
	) (Decision, error)

	operation func(
		context.Context,
		OperationLookup,
	) (Decision, error)

	ack func(
		context.Context,
		EventID,
		Consumer,
	) error

	archive func(
		context.Context,
		EventID,
		int,
	) ([]ArchivedEvent, EventID, error)
}

func (f *fakeRepository) CreateAccount(
	ctx context.Context,
	p CreateAccountParams,
) (Decision, error) {
	return f.create(ctx, p)
}

func (f *fakeRepository) GetAccount(
	ctx context.Context,
	id domain.AccountID,
) (domain.Account, error) {
	return f.account(ctx, id)
}

func (f *fakeRepository) SetAccountStatus(
	ctx context.Context,
	p SetAccountStatusParams,
) (Decision, error) {
	return f.status(ctx, p)
}

func (f *fakeRepository) ExecutePosting(
	ctx context.Context,
	p PostingParams,
) (Decision, error) {
	return f.post(ctx, p)
}

func (f *fakeRepository) GetOperation(
	ctx context.Context,
	q OperationLookup,
) (Decision, error) {
	return f.operation(ctx, q)
}

func (f *fakeRepository) AckEvent(
	ctx context.Context,
	id EventID,
	consumer Consumer,
) error {
	return f.ack(ctx, id, consumer)
}

func (f *fakeRepository) ReadEventArchive(
	ctx context.Context,
	after EventID,
	limit int,
) ([]ArchivedEvent, EventID, error) {
	return f.archive(ctx, after, limit)
}

var _ Repository = (*fakeRepository)(nil)

func testID(n byte) [16]byte {
	return [16]byte{
		6:  0x40,
		8:  0x80,
		15: n,
	}
}

func testService(
	t *testing.T,
	repo Repository,
) *Service {
	t.Helper()

	s, err := New(
		repo,
		DefaultConfig(),
		nil,
	)

	if err != nil {
		t.Fatal(err)
	}

	return s
}

func testUserCaller(
	t *testing.T,
	peer Peer,
	actor domain.PrincipalID,
	role Role,
) Caller {
	t.Helper()

	caller, err := NewUserCaller(
		peer,
		actor,
		role,
	)

	if err != nil {
		t.Fatal(err)
	}

	return caller
}

func testServiceCaller(
	t *testing.T,
	peer Peer,
) Caller {
	t.Helper()

	caller, err := NewServiceCaller(peer)
	if err != nil {
		t.Fatal(err)
	}

	return caller
}

func testDecision(
	id domain.OperationID,
	outcome Outcome,
	code string,
) Decision {
	return Decision{
		OperationID: id,
		Outcome:     outcome,
		Code:        code,
		Payload:     []byte(`{}`),
		DecidedAt:   time.Now().UTC(),
	}
}

func testTransferCommand() ExecuteTransferCommand {
	return ExecuteTransferCommand{
		TransferID: domain.OperationID(testID(10)),
		ActorID:    domain.PrincipalID(testID(20)),

		SourceAccountID: domain.AccountID(testID(30)),
		TargetAccountID: domain.AccountID(testID(40)),

		Amount: domain.NewMoney(50000),
	}
}

// ============================================================
// AUTHORIZATION
// ============================================================

func TestUnauthenticatedCaller(t *testing.T) {
	s := testService(t, &fakeRepository{})

	_, err := s.CreateAccount(
		context.Background(),
		Caller{},
		CreateAccountCommand{
			IdempotencyKey: "create-1",
		},
	)

	if !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestCustomerCannotExecuteTransferDirectly(t *testing.T) {
	s := testService(t, &fakeRepository{})

	caller := testUserCaller(
		t,
		PeerGateway,
		domain.PrincipalID(testID(20)),
		RoleCustomer,
	)

	_, err := s.ExecuteTransfer(
		context.Background(),
		caller,
		testTransferCommand(),
	)

	if !errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestCustomerCannotDeposit(t *testing.T) {
	s := testService(t, &fakeRepository{})

	caller := testUserCaller(
		t,
		PeerGateway,
		domain.PrincipalID(testID(20)),
		RoleCustomer,
	)

	_, err := s.Deposit(
		context.Background(),
		caller,
		DepositCommand{
			AccountID:      domain.AccountID(testID(30)),
			Amount:         domain.NewMoney(1000),
			IdempotencyKey: "deposit-1",
		},
	)

	if !errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("unexpected error: %v", err)
	}
}

// ============================================================
// COMMAND EXECUTION
// ============================================================

func TestTransferIdentityRemainsStable(t *testing.T) {
	cmd := testTransferCommand()

	var calls int

	repo := &fakeRepository{
		post: func(
			_ context.Context,
			p PostingParams,
		) (Decision, error) {
			calls++

			if p.Command.OperationID != cmd.TransferID {
				t.Fatal("transfer identity changed")
			}

			if p.Command.ActorID != cmd.ActorID {
				t.Fatal("actor identity changed")
			}

			if p.Command.SourceAccountID != cmd.SourceAccountID ||
				p.Command.TargetAccountID != cmd.TargetAccountID {
				t.Fatal("account identity changed")
			}

			if p.Command.Amount != cmd.Amount {
				t.Fatal("amount changed")
			}

			if p.Command.Kind != domain.TransactionTransfer {
				t.Fatal("unexpected transaction kind")
			}

			if p.Command.JournalID.IsZero() {
				t.Fatal("missing journal ID")
			}

			if p.EventID == (EventID{}) {
				t.Fatal("missing event ID")
			}

			return testDecision(
				cmd.TransferID,
				OutcomePosted,
				"POSTED",
			), nil
		},
	}

	s := testService(t, repo)
	caller := testServiceCaller(t, PeerTransfer)

	for i := 0; i < 2; i++ {
		result, err := s.ExecuteTransfer(
			context.Background(),
			caller,
			cmd,
		)

		if err != nil {
			t.Fatal(err)
		}

		if result.OperationID != cmd.TransferID ||
			!result.Successful() {
			t.Fatal("unexpected durable result")
		}
	}

	if calls != 2 {
		t.Fatalf("expected 2 repository calls, got %d", calls)
	}
}

func TestBusinessRejectionIsNotInfrastructureError(t *testing.T) {
	cmd := testTransferCommand()

	repo := &fakeRepository{
		post: func(
			_ context.Context,
			p PostingParams,
		) (Decision, error) {
			return testDecision(
				p.Command.OperationID,
				OutcomeRejected,
				"INSUFFICIENT_FUNDS",
			), nil
		},
	}

	s := testService(t, repo)
	caller := testServiceCaller(t, PeerTransfer)

	result, err := s.ExecuteTransfer(
		context.Background(),
		caller,
		cmd,
	)

	if err != nil {
		t.Fatal(err)
	}

	if !result.Rejected() ||
		result.Code != "INSUFFICIENT_FUNDS" {
		t.Fatal("incorrect business rejection")
	}
}

func TestUnknownCommitIsNotRetried(t *testing.T) {
	var calls int

	repo := &fakeRepository{
		post: func(
			_ context.Context,
			_ PostingParams,
		) (Decision, error) {
			calls++

			return Decision{}, Wrap(
				ErrOutcomeUnknown,
				context.DeadlineExceeded,
			)
		},
	}

	s := testService(t, repo)
	caller := testServiceCaller(t, PeerTransfer)

	_, err := s.ExecuteTransfer(
		context.Background(),
		caller,
		testTransferCommand(),
	)

	if !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("unknown outcome lost: %v", err)
	}

	if calls != 1 {
		t.Fatalf("unexpected retry: %d calls", calls)
	}
}

func TestDepositUsesFixedIssuanceAccount(t *testing.T) {
	operatorID := domain.PrincipalID(testID(25))
	targetID := domain.AccountID(testID(35))

	repo := &fakeRepository{
		post: func(
			_ context.Context,
			p PostingParams,
		) (Decision, error) {
			if p.Command.SourceAccountID != issuanceAccountID() {
				t.Fatal("invalid issuance source")
			}

			if p.Command.TargetAccountID != targetID {
				t.Fatal("invalid deposit target")
			}

			if p.Command.ActorID != operatorID {
				t.Fatal("invalid operator identity")
			}

			if p.Command.Kind != domain.TransactionDeposit {
				t.Fatal("invalid operation kind")
			}

			return testDecision(
				p.Command.OperationID,
				OutcomePosted,
				"POSTED",
			), nil
		},
	}

	s := testService(t, repo)

	caller := testUserCaller(
		t,
		PeerGateway,
		operatorID,
		RoleOperator,
	)

	result, err := s.Deposit(
		context.Background(),
		caller,
		DepositCommand{
			AccountID:      targetID,
			Amount:         domain.NewMoney(100000),
			IdempotencyKey: "deposit-1",
		},
	)

	if err != nil {
		t.Fatal(err)
	}

	if !result.Successful() {
		t.Fatal("deposit failed")
	}
}

func TestCreateAccountAcceptsOriginalReplayResult(t *testing.T) {
	ownerID := domain.PrincipalID(testID(20))
	originalID := domain.OperationID(testID(90))

	repo := &fakeRepository{
		create: func(
			_ context.Context,
			p CreateAccountParams,
		) (Decision, error) {
			if p.Operation.ActorID != ownerID {
				t.Fatal("incorrect account owner")
			}

			if p.Operation.IdempotencyKey != "create-1" {
				t.Fatal("idempotency key changed")
			}

			return testDecision(
				originalID,
				OutcomeSucceeded,
				"ACCOUNT_CREATED",
			), nil
		},
	}

	s := testService(t, repo)

	caller := testUserCaller(
		t,
		PeerGateway,
		ownerID,
		RoleCustomer,
	)

	result, err := s.CreateAccount(
		context.Background(),
		caller,
		CreateAccountCommand{
			IdempotencyKey: "create-1",
		},
	)

	if err != nil {
		t.Fatal(err)
	}

	if result.OperationID != originalID {
		t.Fatal("original idempotent result lost")
	}
}

// ============================================================
// ACCOUNT ACCESS
// ============================================================

func TestForeignAccountIsNotExposed(t *testing.T) {
	ownerID := domain.PrincipalID(testID(20))
	accountID := domain.AccountID(testID(30))

	account, err := domain.NewAccount(
		accountID,
		ownerID,
		domain.AccountCustomer,
		time.Now().UTC(),
	)

	if err != nil {
		t.Fatal(err)
	}

	repo := &fakeRepository{
		account: func(
			_ context.Context,
			id domain.AccountID,
		) (domain.Account, error) {
			if id != accountID {
				return domain.Account{}, ErrNotFound
			}

			return account, nil
		},
	}

	s := testService(t, repo)

	owner := testUserCaller(
		t,
		PeerGateway,
		ownerID,
		RoleCustomer,
	)

	stranger := testUserCaller(
		t,
		PeerGateway,
		domain.PrincipalID(testID(21)),
		RoleCustomer,
	)

	if _, err := s.GetAccount(
		context.Background(),
		owner,
		accountID,
	); err != nil {
		t.Fatal(err)
	}

	_, err = s.GetAccount(
		context.Background(),
		stranger,
		accountID,
	)

	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("foreign account exposed: %v", err)
	}

	_, err = s.GetAccount(
		context.Background(),
		stranger,
		domain.AccountID(testID(99)),
	)

	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("unexpected missing account error: %v", err)
	}
}

func TestTransferOperationLookupIsRestricted(t *testing.T) {
	cmd := testTransferCommand()

	repo := &fakeRepository{
		operation: func(
			_ context.Context,
			q OperationLookup,
		) (Decision, error) {
			if !q.TransferOnly {
				t.Fatal("unrestricted transfer lookup")
			}

			if q.ActorID != cmd.ActorID ||
				q.OperationID != cmd.TransferID {
				t.Fatal("incorrect lookup identity")
			}

			return testDecision(
				q.OperationID,
				OutcomePosted,
				"POSTED",
			), nil
		},
	}

	s := testService(t, repo)
	caller := testServiceCaller(t, PeerTransfer)

	_, err := s.GetOperation(
		context.Background(),
		caller,
		GetOperationQuery{
			OperationID: cmd.TransferID,
			ActorID:     cmd.ActorID,
		},
	)

	if err != nil {
		t.Fatal(err)
	}
}

// ============================================================
// EVENTS
// ============================================================

func TestEventConsumerIsDerivedFromPeer(t *testing.T) {
	eventID := EventID(testID(50))

	var actual Consumer

	repo := &fakeRepository{
		ack: func(
			_ context.Context,
			id EventID,
			consumer Consumer,
		) error {
			if id != eventID {
				t.Fatal("unexpected event ID")
			}

			actual = consumer

			return nil
		},
	}

	s := testService(t, repo)

	tests := []struct {
		peer Peer
		want Consumer
	}{
		{
			peer: PeerStatement,
			want: ConsumerStatement,
		},
		{
			peer: PeerNotification,
			want: ConsumerNotification,
		},
	}

	for _, tt := range tests {
		caller := testServiceCaller(t, tt.peer)

		err := s.AckEvent(
			context.Background(),
			caller,
			eventID,
		)

		if err != nil {
			t.Fatal(err)
		}

		if actual != tt.want {
			t.Fatalf(
				"consumer mismatch: got %s, want %s",
				actual,
				tt.want,
			)
		}
	}
}

// ============================================================
// ADMISSION CONTROL
// ============================================================

func TestAdmissionRejectsOverload(t *testing.T) {
	cfg := DefaultConfig()
	cfg.WriteConcurrency = 1

	s, err := New(
		&fakeRepository{},
		cfg,
		nil,
	)

	if err != nil {
		t.Fatal(err)
	}

	// Occupy the only available write slot.
	s.writes <- struct{}{}
	defer func() {
		<-s.writes
	}()

	caller := testServiceCaller(t, PeerTransfer)

	_, err = s.ExecuteTransfer(
		context.Background(),
		caller,
		testTransferCommand(),
	)

	if !errors.Is(err, ErrOverloaded) {
		t.Fatalf("unexpected overload behavior: %v", err)
	}
}

// ============================================================
// INPUT VALIDATION
// ============================================================

func TestIdempotencyKeyValidation(t *testing.T) {
	tests := []struct {
		key   string
		valid bool
	}{
		{key: "transfer-1", valid: true},
		{key: "A/B:C", valid: true},
		{key: "", valid: false},
		{key: "contains space", valid: false},
		{key: "newline\n", valid: false},
		{key: "null\x00", valid: false},
		{key: "не-ascii", valid: false},
		{key: string(make([]byte, 129)), valid: false},
	}

	for _, tt := range tests {
		err := validateKey(tt.key)

		if (err == nil) != tt.valid {
			t.Errorf(
				"key %q: valid=%v, error=%v",
				tt.key,
				tt.valid,
				err,
			)
		}
	}
}

func TestUUIDv7Layout(t *testing.T) {
	id, err := newUUIDv7()
	if err != nil {
		t.Fatal(err)
	}

	if id[6]>>4 != 7 {
		t.Fatal("incorrect UUID version")
	}

	if id[8]>>6 != 2 {
		t.Fatal("incorrect UUID variant")
	}
}

// ============================================================
// MICROBENCHMARKS
// ============================================================

var benchmarkAuthError error

func BenchmarkCapabilityCheck(b *testing.B) {
	caller, err := NewServiceCaller(PeerTransfer)
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()

	for b.Loop() {
		benchmarkAuthError = caller.requireAny(
			capExecuteTransfer,
		)
	}
}

func BenchmarkUUIDv7(b *testing.B) {
	b.ReportAllocs()

	for b.Loop() {
		id, err := newUUIDv7()

		if err != nil {
			b.Fatal(err)
		}

		if id == ([16]byte{}) {
			b.Fatal("zero UUID")
		}
	}
}
