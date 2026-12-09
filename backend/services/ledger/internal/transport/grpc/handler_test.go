package grpctransport

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	ledgerv1 "github.com/Elmar006/nexus-bank/api/gen/nexus/ledger/v1"
	"github.com/Elmar006/nexus-bank/services/ledger/internal/domain"
	"github.com/Elmar006/nexus-bank/services/ledger/internal/service"
)

const (
	testIssuer   = "nexus-test"
	testAudience = "nexus-ledger"

	testGatewayToken = "gateway-test-credential-000000000000000000"

	testTransferToken = "transfer-test-credential-00000000000000000"
)

type fakeApplication struct {
	Application

	transfer func(
		context.Context,
		service.Caller,
		service.ExecuteTransferCommand,
	) (service.Decision, error)

	balance func(
		context.Context,
		service.Caller,
		domain.AccountID,
	) (service.Balance, error)
}

func (f *fakeApplication) ExecuteTransfer(
	ctx context.Context,
	caller service.Caller,
	cmd service.ExecuteTransferCommand,
) (service.Decision, error) {
	return f.transfer(ctx, caller, cmd)
}

func (f *fakeApplication) GetBalance(
	ctx context.Context,
	caller service.Caller,
	id domain.AccountID,
) (service.Balance, error) {
	return f.balance(ctx, caller, id)
}

func testUUID(n byte) [16]byte {
	return [16]byte{
		6:  0x40,
		8:  0x80,
		15: n,
	}
}

func testTransferRequest(
	amount int64,
) *ledgerv1.ExecuteTransferRequest {
	return &ledgerv1.ExecuteTransferRequest{
		TransferId: uuidString(testUUID(1)),
		ActorId:    uuidString(testUUID(2)),

		SourceAccountId: uuidString(testUUID(3)),
		TargetAccountId: uuidString(testUUID(4)),

		Amount: &ledgerv1.Money{
			AmountMinor: amount,
			Currency:    currencyRUB,
		},
	}
}

func newTestClient(
	t *testing.T,
	app Application,
) (
	ledgerv1.LedgerServiceClient,
	*rsa.PrivateKey,
) {
	t.Helper()

	key, err := rsa.GenerateKey(
		rand.Reader,
		2048,
	)

	if err != nil {
		t.Fatal(err)
	}

	cfg := DefaultConfig()

	cfg.InsecureDevelopment = true

	logger := slog.New(
		slog.NewTextHandler(io.Discard, nil),
	)

	server, err := NewServer(
		cfg,
		app,
		AuthConfig{
			Issuer:   testIssuer,
			Audience: testAudience,

			PublicKeys: map[string]*rsa.PublicKey{
				"test": &key.PublicKey,
			},

			DevServiceTokens: map[service.Peer]string{
				service.PeerGateway:  testGatewayToken,
				service.PeerTransfer: testTransferToken,
			},

			JWTCacheEntries: 256,
			JWTCacheTTL:     5 * time.Second,
		},
		logger,
	)

	if err != nil {
		t.Fatal(err)
	}

	listener := bufconn.Listen(1 << 20)

	done := make(chan error, 1)

	go func() {
		done <- server.Serve(listener)
	}()

	conn, err := grpc.NewClient(
		"passthrough:///ledger-test",

		grpc.WithTransportCredentials(
			insecure.NewCredentials(),
		),

		grpc.WithContextDialer(
			func(
				ctx context.Context,
				_ string,
			) (net.Conn, error) {
				return listener.DialContext(ctx)
			},
		),
	)

	if err != nil {
		_ = listener.Close()
		t.Fatal(err)
	}

	t.Cleanup(func() {
		_ = conn.Close()

		ctx, cancel := context.WithTimeout(
			context.Background(),
			2*time.Second,
		)
		defer cancel()

		if err := server.Shutdown(ctx); err != nil {
			t.Errorf("shutdown: %v", err)
		}

		_ = listener.Close()

		select {
		case err := <-done:
			if err != nil {
				t.Errorf("serve: %v", err)
			}

		case <-ctx.Done():
			t.Error("server did not stop")
		}
	})

	return ledgerv1.NewLedgerServiceClient(conn), key
}

func rpcContext(
	t *testing.T,
	serviceToken string,
	userToken string,
) context.Context {
	t.Helper()

	ctx, cancel := context.WithTimeout(
		context.Background(),
		3*time.Second,
	)

	t.Cleanup(cancel)

	ctx = metadata.AppendToOutgoingContext(
		ctx,
		serviceTokenHeader,
		serviceToken,
	)

	if userToken != "" {
		ctx = metadata.AppendToOutgoingContext(
			ctx,
			"authorization",
			"Bearer "+userToken,
		)
	}

	return ctx
}

func signedJWT(
	t *testing.T,
	method jwt.SigningMethod,
	key any,
	claims userClaims,
) string {
	t.Helper()

	token := jwt.NewWithClaims(
		method,
		claims,
	)

	token.Header["kid"] = "test"

	result, err := token.SignedString(key)

	if err != nil {
		t.Fatal(err)
	}

	return result
}

func validTestClaims() userClaims {
	now := time.Now()

	return userClaims{
		Role: "CUSTOMER",

		RegisteredClaims: jwt.RegisteredClaims{
			Issuer: testIssuer,

			Subject: uuidString(testUUID(2)),

			Audience: jwt.ClaimStrings{
				testAudience,
			},

			IssuedAt: jwt.NewNumericDate(
				now.Add(-time.Minute),
			),

			NotBefore: jwt.NewNumericDate(
				now.Add(-time.Minute),
			),

			ExpiresAt: jwt.NewNumericDate(
				now.Add(5 * time.Minute),
			),
		},
	}
}

// ============================================================
// UUID DECODING
// ============================================================

func TestUUIDDecode(t *testing.T) {
	expected := testUUID(42)

	result, err := decodeUUID[[16]byte](
		uuidString(expected),
	)

	if err != nil {
		t.Fatal(err)
	}

	if result != expected {
		t.Fatal("UUID binary representation changed")
	}

	invalid := []string{
		"",
		"invalid",
		"00000000-0000-0000-0000-000000000000",
		"00000000-0000-4000-8000-00000000000Z",
		"00000000000040008000000000000001",
	}

	for _, value := range invalid {
		if _, err := decodeUUID[[16]byte](value); err == nil {
			t.Errorf("accepted invalid UUID %q", value)
		}
	}
}

func FuzzUUIDDecode(f *testing.F) {
	f.Add(uuidString(testUUID(1)))
	f.Add("")
	f.Add("00000000-0000-0000-0000-000000000000")

	f.Fuzz(func(t *testing.T, input string) {
		id, err := decodeUUID[[16]byte](input)

		if err != nil {
			return
		}

		if id == ([16]byte{}) {
			t.Fatal("accepted zero UUID")
		}

		encoded := uuidString(id)

		decoded, err := decodeUUID[[16]byte](
			encoded,
		)

		if err != nil || decoded != id {
			t.Fatal("UUID round-trip failed")
		}

		if encoded != strings.ToLower(input) {
			t.Fatal("unexpected canonical representation")
		}
	})
}

// ============================================================
// DURABLE FINANCIAL OUTCOMES
// ============================================================

func TestTransferRPCOutcomes(t *testing.T) {
	app := &fakeApplication{
		transfer: func(
			_ context.Context,
			caller service.Caller,
			cmd service.ExecuteTransferCommand,
		) (service.Decision, error) {
			if caller.Peer() != service.PeerTransfer {
				return service.Decision{},
					service.ErrPermissionDenied
			}

			now := time.Now().UTC()

			switch cmd.Amount.Amount() {
			case 1:
				payload, err := json.Marshal(
					storedPostingResult{
						OperationID: uuidString(cmd.TransferID),
						JournalID:   uuidString(testUUID(5)),
						EventID:     uuidString(testUUID(6)),

						Kind:     "TRANSFER",
						Currency: currencyRUB,

						SourceAccountID: uuidString(cmd.SourceAccountID),

						TargetAccountID: uuidString(cmd.TargetAccountID),

						AmountMinor: "1",
						RecordedAt:  now,
					},
				)

				if err != nil {
					return service.Decision{}, err
				}

				return service.Decision{
					OperationID: cmd.TransferID,

					Outcome: service.OutcomePosted,
					Code:    "POSTED",

					Payload:   payload,
					DecidedAt: now,
				}, nil

			case 2:
				return service.Decision{
					OperationID: cmd.TransferID,

					Outcome: service.OutcomeRejected,
					Code:    "INSUFFICIENT_FUNDS",

					Payload:   []byte(`{}`),
					DecidedAt: now,
				}, nil

			case 3:
				return service.Decision{},
					service.Wrap(
						service.ErrOutcomeUnknown,
						context.DeadlineExceeded,
					)

			default:
				// Simulate a committed operation whose
				// persisted payload cannot be mapped.
				return service.Decision{
					OperationID: cmd.TransferID,

					Outcome: service.OutcomePosted,
					Code:    "POSTED",

					Payload:   []byte(`{}`),
					DecidedAt: now,
				}, nil
			}
		},
	}

	client, _ := newTestClient(t, app)

	t.Run("posted", func(t *testing.T) {
		response, err := client.ExecuteTransfer(
			rpcContext(t, testTransferToken, ""),
			testTransferRequest(1),
		)

		if err != nil {
			t.Fatal(err)
		}

		decision := response.GetDecision()

		if decision.GetOutcome() !=
			ledgerv1.Outcome_OUTCOME_POSTED {
			t.Fatal("incorrect posted outcome")
		}

		posting := decision.GetPosting()

		if posting == nil ||
			posting.GetAmount().GetAmountMinor() != 1 {
			t.Fatal("posting payload lost")
		}
	})

	t.Run("business rejection", func(t *testing.T) {
		response, err := client.ExecuteTransfer(
			rpcContext(t, testTransferToken, ""),
			testTransferRequest(2),
		)

		if err != nil {
			t.Fatal(err)
		}

		decision := response.GetDecision()

		if decision.GetOutcome() !=
			ledgerv1.Outcome_OUTCOME_REJECTED {
			t.Fatal("incorrect rejected outcome")
		}

		if decision.GetReasonCode() !=
			"INSUFFICIENT_FUNDS" {
			t.Fatal("incorrect rejection reason")
		}

		if decision.GetResult() != nil {
			t.Fatal("rejected result has success payload")
		}
	})

	for _, amount := range []int64{3, 4} {
		_, err := client.ExecuteTransfer(
			rpcContext(t, testTransferToken, ""),
			testTransferRequest(amount),
		)

		if status.Code(err) != codes.Unavailable {
			t.Fatalf("unexpected RPC error: %v", err)
		}

		found := false

		for _, detail := range status.Convert(err).Details() {
			info, ok := detail.(*errdetails.ErrorInfo)

			if ok && info.Reason == "OUTCOME_UNKNOWN" {
				found = true
			}
		}

		if !found {
			t.Fatal("unknown outcome detail was lost")
		}
	}
}

// ============================================================
// PEER AUTHENTICATION AND REQUEST VALIDATION
// ============================================================

func TestTransportRejectsInvalidRequests(t *testing.T) {
	var calls atomic.Int64

	app := &fakeApplication{
		transfer: func(
			_ context.Context,
			_ service.Caller,
			_ service.ExecuteTransferCommand,
		) (service.Decision, error) {
			calls.Add(1)

			return service.Decision{},
				service.ErrInternal
		},
	}

	client, _ := newTestClient(t, app)

	t.Run("invalid service credential", func(t *testing.T) {
		_, err := client.ExecuteTransfer(
			rpcContext(t, strings.Repeat("x", 64), ""),
			testTransferRequest(100),
		)

		if status.Code(err) != codes.Unauthenticated {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("wrong peer", func(t *testing.T) {
		ctx := rpcContext(
			t,
			testGatewayToken,
			"",
		)

		// Caller-controlled identity metadata is ignored.
		ctx = metadata.AppendToOutgoingContext(
			ctx,
			"x-peer-id",
			"transfer",
		)

		_, err := client.ExecuteTransfer(
			ctx,
			testTransferRequest(100),
		)

		if status.Code(err) != codes.PermissionDenied {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("invalid UUID", func(t *testing.T) {
		request := testTransferRequest(100)
		request.TransferId = "broken"

		_, err := client.ExecuteTransfer(
			rpcContext(t, testTransferToken, ""),
			request,
		)

		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("invalid currency", func(t *testing.T) {
		request := testTransferRequest(100)
		request.Amount.Currency = "USD"

		_, err := client.ExecuteTransfer(
			rpcContext(t, testTransferToken, ""),
			request,
		)

		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("missing amount", func(t *testing.T) {
		request := testTransferRequest(100)
		request.Amount = nil

		_, err := client.ExecuteTransfer(
			rpcContext(t, testTransferToken, ""),
			request,
		)

		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	if calls.Load() != 0 {
		t.Fatal("invalid requests reached application layer")
	}
}

// ============================================================
// JWT VERIFICATION
// ============================================================

func TestUserJWTVerification(t *testing.T) {
	var calls atomic.Int64

	app := &fakeApplication{
		balance: func(
			_ context.Context,
			caller service.Caller,
			id domain.AccountID,
		) (service.Balance, error) {
			if caller.ActorID() !=
				domain.PrincipalID(testUUID(2)) {
				return service.Balance{},
					service.ErrPermissionDenied
			}

			calls.Add(1)

			return service.Balance{
				AccountID: id,

				Currency: domain.Currency(currencyRUB),
				Amount:   domain.NewMoney(150000),

				PostingVersion: 1,
				UpdatedAt:      time.Now().UTC(),
			}, nil
		},
	}

	client, key := newTestClient(t, app)

	valid := signedJWT(
		t,
		jwt.SigningMethodRS256,
		key,
		validTestClaims(),
	)

	request := &ledgerv1.GetBalanceRequest{
		AccountId: uuidString(testUUID(3)),
	}

	// Second request may use the verified identity cache.
	for i := 0; i < 2; i++ {
		response, err := client.GetBalance(
			rpcContext(t, testGatewayToken, valid),
			request,
		)

		if err != nil {
			t.Fatal(err)
		}

		if response.GetBalance().
			GetAmount().
			GetAmountMinor() != 150000 {
			t.Fatal("incorrect balance")
		}
	}

	wrongAlgorithm := signedJWT(
		t,
		jwt.SigningMethodHS256,
		[]byte("test-only-secret"),
		validTestClaims(),
	)

	expiredClaims := validTestClaims()

	expiredClaims.NotBefore = jwt.NewNumericDate(
		time.Now().Add(-time.Hour),
	)

	expiredClaims.ExpiresAt = jwt.NewNumericDate(
		time.Now().Add(-time.Minute),
	)

	expired := signedJWT(
		t,
		jwt.SigningMethodRS256,
		key,
		expiredClaims,
	)

	wrongAudienceClaims := validTestClaims()
	wrongAudienceClaims.Audience = jwt.ClaimStrings{"other"}

	wrongAudience := signedJWT(
		t,
		jwt.SigningMethodRS256,
		key,
		wrongAudienceClaims,
	)

	for _, token := range []string{
		"",
		wrongAlgorithm,
		expired,
		wrongAudience,
	} {
		_, err := client.GetBalance(
			rpcContext(t, testGatewayToken, token),
			request,
		)

		if status.Code(err) != codes.Unauthenticated {
			t.Fatalf("unexpected JWT result: %v", err)
		}
	}

	if calls.Load() != 2 {
		t.Fatal("invalid JWT reached application layer")
	}
}

// ============================================================
// BOUNDED ATOMIC CACHE
// ============================================================

func TestVerificationCacheExpiry(t *testing.T) {
	cache, err := newVerificationCache(
		256,
		5*time.Second,
	)

	if err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC()

	var digest [32]byte

	digest[0] = 17

	identity := userIdentity{
		actor: domain.PrincipalID(testUUID(1)),
		role:  service.RoleCustomer,

		expiresAt: now.Add(time.Second),
	}

	cache.put(digest, identity, now)

	if _, ok := cache.get(digest, now); !ok {
		t.Fatal("cache miss")
	}

	if _, ok := cache.get(
		digest,
		now.Add(time.Second),
	); ok {
		t.Fatal("cache extended JWT expiration")
	}

	if _, ok := cache.get(
		digest,
		now.Add(-time.Second),
	); ok {
		t.Fatal("cache accepted backward clock")
	}

	// Same slot, different full SHA-256 digest.
	collision := digest
	collision[9] = 42

	cache.put(collision, identity, now)

	if _, ok := cache.get(digest, now); ok {
		t.Fatal("cache accepted a digest collision")
	}
}

// ============================================================
// BYTE-AWARE PAGINATION
// ============================================================

func TestArchiveResponseBudget(t *testing.T) {
	event1 := service.ArchivedEvent{
		ID:        service.EventID(testUUID(1)),
		JournalID: domain.JournalID(testUUID(10)),

		Type:          "ledger.posted.v1",
		SchemaVersion: 1,

		Payload: []byte(
			`{"data":"` +
				strings.Repeat("x", 300) +
				`"}`,
		),

		CreatedAt: time.Now().UTC(),
	}

	event2 := event1
	event2.ID = service.EventID(testUUID(2))

	page := service.EventArchivePage{
		Events: []service.ArchivedEvent{
			event1,
			event2,
		},

		NextCursor: event2.ID,
	}

	response, err := protoArchivePage(
		page,
		service.EventID{},
		512,
	)

	if err != nil {
		t.Fatal(err)
	}

	if len(response.Events) != 1 {
		t.Fatal("archive page was not truncated")
	}

	if proto.Size(response) > 512 {
		t.Fatal("response exceeded byte budget")
	}

	if response.NextCursor != uuidString(event1.ID) {
		t.Fatal("archive skipped an unreturned event")
	}
}

// ============================================================
// MICROBENCHMARKS
// ============================================================

var benchmarkUUID [16]byte

func BenchmarkUUIDDecode(b *testing.B) {
	raw := uuidString(testUUID(1))

	b.ReportAllocs()

	for b.Loop() {
		id, err := decodeUUID[[16]byte](raw)

		if err != nil {
			b.Fatal(err)
		}

		benchmarkUUID = id
	}
}

func BenchmarkUUIDEncode(b *testing.B) {
	id := testUUID(1)

	b.ReportAllocs()

	for b.Loop() {
		result := uuidString(id)

		if len(result) != 36 {
			b.Fatal("invalid UUID encoding")
		}
	}
}

func BenchmarkVerificationCacheHit(b *testing.B) {
	cache, err := newVerificationCache(
		4096,
		5*time.Second,
	)

	if err != nil {
		b.Fatal(err)
	}

	now := time.Now().UTC()

	var digest [32]byte

	digest[0] = 1

	cache.put(
		digest,
		userIdentity{
			actor: domain.PrincipalID(testUUID(1)),
			role:  service.RoleCustomer,

			expiresAt: now.Add(time.Hour),
		},
		now,
	)

	b.ReportAllocs()

	for b.Loop() {
		if _, ok := cache.get(digest, now); !ok {
			b.Fatal("cache miss")
		}
	}
}
