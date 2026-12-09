package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/Elmar006/nexus-bank/services/ledger/internal/domain"
)

type Outcome string

const (
	OutcomePosted    Outcome = "POSTED"
	OutcomeRejected  Outcome = "REJECTED"
	OutcomeSucceeded Outcome = "SUCCEEDED"
)

type operationKind string

const (
	operationTransfer         operationKind = "TRANSFER"
	operationDeposit          operationKind = "DEPOSIT"
	operationCreateAccount    operationKind = "CREATE_ACCOUNT"
	operationSetAccountStatus operationKind = "SET_ACCOUNT_STATUS"
)

const (
	hashTransfer byte = iota + 1
	hashDeposit
	hashCreateAccount
	hashSetAccountStatus
)

type OperationIdentity struct {
	ID      domain.OperationID
	ActorID domain.PrincipalID

	IdempotencyKey string
}

func (i OperationIdentity) validate() error {
	if i.ID.IsZero() || i.ActorID.IsZero() {
		return domain.ErrInvalidID
	}

	key := i.IdempotencyKey

	if len(key) == 0 ||
		len(key) > 128 ||
		!utf8.ValidString(key) ||
		strings.IndexByte(key, 0) >= 0 {
		return ErrInvalidArgument
	}

	return nil
}

type RequestHash [32]byte

type operationSpec struct {
	Identity OperationIdentity
	Kind     operationKind
	Hash     RequestHash
}

// Fixed-width, versioned canonical command encoding.
//
// Layout:
//
//	1 byte  - encoding version
//	1 byte  - operation kind
//	16 bytes - actor
//	16 bytes - first account
//	16 bytes - second account
//	8 bytes  - amount or expected version
//	1 byte   - operation-specific flags
//	3 bytes  - currency
func commandHash(
	kind byte,
	actor domain.PrincipalID,
	first domain.AccountID,
	second domain.AccountID,
	value int64,
	flag byte,
) RequestHash {
	var buf [62]byte

	buf[0] = 1
	buf[1] = kind

	copy(buf[2:18], actor[:])
	copy(buf[18:34], first[:])
	copy(buf[34:50], second[:])

	binary.BigEndian.PutUint64(
		buf[50:58],
		uint64(value),
	)

	buf[58] = flag

	copy(buf[59:62], "RUB")

	return RequestHash(sha256.Sum256(buf[:]))
}

type Decision struct {
	OperationID domain.OperationID

	Outcome Outcome
	Code    string

	Payload   json.RawMessage
	DecidedAt time.Time
}

func newDecision(
	id domain.OperationID,
	outcome Outcome,
	code string,
	payload any,
	at time.Time,
) (Decision, error) {
	data, err := json.Marshal(payload)
	if err != nil {
		return Decision{}, err
	}

	// The storage contract requires a JSON object.
	if len(data) == 0 || data[0] != '{' {
		return Decision{}, ErrInvalidArgument
	}

	return Decision{
		OperationID: id,
		Outcome:     outcome,
		Code:        code,
		Payload:     data,
		DecidedAt:   dbTime(at),
	}, nil
}

type operationRecord struct {
	Decision Decision
	Hash     RequestHash
}

type queryRower interface {
	QueryRow(
		context.Context,
		string,
		...any,
	) pgx.Row
}

const reserveOperationSQL = `
	INSERT INTO public.ledger_operations (
		id,
		actor_id,
		kind,
		idempotency_key,
		request_hash
	)
	VALUES ($1, $2, $3, $4, $5)
	ON CONFLICT (
		actor_id,
		kind,
		idempotency_key
	)
	DO NOTHING
	RETURNING created_at
`

const operationResultColumns = `
	id,
	request_hash,
	outcome,
	result_code,
	result_payload,
	decided_at
`

const operationByScopeSQL = `
	SELECT ` + operationResultColumns + `
	FROM public.ledger_operations
	WHERE actor_id = $1
	  AND kind = $2
	  AND idempotency_key = $3
`

const operationByIDSQL = `
	SELECT ` + operationResultColumns + `
	FROM public.ledger_operations
	WHERE id = $1
	  AND actor_id = $2
`

const finalizeOperationSQL = `
	UPDATE public.ledger_operations
	SET
		outcome = $2,
		result_code = $3,
		result_payload = $4::jsonb,
		decided_at = $5
	WHERE id = $1
	  AND outcome = 'PENDING'
`

func scanOperation(
	row pgx.Row,
) (operationRecord, error) {
	var (
		id        pgtype.UUID
		hash      []byte
		outcome   string
		code      pgtype.Text
		payload   []byte
		decidedAt pgtype.Timestamptz
	)

	err := row.Scan(
		&id,
		&hash,
		&outcome,
		&code,
		&payload,
		&decidedAt,
	)

	if err != nil {
		return operationRecord{}, classifyError(err)
	}

	if !id.Valid ||
		len(hash) != sha256.Size ||
		!code.Valid ||
		!decidedAt.Valid ||
		decidedAt.InfinityModifier != pgtype.Finite ||
		len(payload) == 0 {
		return operationRecord{}, ErrInvariantViolation
	}

	state := Outcome(outcome)

	switch state {
	case OutcomePosted, OutcomeRejected, OutcomeSucceeded:
	default:
		// PENDING must never be externally visible:
		// the deferred database constraint prohibits its commit.
		return operationRecord{}, ErrInvariantViolation
	}

	var fingerprint RequestHash
	copy(fingerprint[:], hash)

	return operationRecord{
		Hash: fingerprint,
		Decision: Decision{
			OperationID: domain.OperationID(id.Bytes),
			Outcome:     state,
			Code:        code.String,
			Payload:     payload,
			DecidedAt:   decidedAt.Time.UTC(),
		},
	}, nil
}

func readOperationByScope(
	ctx context.Context,
	db queryRower,
	spec operationSpec,
) (operationRecord, error) {
	return scanOperation(
		db.QueryRow(
			ctx,
			operationByScopeSQL,

			pgUUID(spec.Identity.ActorID),
			string(spec.Kind),
			spec.Identity.IdempotencyKey,
		),
	)
}

func verifyOperation(
	spec operationSpec,
	record operationRecord,
) (Decision, error) {
	if record.Hash != spec.Hash {
		return Decision{}, ErrIdempotencyConflict
	}

	// Transfers have a stable identity inherited from Transfer Service.
	if spec.Kind == operationTransfer &&
		record.Decision.OperationID != spec.Identity.ID {
		return Decision{}, ErrIdempotencyConflict
	}

	return record.Decision, nil
}

func (s *Store) GetOperation(
	ctx context.Context,
	id domain.OperationID,
	actor domain.PrincipalID,
) (Decision, error) {
	if id.IsZero() || actor.IsZero() {
		return Decision{}, domain.ErrInvalidID
	}

	ctx, cancel := s.requestContext(ctx)
	defer cancel()

	record, err := scanOperation(
		s.pool.QueryRow(
			ctx,
			operationByIDSQL,
			pgUUID(id),
			pgUUID(actor),
		),
	)

	if err != nil {
		return Decision{}, err
	}

	return record.Decision, nil
}

type reservation struct {
	CreatedAt time.Time
	Existing  bool
	Decision  Decision
}

func (t *txStore) reserveOperation(
	ctx context.Context,
	spec operationSpec,
) (reservation, error) {
	var createdAt time.Time

	err := t.tx.QueryRow(
		ctx,
		reserveOperationSQL,

		pgUUID(spec.Identity.ID),
		pgUUID(spec.Identity.ActorID),
		string(spec.Kind),
		spec.Identity.IdempotencyKey,
		spec.Hash[:],
	).Scan(&createdAt)

	if err == nil {
		return reservation{
			CreatedAt: createdAt.UTC(),
		}, nil
	}

	if !errors.Is(err, pgx.ErrNoRows) {
		return reservation{}, err
	}

	// Separate SQL statement intentionally.
	//
	// READ COMMITTED obtains a new statement snapshot and can
	// observe the operation that won the uniqueness conflict.
	record, err := readOperationByScope(
		ctx,
		t.tx,
		spec,
	)

	if err != nil {
		return reservation{}, err
	}

	decision, err := verifyOperation(spec, record)
	if err != nil {
		return reservation{}, err
	}

	return reservation{
		Existing: true,
		Decision: decision,
	}, nil
}

func queueFinalizeOperation(
	batch *pgx.Batch,
	d Decision,
) {
	batch.Queue(
		finalizeOperationSQL,

		pgUUID(d.OperationID),
		string(d.Outcome),
		d.Code,
		[]byte(d.Payload),
		d.DecidedAt,
	)
}

func (t *txStore) finalizeOperation(
	ctx context.Context,
	d Decision,
) (Decision, error) {
	tag, err := t.tx.Exec(
		ctx,
		finalizeOperationSQL,

		pgUUID(d.OperationID),
		string(d.Outcome),
		d.Code,
		[]byte(d.Payload),
		d.DecidedAt,
	)

	if err != nil {
		return Decision{}, err
	}

	if err := expectRows(tag.RowsAffected(), 1); err != nil {
		return Decision{}, err
	}

	return d, nil
}

type rejectionPayload struct {
	Code string `json:"code"`
}

func (t *txStore) rejectOperation(
	ctx context.Context,
	id domain.OperationID,
	code string,
	createdAt time.Time,
) (Decision, error) {
	d, err := newDecision(
		id,
		OutcomeRejected,
		code,
		rejectionPayload{Code: code},
		timestampAtLeast(createdAt),
	)

	if err != nil {
		return Decision{}, err
	}

	return t.finalizeOperation(ctx, d)
}

func businessRejectionCode(err error) (string, bool) {
	switch {
	case errors.Is(err, domain.ErrInsufficientFunds):
		return "INSUFFICIENT_FUNDS", true

	case errors.Is(err, domain.ErrAccountBlocked):
		return "ACCOUNT_BLOCKED", true

	case errors.Is(err, domain.ErrAccountOwnership):
		return "ACCOUNT_ACCESS_DENIED", true

	case errors.Is(err, domain.ErrBalanceLimit):
		return "BALANCE_LIMIT_EXCEEDED", true

	case errors.Is(err, domain.ErrInvalidAccountKind):
		return "INVALID_ACCOUNT_KIND", true

	case errors.Is(err, domain.ErrStaleAccountStatus):
		return "STALE_ACCOUNT_STATUS", true

	case errors.Is(err, domain.ErrInvalidAmount):
		return "INVALID_AMOUNT", true

	case errors.Is(err, domain.ErrSameAccount):
		return "SAME_ACCOUNT", true

	case errors.Is(err, domain.ErrVersionOverflow):
		return "VERSION_LIMIT_EXCEEDED", true

	default:
		// Infrastructure and invariant errors must not
		// become permanent business rejections.
		return "", false
	}
}

// executeOperation owns the complete durable idempotency protocol.
//
// fn is called only for a new reservation and must finalize the
// reserved operation within the same PostgreSQL transaction.
func (s *Store) executeOperation(
	ctx context.Context,
	spec operationSpec,
	fn func(context.Context, *txStore, time.Time) (Decision, error),
) (Decision, error) {
	if err := spec.Identity.validate(); err != nil {
		return Decision{}, err
	}

	ctx, cancel := s.requestContext(ctx)
	defer cancel()

	result, err := transact(
		ctx,
		s,
		func(
			ctx context.Context,
			t *txStore,
		) (Decision, error) {
			reservation, err := t.reserveOperation(ctx, spec)

			if err != nil {
				return Decision{}, err
			}

			if reservation.Existing {
				return reservation.Decision, nil
			}

			return fn(ctx, t, reservation.CreatedAt)
		},
	)

	if err == nil {
		return result, nil
	}

	unknown := errors.Is(err, ErrCommitUnknown)
	collision := isOperationIDCollision(err)

	if !unknown && !collision {
		return Decision{}, err
	}

	// Reconciliation must use a new connection after the
	// original transaction has been cleaned up.
	//
	// If the original request's deadline has expired,
	// the caller retries the same durable operation later.
	if ctx.Err() != nil {
		return Decision{}, err
	}

	record, lookupErr := readOperationByScope(
		ctx,
		s.pool,
		spec,
	)

	if lookupErr == nil {
		return verifyOperation(spec, record)
	}

	if collision && errors.Is(lookupErr, ErrNotFound) {
		return Decision{}, ErrIdempotencyConflict
	}

	if errors.Is(lookupErr, ErrNotFound) {
		// NOT_FOUND does not prove the original COMMIT failed.
		return Decision{}, err
	}

	return Decision{}, fmt.Errorf(
		"%w: reconciliation: %w",
		err,
		lookupErr,
	)
}
