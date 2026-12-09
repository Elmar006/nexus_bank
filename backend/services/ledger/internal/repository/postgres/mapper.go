package postgres

import (
	"encoding/hex"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/Elmar006/nexus-bank/services/ledger/internal/domain"
)

// PostgreSQL UUID uses a native 16-byte binary representation.
func pgUUID[T ~[16]byte](id T) pgtype.UUID {
	return pgtype.UUID{
		Bytes: [16]byte(id),
		Valid: true,
	}
}

func nullableUUID[T ~[16]byte](id T) pgtype.UUID {
	return pgtype.UUID{
		Bytes: [16]byte(id),
		Valid: id != T{},
	}
}

// UUID text formatting is needed only at serialization boundaries.
//
// SQL parameters never use textual UUID conversion.
func uuidText[T ~[16]byte](id T) string {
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

// PostgreSQL stores timestamps at microsecond precision.
//
// Normalize before writing or serializing a financial event.
func dbTime(t time.Time) time.Time {
	return t.UTC().Truncate(time.Microsecond)
}

func timestampAtLeast(values ...time.Time) time.Time {
	now := dbTime(time.Now())

	for _, value := range values {
		value = dbTime(value)

		if value.After(now) {
			now = value
		}
	}

	return now
}

type accountRow struct {
	id      pgtype.UUID
	ownerID pgtype.UUID

	kind     string
	currency string
	status   string

	balanceMinor   int64
	postingVersion int64
	statusVersion  int64

	createdAt time.Time
	updatedAt time.Time
}

func scanAccount(row pgx.Row) (domain.Account, error) {
	var r accountRow

	err := row.Scan(
		&r.id,
		&r.ownerID,
		&r.kind,
		&r.currency,
		&r.status,
		&r.balanceMinor,
		&r.postingVersion,
		&r.statusVersion,
		&r.createdAt,
		&r.updatedAt,
	)

	if err != nil {
		return domain.Account{}, classifyError(err)
	}

	if !r.id.Valid {
		return domain.Account{}, ErrInvariantViolation
	}

	var ownerID domain.PrincipalID

	if r.ownerID.Valid {
		ownerID = domain.PrincipalID(r.ownerID.Bytes)
	}

	account, err := domain.RestoreAccount(
		domain.AccountState{
			ID:       domain.AccountID(r.id.Bytes),
			OwnerID:  ownerID,
			Kind:     domain.AccountKind(r.kind),
			Currency: domain.Currency(r.currency),
			Status:   domain.AccountStatus(r.status),

			Balance: domain.NewMoney(r.balanceMinor),

			PostingVersion: r.postingVersion,
			StatusVersion:  r.statusVersion,

			CreatedAt: r.createdAt,
			UpdatedAt: r.updatedAt,
		},
	)

	if err != nil {
		return domain.Account{}, fmt.Errorf(
			"%w: hydrate account: %w",
			ErrInvariantViolation,
			err,
		)
	}

	return account, nil
}

// Used for JSON responses and durable operation results.
//
// int64 values are serialized as strings to preserve exactness
// in JavaScript and other runtimes with limited JSON integer precision.
type accountView struct {
	ID       string `json:"id"`
	OwnerID  string `json:"owner_id,omitempty"`
	Kind     string `json:"kind"`
	Currency string `json:"currency"`
	Status   string `json:"status"`

	BalanceMinor   string `json:"balance_minor"`
	PostingVersion string `json:"posting_version"`
	StatusVersion  string `json:"status_version"`

	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

func viewAccount(a domain.Account) accountView {
	snapshot := a.Snapshot()

	ownerID := ""

	if !snapshot.OwnerID.IsZero() {
		ownerID = uuidText(snapshot.OwnerID)
	}

	return accountView{
		ID:       uuidText(snapshot.ID),
		OwnerID:  ownerID,
		Kind:     string(snapshot.Kind),
		Currency: string(snapshot.Currency),
		Status:   string(snapshot.Status),

		BalanceMinor: strconv.FormatInt(
			snapshot.Balance.Amount(), 10,
		),

		PostingVersion: strconv.FormatInt(
			snapshot.PostingVersion, 10,
		),

		StatusVersion: strconv.FormatInt(
			snapshot.StatusVersion, 10,
		),

		CreatedAt: snapshot.CreatedAt,
		UpdatedAt: snapshot.UpdatedAt,
	}
}
