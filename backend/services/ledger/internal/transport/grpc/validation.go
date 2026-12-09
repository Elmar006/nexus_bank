package grpctransport

import (
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	ledgerv1 "github.com/Elmar006/nexus-bank/api/gen/nexus/ledger/v1"
	"github.com/Elmar006/nexus-bank/services/ledger/internal/domain"
)

var errInvalidUUID = errors.New("invalid UUID")

const currencyRUB = "RUB"

func hexNibble(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true

	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true

	case c >= 'A' && c <= 'F':
		return c - 'A' + 10, true

	default:
		return 0, false
	}
}

// decodeUUID decodes the canonical 8-4-4-4-12 UUID representation.
//
// No regex, string splitting, reflection or intermediate byte slices.
// The zero UUID is reserved as an absent value and rejected.
func decodeUUID[T ~[16]byte](raw string) (T, error) {
	var id T

	if len(raw) != 36 ||
		raw[8] != '-' ||
		raw[13] != '-' ||
		raw[18] != '-' ||
		raw[23] != '-' {
		return id, errInvalidUUID
	}

	j := 0

	for i := 0; i < len(id); i++ {
		switch j {
		case 8, 13, 18, 23:
			j++
		}

		high, ok := hexNibble(raw[j])
		if !ok {
			return T{}, errInvalidUUID
		}

		low, ok := hexNibble(raw[j+1])
		if !ok {
			return T{}, errInvalidUUID
		}

		id[i] = high<<4 | low
		j += 2
	}

	if id == (T{}) {
		return T{}, errInvalidUUID
	}

	return id, nil
}

func invalidField(field string) error {
	return status.Error(
		codes.InvalidArgument,
		"invalid "+field,
	)
}

func parseID[T ~[16]byte](
	raw string,
	field string,
) (T, error) {
	id, err := decodeUUID[T](raw)

	if err != nil {
		return T{}, invalidField(field)
	}

	return id, nil
}

func validateIdempotencyKey(key string) error {
	if len(key) < 1 || len(key) > 128 {
		return invalidField("idempotency_key")
	}

	for i := 0; i < len(key); i++ {
		c := key[i]

		if c < 0x21 || c > 0x7e {
			return invalidField("idempotency_key")
		}
	}

	return nil
}

func parseMoney(
	value *ledgerv1.Money,
) (domain.Money, error) {
	if value == nil {
		return domain.Money{}, invalidField("amount")
	}

	if value.GetCurrency() != currencyRUB {
		return domain.Money{}, invalidField("currency")
	}

	amount := domain.NewMoney(
		value.GetAmountMinor(),
	)

	if err := domain.ValidateOperationAmount(
		amount,
	); err != nil {
		return domain.Money{}, invalidField("amount_minor")
	}

	return amount, nil
}

func parseAccountStatus(
	value ledgerv1.AccountStatus,
) (domain.AccountStatus, error) {
	switch value {
	case ledgerv1.AccountStatus_ACCOUNT_STATUS_ACTIVE:
		return domain.AccountActive, nil

	case ledgerv1.AccountStatus_ACCOUNT_STATUS_BLOCKED:
		return domain.AccountBlocked, nil

	default:
		return "", invalidField("status")
	}
}

func validateArchiveLimit(limit uint32) error {
	if limit > 256 {
		return invalidField("limit")
	}

	return nil
}
