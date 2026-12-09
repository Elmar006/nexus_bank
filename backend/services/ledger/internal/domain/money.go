package domain

import "math"

// Currency is deliberately closed to RUB by domain constructors.
type Currency string

const (
	CurrencyRUB Currency = "RUB"
	// Limits are in kopecks and match NEXUS_BACKEND_ARCHITECTURE.md.
	MaxOperationMinor int64 = 1_000_000_000_000
	MaxBalanceMinor   int64 = 1_000_000_000_000_000
)

// Money is an immutable signed number of kopecks. Zero value is valid.
// The entire int64 range is representable; business limits are enforced at
// operation and account boundaries, not by the arithmetic primitive.
type Money struct{ minor int64 }

func NewMoney(minor int64) Money { return Money{minor: minor} }
func (m Money) Amount() int64    { return m.minor }
func (m Money) IsZero() bool     { return m.minor == 0 }
func (m Money) IsPositive() bool { return m.minor > 0 }
func (m Money) IsNegative() bool { return m.minor < 0 }

// Add uses sign-aware bounds checks before performing arithmetic. O(1).
func (m Money) Add(other Money) (Money, error) {
	a, b := m.minor, other.minor
	if (b > 0 && a > math.MaxInt64-b) || (b < 0 && a < math.MinInt64-b) {
		return Money{}, ErrMoneyOverflow
	}
	return NewMoney(a + b), nil
}

// Sub does not negate b: -MinInt64 is not representable, even though some
// subtractions involving MinInt64 are valid (MinInt64 - MinInt64 == 0).
func (m Money) Sub(other Money) (Money, error) {
	a, b := m.minor, other.minor
	if (b > 0 && a < math.MinInt64+b) || (b < 0 && a > math.MaxInt64+b) {
		return Money{}, ErrMoneyOverflow
	}
	return NewMoney(a - b), nil
}

func (m Money) Neg() (Money, error) {
	if m.minor == math.MinInt64 {
		return Money{}, ErrMoneyOverflow
	}
	return NewMoney(-m.minor), nil
}

// Compare avoids subtraction, which could overflow at opposite extremes.
func (m Money) Compare(other Money) int {
	switch {
	case m.minor < other.minor:
		return -1
	case m.minor > other.minor:
		return 1
	default:
		return 0
	}
}

// ValidateOperationAmount applies business bounds, not arithmetic bounds.
func ValidateOperationAmount(amount Money) error {
	if amount.minor <= 0 || amount.minor > MaxOperationMinor {
		return ErrInvalidAmount
	}
	return nil
}
