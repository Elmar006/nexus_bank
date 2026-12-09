package domain

import (
	"errors"
	"math"
	"math/big"
	"testing"
)

func TestMoneyArithmetic(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name     string
		a, b     int64
		sub      bool
		want     int64
		overflow bool
	}{
		{"add", 100, 50, false, 150, false}, {"negative", -100, -50, false, -150, false}, {"cancel", -100, 100, false, 0, false}, {"zero", 0, 0, false, 0, false},
		{"max exact", math.MaxInt64 - 1, 1, false, math.MaxInt64, false}, {"min exact", math.MinInt64 + 1, -1, false, math.MinInt64, false},
		{"add max overflow", math.MaxInt64, 1, false, 0, true}, {"add min overflow", math.MinInt64, -1, false, 0, true}, {"opposite extremes", math.MaxInt64, math.MinInt64, false, -1, false},
		{"subtract", 100, 50, true, 50, false}, {"subtract negatives", -100, -50, true, -50, false},
		{"sub min exact", math.MinInt64 + 1, 1, true, math.MinInt64, false}, {"sub max exact", math.MaxInt64 - 1, -1, true, math.MaxInt64, false},
		{"sub min overflow", math.MinInt64, 1, true, 0, true}, {"sub max overflow", math.MaxInt64, -1, true, 0, true},
		{"min minus min", math.MinInt64, math.MinInt64, true, 0, false}, {"minus one minus min", -1, math.MinInt64, true, math.MaxInt64, false}, {"zero minus min", 0, math.MinInt64, true, 0, true}, {"min minus max", math.MinInt64, math.MaxInt64, true, 0, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a, b := NewMoney(tc.a), NewMoney(tc.b)
			var got Money
			var err error
			if tc.sub {
				got, err = a.Sub(b)
			} else {
				got, err = a.Add(b)
			}
			if tc.overflow {
				if !errors.Is(err, ErrMoneyOverflow) || !got.IsZero() {
					t.Fatalf("want overflow, got %v %v", got, err)
				}
			} else if err != nil || got.Amount() != tc.want {
				t.Fatalf("got %d %v, want %d", got.Amount(), err, tc.want)
			}
			if a.Amount() != tc.a || b.Amount() != tc.b {
				t.Fatal("operands mutated")
			}
		})
	}
}

func TestMoneyNeg(t *testing.T) {
	t.Parallel()
	for _, v := range []int64{0, 1, -1, math.MaxInt64, -math.MaxInt64, math.MinInt64} {
		got, err := NewMoney(v).Neg()
		if v == math.MinInt64 {
			if !errors.Is(err, ErrMoneyOverflow) || !got.IsZero() {
				t.Fatalf("Neg(%d)=%v,%v", v, got, err)
			}
		} else if err != nil || got.Amount() != -v {
			t.Fatalf("Neg(%d)=%v,%v", v, got, err)
		}
	}
}

func TestMoneyCompareAndSigns(t *testing.T) {
	t.Parallel()
	var zero Money
	if zero != NewMoney(0) || !zero.IsZero() {
		t.Fatal("invalid zero value")
	}
	vals := []int64{math.MinInt64, -1, 0, 1, math.MaxInt64}
	for i, a := range vals {
		m := NewMoney(a)
		if m.IsZero() != (a == 0) || m.IsPositive() != (a > 0) || m.IsNegative() != (a < 0) {
			t.Fatalf("bad sign: %d", a)
		}
		for j, b := range vals {
			want := 0
			if i < j {
				want = -1
			} else if i > j {
				want = 1
			}
			if m.Compare(NewMoney(b)) != want {
				t.Fatalf("compare %d %d", a, b)
			}
		}
	}
}

func TestOperationAmountLimits(t *testing.T) {
	t.Parallel()
	for _, v := range []int64{math.MinInt64, -1, 0, 1, MaxOperationMinor, MaxOperationMinor + 1, math.MaxInt64} {
		err := ValidateOperationAmount(NewMoney(v))
		valid := v > 0 && v <= MaxOperationMinor
		if (valid && err != nil) || (!valid && !errors.Is(err, ErrInvalidAmount)) {
			t.Fatalf("amount %d: %v", v, err)
		}
	}
}

// math/big is an independent arbitrary-precision oracle, only in tests.
func FuzzMoneyArithmetic(f *testing.F) {
	for _, a := range []int64{math.MinInt64, -1, 0, 1, math.MaxInt64} {
		for _, b := range []int64{math.MinInt64, -1, 0, 1, math.MaxInt64} {
			f.Add(a, b)
		}
	}
	f.Fuzz(func(t *testing.T, a, b int64) {
		m, n := NewMoney(a), NewMoney(b)
		for _, sub := range []bool{false, true} {
			want := new(big.Int)
			var got Money
			var err error
			if sub {
				want.Sub(big.NewInt(a), big.NewInt(b))
				got, err = m.Sub(n)
			} else {
				want.Add(big.NewInt(a), big.NewInt(b))
				got, err = m.Add(n)
			}
			if !want.IsInt64() {
				if !errors.Is(err, ErrMoneyOverflow) {
					t.Fatalf("want overflow for %d %d sub=%t", a, b, sub)
				}
			} else if err != nil || got.Amount() != want.Int64() {
				t.Fatalf("got %d %v want %s", got.Amount(), err, want)
			}
		}
		want := new(big.Int).Neg(big.NewInt(a))
		got, err := m.Neg()
		if !want.IsInt64() {
			if !errors.Is(err, ErrMoneyOverflow) {
				t.Fatal("missing negation overflow")
			}
		} else if err != nil || got.Amount() != want.Int64() {
			t.Fatal("incorrect negation")
		}
	})
}

var moneyBenchmarkSink Money
var moneyBenchmarkErr error

func BenchmarkMoneyAdd(b *testing.B) {
	b.ReportAllocs()
	m := NewMoney(12345)
	for i := 0; i < b.N; i++ {
		moneyBenchmarkSink, moneyBenchmarkErr = m.Add(NewMoney(int64(i & 1023)))
	}
}
