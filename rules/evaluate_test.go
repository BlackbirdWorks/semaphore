package rules_test

import (
	"math"
	"math/big"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const xInZero = `x in [0, `

// plusOne / minusOne return the decimal string of n+1 / n-1 without any overflow.
func plusOne(n int) string { return new(big.Int).Add(big.NewInt(int64(n)), big.NewInt(1)).String() }

func minusOne(n int) string { return new(big.Int).Sub(big.NewInt(int64(n)), big.NewInt(1)).String() }

func x(v any) map[string]any { return map[string]any{"x": v} }

// TestEvaluate also checks that an integer literal is either evaluated with its exact value or rejected
// with an error: it must never silently wrap around into another integer.
func TestEvaluate(t *testing.T) {
	t.Parallel()

	maxInt, minInt := strconv.Itoa(math.MaxInt), strconv.Itoa(math.MinInt)
	hugeDigits := strings.Repeat("9", 41)

	tests := []struct {
		items   map[string]any
		name    string
		rule    string
		want    bool
		wantErr bool
	}{
		// strings
		{name: "string equal", rule: `x eq "abc"`, items: x("abc"), want: true},
		{name: "string not equal", rule: `x eq "abc"`, items: x("abd"), want: false},
		{name: "unquoted string is a syntax error", rule: `x eq abc`, items: x("abc"), wantErr: true},

		// single literals
		{name: "zero", rule: `x eq 0`, items: x(0), want: true},
		{name: "negative zero", rule: `x eq -0`, items: x(0), want: true},
		{name: "small negative", rule: `x eq -42`, items: x(-42), want: true},
		{name: "max int", rule: fixtures.QueryXEq + maxInt, items: x(math.MaxInt), want: true},
		{name: "min int", rule: fixtures.QueryXEq + minInt, items: x(math.MinInt), want: true},
		{name: "max int is not min int", rule: fixtures.QueryXEq + maxInt, items: x(math.MinInt), want: false},
		{name: "max int gt", rule: `x gt ` + minInt, items: x(math.MaxInt), want: true},
		{name: "max int + 1", rule: fixtures.QueryXEq + plusOne(math.MaxInt), items: x(math.MinInt), wantErr: true},
		{name: "min int - 1", rule: fixtures.QueryXEq + minusOne(math.MinInt), items: x(math.MaxInt), wantErr: true},
		{name: "uint64 max does not wrap to -1", rule: `x eq 18446744073709551615`, items: x(-1), wantErr: true},
		{name: "2^32 does not wrap to 0", rule: `x eq 4294967296`, items: x(0), want: false},
		{name: "huge digit string", rule: fixtures.QueryXEq + hugeDigits, items: x(0), wantErr: true},
		{name: "huge negative digit string", rule: `x eq -` + hugeDigits, items: x(0), wantErr: true},
		{name: "huge literal after a valid or", rule: `x eq 1 or x eq ` + hugeDigits, items: x(5), wantErr: true},

		// lists
		{name: "list with max int", rule: xInZero + maxInt + `]`, items: x(math.MaxInt), want: true},
		{name: "list with zero", rule: xInZero + maxInt + `]`, items: x(0), want: true},
		{name: "list miss", rule: xInZero + maxInt + `]`, items: x(math.MinInt), want: false},
		// the grammar does not accept negative integers in a list (INT is unsigned): syntax error, not a wrap.
		{name: "list with min int is a syntax error", rule: `x in [` + minInt + `, 1]`, items: x(1), wantErr: true},
		{name: "list with max int + 1", rule: `x in [1, ` + plusOne(math.MaxInt) + `]`, items: x(1), wantErr: true},
		{name: "list with huge first element", rule: `x in [` + hugeDigits + `, 1]`, items: x(1), wantErr: true},
		{
			name:    "list with uint64 max does not wrap to -1",
			rule:    `x in [18446744073709551615]`,
			items:   x(-1),
			wantErr: true,
		},
		{name: "list with 2^32 does not wrap to 0", rule: `x in [4294967296, 5]`, items: x(0), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := rules.Evaluate(tt.rule, tt.items)
			if tt.wantErr {
				require.Error(t, err)
				assert.False(t, got)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}
