package parser_test

import (
	"math"
	"math/big"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules/parser"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	compiledName = "compiled"
	visitorName  = "visitor"
)

func decimalPlusOne(n int) string {
	return new(big.Int).Add(big.NewInt(int64(n)), big.NewInt(1)).String()
}

func decimalMinusOne(n int) string {
	return new(big.Int).Sub(big.NewInt(int64(n)), big.NewInt(1)).String()
}

// TestIntegerLiteralBoundsBothImplementations runs the integer literals around the bounds of int through
// the compiled evaluator and through the original ANTLR visitor: both must return the exact result or an
// error, and never wrap the literal around.
func TestIntegerLiteralBoundsBothImplementations(t *testing.T) {
	t.Parallel()

	maxInt, minInt := strconv.Itoa(math.MaxInt), strconv.Itoa(math.MinInt)

	tests := []struct {
		name    string
		rule    string
		value   int
		want    bool
		wantErr bool
	}{
		{name: "max int", rule: fixtures.QueryXEq + maxInt, value: math.MaxInt, want: true},
		{name: "min int", rule: fixtures.QueryXEq + minInt, value: math.MinInt, want: true},
		{name: "max int + 1", rule: fixtures.QueryXEq + decimalPlusOne(math.MaxInt), value: math.MinInt, wantErr: true},
		{
			name:    "min int - 1",
			rule:    fixtures.QueryXEq + decimalMinusOne(math.MinInt),
			value:   math.MaxInt,
			wantErr: true,
		},
		{name: "uint64 max does not wrap to -1", rule: `x eq 18446744073709551615`, value: -1, wantErr: true},
		{name: "2^32 does not wrap to 0", rule: `x eq 4294967296`, value: 0, want: false},
		{name: "list with max int", rule: `x in [1, ` + maxInt + `]`, value: math.MaxInt, want: true},
		{name: "list with max int + 1", rule: `x in [1, ` + decimalPlusOne(math.MaxInt) + `]`, value: 1, wantErr: true},
		{
			name:    "list with uint64 max does not wrap to -1",
			rule:    `x in [18446744073709551615]`,
			value:   -1,
			wantErr: true,
		},
		{name: "list with 2^32 does not wrap to 0", rule: `x in [4294967296, 5]`, value: 0, want: false},
		{name: "huge list element", rule: `x in [1, 99999999999999999999999999999999999999]`, value: 1, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			items := map[string]any{"x": tt.value}

			ev, err := parser.NewEvaluator(tt.rule)
			require.NoError(t, err)

			compiled, compiledErr := ev.Process(items)
			visited, visitedErr, _ := visitorProcess(parseTree(t, tt.rule), items)

			if tt.wantErr {
				require.Error(t, compiledErr, compiledName)
				require.Error(t, visitedErr, visitorName)
				assert.False(t, compiled)
				assert.False(t, visited)

				return
			}

			assert.NoError(t, compiledErr, compiledName)
			assert.NoError(t, visitedErr, visitorName)
			assert.Equal(t, tt.want, compiled, compiledName)
			assert.Equal(t, tt.want, visited, visitorName)
		})
	}
}
