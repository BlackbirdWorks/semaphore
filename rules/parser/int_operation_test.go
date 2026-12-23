package parser_test

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules/parser"
)

func TestIntOperation_CrossTypeComparisons(t *testing.T) {
	t.Parallel()

	const (
		safeIntFloat = 9007199254740992.0
		nextInt64    = int64(9007199254740993)
	)

	tests := []struct {
		left   parser.Operand
		right  parser.Operand
		name   string
		wantEQ bool
		wantNE bool
		wantGT bool
		wantLT bool
		wantGE bool
		wantLE bool
	}{
		{
			name: "float 1e20 greater than MaxInt64", left: 1e20, right: int64(math.MaxInt64),
			wantEQ: false, wantNE: true, wantGT: true, wantLT: false, wantGE: true, wantLE: false,
		},
		{
			name: "float -1e20 less than MinInt64", left: -1e20, right: int64(math.MinInt64),
			wantEQ: false, wantNE: true, wantGT: false, wantLT: true, wantGE: false, wantLE: true,
		},
		{
			name: "+Inf greater than MaxInt64", left: math.Inf(1), right: int64(math.MaxInt64),
			wantEQ: false, wantNE: true, wantGT: true, wantLT: false, wantGE: true, wantLE: false,
		},
		{
			name: "-Inf less than MinInt64", left: math.Inf(-1), right: int64(math.MinInt64),
			wantEQ: false, wantNE: true, wantGT: false, wantLT: true, wantGE: false, wantLE: true,
		},
		{
			name: "NaN on left", left: math.NaN(), right: 10,
			wantEQ: false, wantNE: true, wantGT: false, wantLT: false, wantGE: false, wantLE: false,
		},
		{
			name: "NaN on right", left: 10, right: math.NaN(),
			wantEQ: false, wantNE: true, wantGT: false, wantLT: false, wantGE: false, wantLE: false,
		},
		{
			name: "positive fraction 10.9 vs 10", left: 10.9, right: 10,
			wantEQ: false, wantNE: true, wantGT: true, wantLT: false, wantGE: true, wantLE: false,
		},
		{
			name: "negative fraction -10.9 vs -10", left: -10.9, right: -10,
			wantEQ: false, wantNE: true, wantGT: false, wantLT: true, wantGE: false, wantLE: true,
		},
		{
			name: "exact whole float 10.0 vs 10", left: 10.0, right: 10,
			wantEQ: true, wantNE: false, wantGT: false, wantLT: false, wantGE: true, wantLE: true,
		},
		{
			name: "2^53 float less than 2^53+1 int64", left: safeIntFloat, right: nextInt64,
			wantEQ: false, wantNE: true, wantGT: false, wantLT: true, wantGE: false, wantLE: true,
		},
		{
			name: "2^53+1 int64 greater than 2^53 float", left: nextInt64, right: safeIntFloat,
			wantEQ: false, wantNE: true, wantGT: true, wantLT: false, wantGE: true, wantLE: false,
		},
		{
			name: "int64 MaxInt64 equal", left: int64(math.MaxInt64), right: int64(math.MaxInt64),
			wantEQ: true, wantNE: false, wantGT: false, wantLT: false, wantGE: true, wantLE: true,
		},
		{
			name: "int64 MinInt64 less than MaxInt64", left: int64(math.MinInt64), right: int64(math.MaxInt64),
			wantEQ: false, wantNE: true, wantGT: false, wantLT: true, wantGE: false, wantLE: true,
		},
	}

	intOp := &parser.IntOperation{}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			eq, err := intOp.EQ(tt.left, tt.right)
			require.NoError(t, err)
			assert.Equal(t, tt.wantEQ, eq)

			ne, err := intOp.NE(tt.left, tt.right)
			require.NoError(t, err)
			assert.Equal(t, tt.wantNE, ne)

			gt, err := intOp.GT(tt.left, tt.right)
			require.NoError(t, err)
			assert.Equal(t, tt.wantGT, gt)

			lt, err := intOp.LT(tt.left, tt.right)
			require.NoError(t, err)
			assert.Equal(t, tt.wantLT, lt)

			ge, err := intOp.GE(tt.left, tt.right)
			require.NoError(t, err)
			assert.Equal(t, tt.wantGE, ge)

			le, err := intOp.LE(tt.left, tt.right)
			require.NoError(t, err)
			assert.Equal(t, tt.wantLE, le)
		})
	}
}
