//go:build 386

package integrationtests_test

import (
	"fmt"
	"math"
	"strconv"
	"testing"

	"github.com/open-feature/go-sdk/openfeature"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestCompat32BitChild is run by TestCompat/Client32Bit (inprocess_compat_32bit_test.go) with GOARCH=386, against the
// relay and the flag set of the parent run (the parent published them). It pins what an in-process client of a 32-bit
// build sees: its evaluator reads the numbers of the configuration into a 32-bit int, so a number above 2^31-1 wraps.
// The relay answers the same flags correctly (64 bits); that answer is what the remote provider of the same process
// returns, and the rows below say it in each comment.
func TestCompat32BitChild(t *testing.T) {
	t.Parallel()

	require.Equal(t, 32, strconv.IntSize, "this test is built for a 32-bit target")

	pair := newCompatPair(t, extras(t, compatSet))

	tests := []struct {
		name, kind, flag string
		attrs            map[string]any
		want             compatAnswer
		// wide is the relay's own answer of a number that does not fit 32 bits: the Go spec leaves the conversion of
		// such a float64 to int to the implementation (a wrap with the soft-float toolchain, the "integer indefinite"
		// -2^31 of the hardware conversion), so the row pins what holds on every toolchain: the 32-bit client answers
		// a number of 32 bits that is not the relay's answer, with the reason of the relay.
		wide int64
	}{
		// what a 32-bit client sees; the relay's own answer is 2147483647
		{
			name: "int max31m1", kind: kindInt, flag: "compat_int_max31m1",
			want: compatAnswer{Value: int64(math.MaxInt32), Reason: openfeature.StaticReason},
		},
		// what a 32-bit client sees; the relay's own answer is 2147483648
		{
			name: "int p31 wraps", kind: kindInt, flag: "compat_int_p31",
			want: compatAnswer{Value: int64(math.MinInt32), Reason: openfeature.StaticReason},
		},
		// what a 32-bit client sees; the relay's own answer is 4294967297
		{
			name: "int p32p1 wraps", kind: kindInt, flag: "compat_int_p32p1",
			wide: 1<<32 + 1,
		},
		// what a 32-bit client sees; the relay's own answer is 9007199254740992
		{
			name: "int p53 wraps", kind: kindInt, flag: "compat_int_p53",
			wide: 1 << 53,
		},
		// what a 32-bit client sees; the relay's own answer is 2147483648.5
		{
			name: "float p31 agrees", kind: kindFloat, flag: "compat_float_p31",
			want: compatAnswer{Value: 2147483648.5, Reason: openfeature.StaticReason},
		},
		// what a 32-bit client sees; the relay's own answer is 9007199254740992 (the float rounds .5 away)
		{
			name: "float p53 agrees", kind: kindFloat, flag: "compat_float_p53",
			want: compatAnswer{Value: 9007199254740992.0, Reason: openfeature.StaticReason},
		},
		// what a 32-bit client sees; the relay's own answer is hit
		{
			name: "eq p31 agrees", kind: kindString, flag: "compat_eq_p31", attrs: map[string]any{attrNumber: int64(1) << 31},
			want: compatAnswer{Value: "hit", Reason: openfeature.TargetingMatchReason},
		},
		// what a 32-bit client sees; the relay's own answer is hit
		{
			name: "eq p53 agrees", kind: kindString, flag: "compat_eq_p53", attrs: map[string]any{attrNumber: int64(1) << 53},
			want: compatAnswer{Value: "hit", Reason: openfeature.TargetingMatchReason},
		},
		// what a 32-bit client sees; the relay's own answer is hit
		{
			name: "gt max31m1 with 2^31 misses", kind: kindString, flag: "compat_gt_max31m1",
			attrs: map[string]any{attrNumber: int64(1) << 31},
			want:  compatAnswer{Value: "miss", Reason: openfeature.DefaultReason},
		},
	}

	for _, tt := range tests {
		t.Run(fmt.Sprintf("%s %v", tt.name, tt.attrs), func(t *testing.T) {
			t.Parallel()

			ctx := openfeature.NewEvaluationContext(memberKey, tt.attrs)

			got := answer(t, pair.inProcess, tt.kind, tt.flag, ctx)

			if tt.wide != 0 {
				assert.Equal(t, openfeature.StaticReason, got.Reason)
				assert.Empty(t, got.Err)
				require.IsType(t, int64(0), got.Value)
				assert.GreaterOrEqual(t, got.Value, int64(math.MinInt32), "a 32-bit number")
				assert.LessOrEqual(t, got.Value, int64(math.MaxInt32), "a 32-bit number")
				assert.NotEqual(t, tt.wide, got.Value, "not the relay's answer")

				return
			}

			assert.Equal(t, tt.want, got)
		})
	}

	// the percentage buckets are the same on a 32-bit client as the relay's own answer
	t.Run("percentage buckets agree", func(t *testing.T) {
		t.Parallel()

		counts := map[any]int{}

		for i := range 300 {
			ctx := openfeature.NewEvaluationContext(fmt.Sprintf("user-%d", i), nil)
			remote := answer(t, pair.remote, kindString, "compat_percentage", ctx)

			assert.Equal(t, remote, answer(t, pair.inProcess, kindString, "compat_percentage", ctx), "key user-%d", i)

			counts[remote.Value]++
		}

		assert.Len(t, counts, 2, "both variations are served: %v", counts)
	})
}
