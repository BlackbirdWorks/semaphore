package attrstack_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules/parser/internal/attrstack"
)

// TestStack pushes and pops around the inline/spill boundary; after each step the length and the top must match a
// plain slice.
func TestStack(t *testing.T) {
	t.Parallel()

	const (
		clearOp = -1
		popOp   = 0
	)

	tests := []struct {
		name    string
		ops     []int // > 0: push that value, 0: pop, -1: clear
		reserve int
	}{
		{name: "inline only", ops: []int{1, 2, 3, 4, popOp, popOp, 5}},
		{name: "spill and pop back", ops: []int{1, 2, 3, 4, 5, popOp, 6, 7, 8, popOp, popOp, popOp, popOp}},
		{
			name: "spill clear spill",
			ops:  []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, clearOp, 11, 12, 13, 14, 15, 16, 17, 18, 19, popOp, 17},
		},
		{name: "clear after pop to boundary", ops: []int{1, 2, 3, 4, 5, popOp, clearOp, 1, 2, 3, 4, 9}},
		{name: "deeper than twice the inline entries", ops: []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, popOp, popOp, 11}},
		{
			name:    "spill reserved first",
			reserve: 12,
			ops: []int{
				1,
				2,
				3,
				4,
				5,
				6,
				7,
				8,
				9,
				10,
				11,
				12,
				13,
				14,
				15,
				16,
				17,
				18,
				19,
				20,
				popOp,
				popOp,
				clearOp,
				21,
			},
		},
		{name: "reserve that is not needed", reserve: 3, ops: []int{1, 2, 3, popOp, 4}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				stack attrstack.Stack
				want  []any
			)

			stack.Reserve(tt.reserve)

			for i, step := range tt.ops {
				switch {
				case step > 0:
					stack.Push(step)

					want = append(want, step)
				case step == popOp:
					stack.Pop()

					want = want[:len(want)-1]
				default:
					stack.Clear()

					want = want[:0]
				}

				require.Len(t, want, stack.Len(), "op %d: length", i)

				if stack.Len() > 0 {
					require.Equal(t, want[len(want)-1], stack.Top(), "op %d: top", i)
				}
			}
		})
	}
}
