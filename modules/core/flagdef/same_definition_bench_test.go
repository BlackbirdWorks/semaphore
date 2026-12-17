package flagdef_test

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// BenchmarkSameDefinition measures the comparison of two flags that say the same, as a reload does for every flag.
func BenchmarkSameDefinition(b *testing.B) {
	left, right := baseDefinition(), baseDefinition()

	require.True(b, left.SameDefinition(right))

	b.ReportAllocs()

	for range b.N {
		left.SameDefinition(right)
	}
}
