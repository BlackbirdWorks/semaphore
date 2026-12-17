package flagdef_test

import "testing"

// BenchmarkSameDefinition measures the comparison of two flags that say the same, as a reload does for every flag.
func BenchmarkSameDefinition(b *testing.B) {
	left, right := baseDefinition(), baseDefinition()

	if !left.SameDefinition(right) {
		b.Fatal("the flags differ")
	}

	b.ReportAllocs()

	for range b.N {
		left.SameDefinition(right)
	}
}
