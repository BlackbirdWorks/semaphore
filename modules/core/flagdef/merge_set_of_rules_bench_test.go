package flagdef_test

import (
	"slices"
	"strconv"
	"testing"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// BenchmarkMergeSetOfRules merges 2000 updates into 2000 rules: half of the updates edit a rule, the other half are
// added.
func BenchmarkMergeSetOfRules(b *testing.B) {
	const count = 2000

	initial := make([]flagdef.Rule, count)
	updates := make([]flagdef.Rule, count)

	for i := range count {
		initial[i] = flagdef.Rule{Name: new("rule-" + strconv.Itoa(i)), VariationResult: new("a")}
		updates[i] = flagdef.Rule{Name: new("rule-" + strconv.Itoa(i+count/2)), VariationResult: new("b")}
	}

	b.ReportAllocs()

	for b.Loop() {
		_ = flagdef.MergeSetOfRules(slices.Clone(initial), updates)
	}
}
