package parser_test

import (
	"fmt"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules/parser"
	"github.com/blackbirdworks/semaphore/testhelpers/allocguard"
)

// allocSamples is how many single runs steadyAllocs measures.
const allocSamples = 100

// steadyAllocs is the allocations that one run of work makes by itself: the least of [allocSamples] runs, each
// measured alone with [testing.AllocsPerRun], which counts the mallocs of the whole process. Other work of the process
// (a goroutine, or the runtime, which refreshes its type-assertion caches at random and allocates when it does) adds to
// a sample but never takes from it, and a [sync.Pool] that lost an item (it always can, under the
// race detector, which drops one put in four at random) makes a sample allocate more, so the least sample is the cost
// of a run that finds what it needs in the pools: the same figure in every process, with and without -race. The
// garbage collector is off while the samples run, and it runs once before them: a collection empties the pools too.
//
// The minimum is a best case. It hides an allocation that a run makes only in some runs, however often (even in half of
// them): one clean sample is enough to report the figure without it. Only an allocation made in every run is counted.
func steadyAllocs(work func()) float64 {
	previous := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(previous)

	runtime.GC()

	least := testing.AllocsPerRun(1, work)

	for range allocSamples - 1 {
		least = min(least, testing.AllocsPerRun(1, work))
	}

	return least
}

// TestEvaluator_Process_AllocationsBudget is the allocation guard of the rule engine: the allocations of one call of
// Process on a compiled rule, for the kinds of rule that flags use (a comparison, a list, a version, a nested
// attribute, a logical expression, a list of 1000 strings). The budget of a row is the figure measured, with and
// without -race.
//
// A row fails only when its figure is more than 10% above the budget (one more for a budget under 10). The budget
// is the figure that was measured, and the rest is headroom.
//   - The figure rose: the change allocates more on the hot path of the rules. Remove the allocation. If it is needed,
//     say why in the pull request, and set the new figure here.
//   - The figure fell by more than 10%: the test logs a hint, it does not fail. Lower the budget so that the gain is
//     kept.
//
// The test is not parallel on purpose: AllocsPerRun counts the allocations of the parallel tests too.
//
//nolint:paralleltest // AllocsPerRun counts allocations from concurrent tests across the process
func TestEvaluator_Process_AllocationsBudget(t *testing.T) {
	input := newBenchInput()

	tests := []struct {
		name string
		rule string
		// want is the answer of the rule: a row that does not hold it measured another path.
		want           bool
		wantAllocs     float64
		wantRaceAllocs float64
	}{
		{name: "integer equality", rule: xEqOne, want: false},
		{name: "integer in a list of 5", rule: yInOneToFive, want: false},
		{name: "string equality", rule: `z eq "asdada"`, want: true},
		{
			name: "string in a list of 4",
			rule: `z in ["abcd", "efghijkl", "asdada", "asdoisahdadoihasdoisdwoqeioheqcnac"]`,
			want: true,
		},
		{name: "float comparison", rule: `aa == 123123131.1232313131312312`, want: false},
		{name: "version comparison", rule: `jh gt 1.2.0`, want: true},
		{name: "nested attribute", rule: uPlanEqProAnd, want: true},
		{name: "logical expression", rule: `(x eq 1 or y eq 2) and (z eq "nope" or b > 100)`, want: false},
		{name: "six conditions or-ed", rule: strings.Join(benchConditions(), orOperator), want: false},
		{name: "string in a list of 1000", rule: "z in " + inBenchList(str, 1000), want: false},
	}

	for _, tt := range tests {
		eval, err := parser.NewEvaluator(tt.rule)
		require.NoError(t, err, tt.name)

		var (
			got     bool
			procErr error
		)

		allocs := steadyAllocs(func() { got, procErr = eval.Process(input) })

		require.NoError(t, procErr, tt.name)
		assert.Equal(t, tt.want, got, "%s: the answer of the rule that is measured", tt.name)

		want := tt.wantAllocs
		if raceBuild {
			want = tt.wantRaceAllocs
		}

		t.Logf("%-28s %v allocations per call", tt.name, allocs)
		allocguard.Assert(t, fmt.Sprintf("%s (race build: %t)", tt.name, raceBuild), want, allocs)
	}

	// the control: a call that parses the rule allocates, so the measure above sees allocations when there are some
	control := steadyAllocs(func() { _ = parser.Evaluate(`x eq 1`, input) })

	assert.Positive(t, control, "the control, a call that parses the rule, allocates")
}
