// Package allocguard reports a failed allocation guard in words that say what to do.
//
// The guards (the tests named Test...AllocationsBudget) hold the number of allocations of each path to its budget. The
// budget is the figure that was measured, and a figure up to 10% above it passes (one more for a budget under 10): only
// a figure above that fails the row, and the message says how to find the new allocation. A figure that fell passes,
// and when it fell by more than 10% the test logs a hint to lower the budget.
package allocguard

import (
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
)

// Docs is the page and the section that describe the guard and how to update a budget.
const Docs = "docs/dev/performance.md#allocation-guard"

const roseText = "allocation guard: %s: budget %v, measured %v: the figure ROSE by %v (a regression). " +
	"Find the new allocation: in the package directory run " +
	"`go test -pgo=off -run '^%s$' -memprofile mem.out -memprofilerate=1`, then " +
	"`go tool pprof -sample_index=alloc_objects -top mem.out`. Remove it, or say why it is needed in the pull " +
	"request and set the new budget in the row. See %s"

const lowerText = "allocation guard: %s: budget %v, measured %v: the figure fell by more than 10%%. " +
	"Lower the budget to %v in the same pull request, so the gain is kept. See %s"

// smallBudget is the budget under which the tolerance is one allocation.
const smallBudget = 10

// tolerance is how far a figure may be above its budget and still pass: 10% (rounded down), one for a small budget.
func tolerance(budget float64) float64 {
	if budget < smallBudget {
		return 1
	}

	return math.Floor(budget / smallBudget)
}

// Message is the failure text of a row, or "" when the measured figure is at most 10% above the budget. The text names
// the path, the budget and the measured figure, says that the figure ROSE, and how to find the allocation.
// The test is the name of the test that holds the row (t.Name() of the top-level test).
func Message(path, test string, budget, measured float64) string {
	if measured <= budget+tolerance(budget) {
		return ""
	}

	return fmt.Sprintf(roseText, path, budget, measured, measured-budget, test, Docs)
}

// Hint is the advice to lower the budget of a row whose figure fell by more than 10%, or "" for any other figure.
func Hint(path string, budget, measured float64) string {
	if measured >= budget-tolerance(budget) {
		return ""
	}

	return fmt.Sprintf(lowerText, path, budget, measured, measured, Docs)
}

// Assert fails the test when the measured figure of a path is more than 10% above its budget (see [Message]), and
// logs the [Hint] when it is more than 10% below.
func Assert(tb testing.TB, path string, budget, measured float64) {
	tb.Helper()

	if msg := Message(path, rootTest(tb.Name()), budget, measured); msg != "" {
		assert.Fail(tb, msg)

		return
	}

	if hint := Hint(path, budget, measured); hint != "" {
		tb.Logf("%s", hint)
	}
}

// rootTest is the name of the top-level test of a (sub)test name.
func rootTest(name string) string {
	for i := range len(name) {
		if name[i] == '/' {
			return name[:i]
		}
	}

	return name
}
