// Package allocguard reports a failed allocation guard in words that say what to do.
//
// The guards (the tests named Test...AllocationsBudget) assert an exact number of allocations for each path. A figure
// that moved fails the row, and the message says which way it moved and how to update the budget.
package allocguard

import (
	"fmt"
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

const fellText = "allocation guard: %s: budget %v, measured %v: the figure FELL by %v (an improvement). " +
	"Lower the budget to %v in the same pull request, so the gain is kept. See %s"

// Message is the failure text of a row, or "" when the measured figure is the budget. The text names the path, the
// budget and the measured figure, says whether the figure ROSE or FELL, and what to do in each case.
// The test is the name of the test that holds the row (t.Name() of the top-level test).
func Message(path, test string, budget, measured float64) string {
	switch {
	case measured > budget:
		return fmt.Sprintf(roseText, path, budget, measured, measured-budget, test, Docs)
	case measured < budget:
		return fmt.Sprintf(fellText, path, budget, measured, budget-measured, measured, Docs)
	default:
		return ""
	}
}

// Assert fails the test when the measured figure of a path is not exactly its budget. It uses [Message].
func Assert(tb testing.TB, path string, budget, measured float64) {
	tb.Helper()

	if msg := Message(path, rootTest(tb.Name()), budget, measured); msg != "" {
		assert.Fail(tb, msg)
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
