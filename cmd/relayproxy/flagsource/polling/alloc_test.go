package polling_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
)

// pollAllocBudget is the allocations of one steady-state pass (nothing changed, two objects, memory store, no tracing).
// 166 is the figure measured on main (8f501602d) and on this branch: tracing off must cost nothing more.
const pollAllocBudget = 166

// A pass with OpenTelemetry off allocates what a pass allocated before tracing existed.
//
//nolint:paralleltest // testing.AllocsPerRun counts the whole process: the test must not run beside another.
func TestSource_Poll_SteadyStateAllocationsBudget(t *testing.T) {
	store := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
	src := newSource(t, store, nil)

	out := make(chan flagsource.Event, 4096)

	// The first pass sends the events; the next ones are the steady state (they send the end event only).
	require.NoError(t, src.Poll(t.Context(), out))
	require.NotEmpty(t, out)

	for len(out) > 0 {
		<-out
	}

	got := testing.AllocsPerRun(200, func() {
		if err := src.Poll(t.Context(), out); err != nil {
			t.Fatal(err)
		}

		for len(out) > 0 {
			<-out
		}
	})

	assert.LessOrEqual(t, got, float64(pollAllocBudget))
}
