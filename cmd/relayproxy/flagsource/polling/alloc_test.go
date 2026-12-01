package polling_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
)

// The allocations of one steady-state pass (nothing changed, one flag set file and one flag file, memory store, no
// tracing). Both are the figures measured on main (8f501602d) and on this branch: tracing off must cost nothing more.
// The race detector adds allocations of its own, so the unit run with it has its own figure.
const (
	pollAllocBudget     = 166
	pollRaceAllocBudget = 169
)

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
		require.NoError(t, src.Poll(t.Context(), out))

		for len(out) > 0 {
			<-out
		}
	})

	budget := pollAllocBudget
	if raceBuild {
		budget = pollRaceAllocBudget
	}

	assert.LessOrEqual(t, got, float64(budget))
}
