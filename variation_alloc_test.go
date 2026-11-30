package ffclient_test

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ffclient "github.com/blackbirdworks/semaphore"
	"github.com/blackbirdworks/semaphore/ffcontext"
	"github.com/blackbirdworks/semaphore/internal/loadtest"
	"github.com/blackbirdworks/semaphore/retriever/fileretriever"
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

// poolFreeFlagsYAML is count flags without a query: a static one and one with a percentage rollout in turn.
func poolFreeFlagsYAML(count int) string {
	var out strings.Builder

	for i := range count {
		fmt.Fprintf(&out, "flag-%d:\n  trackEvents: false\n  variations:\n    A: true\n    B: false\n", i)

		if i%2 == 0 {
			out.WriteString("  defaultRule:\n    variation: A\n")

			continue
		}

		out.WriteString("  defaultRule:\n    percentage:\n      A: 50\n      B: 50\n")
	}

	return out.String()
}

// allocClient starts a client on the flags, closed at the end of the test.
func allocClient(t *testing.T, flags string) *ffclient.GoFeatureFlag {
	t.Helper()

	path := filepath.Join(t.TempDir(), "flags.yaml")
	require.NoError(t, os.WriteFile(path, []byte(flags), 0o600))

	client, err := ffclient.New(
		&ffclient.Config{PollingInterval: time.Hour, Retriever: &fileretriever.Retriever{Path: path}},
	)
	require.NoError(t, err)
	t.Cleanup(client.Close)

	return client
}

// TestGoFeatureFlag_AllocationsBudget is the allocation guard of the engine: the allocations of one evaluation of a
// flag without a rule, with a query and with a percentage rollout, and of the state of all the flags of a flag set of
// 100 flags. The figure of a row is exact, with and without -race: the flags that the rows evaluate in bulk have no
// query, because the rule engine takes the maps of its queries from a [sync.Pool] that the race detector empties at
// random. The query row evaluates one key over and over, and the map of a query context keeps the box of the key it was
// last filled from, so a query evaluation of a new key allocates one more than the row says (3).
//
// A row that fails says one of two things.
//   - The figure rose: the change allocates more on the hot path of the engine. Remove the allocation. If it is needed,
//     say why in the pull request, and set the new figure here.
//   - The figure fell: an optimisation worked. Lower the figure, so that the gain is kept.
//
// The test is not parallel on purpose: AllocsPerRun counts the allocations of the parallel tests too.
//
//nolint:paralleltest // AllocsPerRun counts allocations from concurrent tests across the process
func TestGoFeatureFlag_AllocationsBudget(t *testing.T) {
	flags := allocClient(t, loadtest.ManyFlagsYAML(100))
	poolFree := allocClient(t, poolFreeFlagsYAML(100))
	ctx := ffcontext.NewEvaluationContextBuilder("user-1").AddCustom("tier", "vip").Build()

	tests := []struct {
		run func() (any, error)
		// want is the answer of the row: a row that does not hold it measured another path.
		want           any
		name           string
		wantAllocs     float64
		wantRaceAllocs float64
	}{
		{
			name: "bool variation, no rule", want: true, wantAllocs: 1, wantRaceAllocs: 1,
			run: func() (any, error) { return flags.BoolVariation("flag-0", ctx, false) },
		},
		{
			name: "bool variation, query", want: true, wantAllocs: 2, wantRaceAllocs: 2,
			run: func() (any, error) { return flags.BoolVariation("flag-1", ctx, true) },
		},
		{
			name: "bool variation, percentage", want: false, wantAllocs: 1, wantRaceAllocs: 1,
			run: func() (any, error) { return flags.BoolVariation("flag-2", ctx, false) },
		},
		{
			name: "all flags state, 100 flags", want: 100, wantAllocs: 16, wantRaceAllocs: 16,
			run: func() (any, error) {
				states := poolFree.AllFlagsState(ctx)

				return len(states.GetFlags()), nil
			},
		},
	}

	for _, tt := range tests {
		var (
			got    any
			runErr error
		)

		allocs := steadyAllocs(func() { got, runErr = tt.run() })

		require.NoError(t, runErr, tt.name)
		assert.Equal(t, tt.want, got, "%s: the answer of the path that is measured", tt.name)

		want := tt.wantAllocs
		if raceBuild {
			want = tt.wantRaceAllocs
		}

		t.Logf("%-30s %v allocations per call", tt.name, allocs)
		allocguard.Assert(t, fmt.Sprintf("%s (race build: %t)", tt.name, raceBuild), want, allocs)
	}
}
