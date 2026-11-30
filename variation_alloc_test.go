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

// tierFlagsYAML is count flags like those of [loadtest.ManyFlagsYAML], but the query of a flag reads an attribute of
// the context, not the key: every key gets the same answer from it, so the rows that send a new key evaluate the same
// path as the rows that send the same key again.
func tierFlagsYAML(count int) string {
	var out strings.Builder

	for i := range count {
		fmt.Fprintf(&out, "flag-%d:\n  trackEvents: false\n  variations:\n    A: true\n    B: false\n", i)

		switch i % 3 {
		case 0:
			out.WriteString("  defaultRule:\n    variation: A\n")
		case 1:
			out.WriteString("  targeting:\n    - query: tier eq \"vip\"\n      variation: A\n")
			out.WriteString("  defaultRule:\n    variation: B\n")
		default:
			out.WriteString("  defaultRule:\n    percentage:\n      A: 50\n      B: 50\n")
		}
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
// 100 flags. The budget of a row is the figure measured, with and without -race: the flags that the rows evaluate in
// bulk have no query, because the rule engine takes the maps of its queries from a [sync.Pool] that the race
// detector empties at random. The rows that evaluate a query come twice: "same key again" evaluates one key over and
// over, and the map of a query context keeps the box of the key it was last filled from, so it allocates one less
// than "new key", which gives every evaluation another key, as the traffic of many users does. "new key" is the
// figure that production pays. The contexts of the new keys are made before the measure.
//
// A row fails only when its figure is more than 10% above the budget (one more for a budget under 10). The budget
// is the figure that was measured, and the rest is headroom.
//   - The figure rose: the change allocates more on the hot path of the engine. Remove the allocation. If it is needed,
//     say why in the pull request, and set the new figure here.
//   - The figure fell by more than 10%: the test logs a hint, it does not fail. Lower the budget so that the gain is
//     kept.
//
// The test is not parallel on purpose: AllocsPerRun counts the allocations of the parallel tests too.
//
//nolint:paralleltest // AllocsPerRun counts allocations from concurrent tests across the process
func TestGoFeatureFlag_AllocationsBudget(t *testing.T) {
	flags := allocClient(t, loadtest.ManyFlagsYAML(100))
	poolFree := allocClient(t, poolFreeFlagsYAML(100))
	tiered := allocClient(t, tierFlagsYAML(100))
	ctx := ffcontext.NewEvaluationContextBuilder("user-1").AddCustom("tier", "vip").Build()

	// the contexts of the rows that send a new key: the same attributes, a different key each
	const distinctKeys = 512

	keyed := make([]ffcontext.EvaluationContext, distinctKeys)
	for i := range keyed {
		keyed[i] = ffcontext.NewEvaluationContextBuilder(fmt.Sprintf("user-%06d", i)).AddCustom("tier", "vip").Build()
	}

	next := 0
	newKey := func() ffcontext.EvaluationContext {
		next = (next + 1) % distinctKeys

		return keyed[next]
	}

	tests := []struct {
		run func() (any, error)
		// want is the answer of the row: a row that does not hold it measured another path.
		want           any
		name           string
		wantAllocs     float64
		wantRaceAllocs float64
		// noRace leaves the row out of a build with the race detector, which drops items of the pool of the query maps.
		noRace bool
	}{
		{
			name: "bool variation, no rule", want: true, wantAllocs: 1, wantRaceAllocs: 1,
			run: func() (any, error) { return flags.BoolVariation("flag-0", ctx, false) },
		},
		{
			name: "bool variation, query, same key again", want: true, wantAllocs: 2, wantRaceAllocs: 2,
			run: func() (any, error) { return tiered.BoolVariation("flag-1", ctx, true) },
		},
		{
			name: "bool variation, query, new key", want: true, wantAllocs: 3, wantRaceAllocs: 3,
			run: func() (any, error) { return tiered.BoolVariation("flag-1", newKey(), true) },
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
		{
			name: "all flags state, 100 flags, a third with a query, same key again", want: 100,
			wantAllocs: 49, noRace: true,
			run: func() (any, error) {
				states := tiered.AllFlagsState(ctx)

				return len(states.GetFlags()), nil
			},
		},
		{
			name: "all flags state, 100 flags, a third with a query, new key", want: 100,
			wantAllocs: 50, noRace: true,
			run: func() (any, error) {
				states := tiered.AllFlagsState(newKey())

				return len(states.GetFlags()), nil
			},
		},
	}

	for _, tt := range tests {
		if raceBuild && tt.noRace {
			continue
		}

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
