package flagruntime_test

import (
	"context"
	"fmt"
	"runtime"
	"runtime/debug"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/loadtest"
	"github.com/blackbirdworks/semaphore/testhelpers/allocguard"
)

// buildSamples is how many single builds the least figure is taken over without the race detector (a build of 1,000
// flags takes 70 ms there). A build allocates the same number of times every time, but AllocsPerRun counts the mallocs
// of the whole process, and some runs measured one or two more, never fewer. The cause is the Go runtime: a type
// assertion or type switch that takes the slow path refreshes the cache of its call site with probability 1 in 1024
// (`cheaprand()&1023` in runtime/iface.go), and building that cache allocates. A build runs hundreds of thousands of
// assertions (the ANTLR parser, the YAML decoder), so a few caches refresh by chance in the first runs of a process,
// and fewer later, as the caches fill. Warming up cannot remove it, because the refresh is random. The noise is only
// ever added, so the least of many runs is the build alone: with three samples about one test run in ten saw only
// noisy samples and failed, with fifteen none did in 90 runs.
const buildSamples = 15

// raceBuildSamples is the same under the race detector, where a build takes seconds and the figure is a lower bound.
const raceBuildSamples = 3

// leastAllocs is the allocations that one run of work makes by itself: the least of samples runs, each measured alone
// with [testing.AllocsPerRun], which counts the mallocs of the whole process (other work, such as a refresh of a
// runtime type-assertion cache, adds to a sample but never takes from it). The garbage collector is off while the
// samples run, and it runs once before them.
func leastAllocs(samples int, work func()) float64 {
	previous := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(previous)

	runtime.GC()

	least := testing.AllocsPerRun(1, work)

	for range samples - 1 {
		least = min(least, testing.AllocsPerRun(1, work))
	}

	return least
}

// TestBuilder_Build_AllocationsBudget is the allocation guard of a reload: the allocations of building a generation
// whose one flags object holds 1,000 flags (a third of them with a query, which is compiled when the flag
// is validated), from a builder that has parsed nothing, so every flag is parsed, validated and built. The figure of
// a row is exact without the race detector, and under -race it is a lower bound (see the row).
//
// A row fails only when its figure is more than 10% above the budget (one more for a budget under 10). The budget
// is the figure that was measured, and the rest is headroom.
//   - The figure rose: a reload allocates more. Remove the allocation. If it is needed, say why in the pull request,
//     and set the new figure here.
//   - The figure fell by more than 10%: the test logs a hint, it does not fail. Lower the budget so that the gain is
//     kept.
//
// The test is not parallel on purpose: AllocsPerRun counts the allocations of the parallel tests too.
//
//nolint:paralleltest // AllocsPerRun counts allocations from concurrent tests across the process
func TestBuilder_Build_AllocationsBudget(t *testing.T) {
	tests := []struct {
		name       string
		flags      int
		wantAllocs float64
	}{
		{name: "1000 flags", flags: 1000, wantAllocs: 247751},
	}

	samples := buildSamples
	if raceBuild {
		samples = raceBuildSamples
	}

	for _, tt := range tests {
		published := content(1, objs{
			flagsName: obj(flagruntime.KindFlags, []byte(loadtest.ManyFlagsYAML(tt.flags))),
			setsName:  setsObj(t, fset("tenant", src(flagsName), keyA)),
		})
		svc := newService(t)

		var (
			built  *flagruntime.Built
			errRun error
		)

		allocs := leastAllocs(samples, func() {
			built, errRun = flagruntime.NewBuilder(svc, flagruntime.BuilderOptions{}).
				Build(context.Background(), published)
		})

		require.NoError(t, errRun, tt.name)
		assert.Equal(t, 1, built.Stats.Rebuilt, "%s: the flag set is built", tt.name)
		assert.Equal(t, 2, built.Stats.Parsed, "%s: both objects are parsed", tt.name)

		t.Logf("%-12s %v allocations per build", tt.name, allocs)

		if raceBuild {
			// a build takes thousands of items out of sync.Pools, which the race detector empties at random: the figure of a
			// build under -race is a little above the exact one, by a different amount each time. The exact figure is
			// asserted by the build without the race detector (task test-alloc-guard, a step of the CI job of this package)
			assert.GreaterOrEqual(t, allocs, tt.wantAllocs, "%s: a race build allocates at least as much", tt.name)

			continue
		}

		allocguard.Assert(t, fmt.Sprintf("build of %d flags", tt.flags), tt.wantAllocs, allocs)
	}
}
