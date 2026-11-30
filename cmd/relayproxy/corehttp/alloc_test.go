package corehttp_test

import (
	"context"
	"runtime"
	"runtime/debug"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/corehttp"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/helper"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
	"github.com/blackbirdworks/semaphore/ffcontext"
)

// hotPath is what a request does before its handler runs the evaluation: it authenticates the key (the flag set is
// resolved once and kept in the context) and evaluates one flag.
type hotPath struct {
	resolver service.FlagSetResolver
}

func (h hotPath) authenticate(tb testing.TB) {
	tb.Helper()

	_, ok := helper.AuthenticateFlagSet(tb.Context(), h.resolver, tenantKey)
	require.True(tb, ok)
}

// evaluate uses a flag that does not track its events: the evaluation of a tracked flag makes an event for the
// exporters of the core, which would add the cost of the event to the measure.
func (h hotPath) evaluate(tb testing.TB) {
	tb.Helper()

	flagSet, err := h.resolver.FlagSet(tenantKey)
	require.NoError(tb, err)

	evalCtx := ffcontext.NewEvaluationContext("user-1")
	_, err = flagSet.RawVariation(context.Background(), "untracked-flag", evalCtx, nil)
	require.NoError(tb, err)
}

func newHotPath(tb testing.TB) hotPath {
	tb.Helper()

	return hotPath{resolver: corehttp.NewAdapter(newV2(tb).core)}
}

// TestHotPath_AllocationsBudget pins the allocations of the authentication and of one evaluation on the v2 path to the
// exact figure they are measured at: the authentication allocates once, one evaluation twice. A figure that rose is a
// regression to fix; one that fell is a gain to keep: set the row to the new figure on purpose. The figures hold under
// -race too. It is not parallel on purpose: AllocsPerRun counts the
// allocations of the parallel tests too, and the smallest of several samples drops the ones of other goroutines.
//
//nolint:paralleltest // AllocsPerRun counts allocations from concurrent tests across the process
func TestHotPath_AllocationsBudget(t *testing.T) {
	path := newHotPath(t)

	tests := []struct {
		run        func(hotPath, testing.TB)
		name       string
		wantAllocs float64
	}{
		{name: "authentication", run: hotPath.authenticate, wantAllocs: 1},
		{name: "single evaluation", run: hotPath.evaluate, wantAllocs: 2},
	}
	for _, tt := range tests {
		got := steadyAllocs(func() { tt.run(path, t) })

		assert.Positive(t, got, "%s: the measure sees the allocations", tt.name)
		assert.InDelta(t, tt.wantAllocs, got, 0, "%s: allocations per operation", tt.name)
	}

	assertValueAllocationsBudget(t)
}

// allocSamples is how many single runs steadyAllocs measures.
const allocSamples = 100

// steadyAllocs is the allocations that one run of work makes by itself: the least of [allocSamples] runs, each
// measured alone with [testing.AllocsPerRun], which counts the mallocs of the whole process. A goroutine that runs
// meanwhile adds to a sample but never takes from it, and a [sync.Pool] that lost an item (it always can, under the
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

func BenchmarkAuthenticateFlagSet(b *testing.B) {
	path := newHotPath(b)

	b.ReportAllocs()

	for b.Loop() {
		path.authenticate(b)
	}
}

func BenchmarkSingleEvaluation(b *testing.B) {
	path := newHotPath(b)

	b.ReportAllocs()

	for b.Loop() {
		path.evaluate(b)
	}
}
