package flagruntime_test

import (
	"context"
	"fmt"
	"math"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
)

// TestScaleOneObjectChange: a change of some flags objects rebuilds exactly the flag sets that list them. Every other
// flag set keeps its pointer, and an object is parsed once per checksum.
func TestScaleOneObjectChange(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		changed     []int
		wantRebuilt []string
		wantParsed  []string
	}{
		{
			name: "one object", changed: []int{3},
			wantRebuilt: scaleSetNames(3), wantParsed: []string{scaleObjectName(3)},
		},
		{
			name: "two objects", changed: []int{0, scaleSets/scaleSetsPerObject - 1},
			wantRebuilt: scaleSetNames(0, scaleSets/scaleSetsPerObject-1),
			wantParsed:  []string{scaleObjectName(0), scaleObjectName(scaleSets/scaleSetsPerObject - 1)},
		},
		{name: "no object", changed: nil, wantRebuilt: []string{}, wantParsed: []string{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var parsed []string

			builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{
				OnParse: func(ev flagruntime.ParseEvent) { parsed = append(parsed, ev.Name) },
			})

			first := buildCommitted(t, builder, scaleVariant(t, scaleSets))
			assert.Len(t, parsed, scaleSets/scaleSetsPerObject+1, "every object once, and the sets document")

			parsed = nil
			second := buildCommitted(t, builder, scaleVariant(t, scaleSets, tt.changed...))

			assert.Equal(t, tt.wantRebuilt, nonNil(sortedStrings(rebuiltNames(second))))
			assert.Equal(t, tt.wantParsed, nonNil(sortedStrings(parsed)))
			assert.Equal(t, len(tt.wantRebuilt), second.Stats.Rebuilt)
			assert.Equal(t, scaleSets-len(tt.wantRebuilt), second.Stats.Reused)
			assert.Equal(t, len(tt.wantParsed), second.Stats.Parsed)

			rebuilt := map[string]bool{}
			for _, name := range tt.wantRebuilt {
				rebuilt[name] = true
			}

			// pointer identity of every flag set: the names that changed pointer are exactly the rebuilt ones
			var moved []string

			for name, old := range first.Runtime.FlagSets {
				if second.Runtime.FlagSets[name] != old {
					moved = append(moved, name)
				}
			}

			assert.Equal(t, tt.wantRebuilt, nonNil(sortedStrings(moved)))
			assert.Len(t, second.Runtime.FlagSets, scaleSets)
		})
	}
}

func nonNil(in []string) []string {
	if in == nil {
		return []string{}
	}

	return in
}

// allocsOfOneObjectChange returns the allocations and bytes of the build of a one-object change over a fleet.
func allocsOfOneObjectChange(tb testing.TB, sets int) (uint64, uint64) {
	tb.Helper()

	base, next := scaleVariant(tb, sets), scaleVariant(tb, sets, 0)
	builder := flagruntime.NewBuilder(newService(tb), flagruntime.BuilderOptions{})
	buildCommitted(tb, builder, base)

	var before, after runtime.MemStats

	runtime.GC()
	runtime.ReadMemStats(&before)

	built, err := builder.Build(tb.Context(), next)

	runtime.ReadMemStats(&after)
	require.NoError(tb, err)
	require.Len(tb, built.Rebuilt, scaleSetsPerObject)

	return after.Mallocs - before.Mallocs, after.TotalAlloc - before.TotalAlloc
}

// TestScaleChangeCostIsProportionalToTheChange compares the same one-object change (ten flag sets of 100 flags) in a
// small fleet and in a large one. The work on the changed sets is identical, so the allocation count must stay
// flat (the map copies of the name tables are a few allocations, not one per flag set): at most 1.25x for a fleet
// 10x larger. What grows with the fleet is the bytes of the copied name tables, a few words per unchanged flag
// set: each extra unchanged flag set may cost at most 1/50 of the bytes of rebuilding one changed flag set, where
// a change that touched the whole fleet would cost 50 times that. The test reads the allocation counters of the
// whole process, so it runs alone: a parallel test would add its own allocations to the counters.
//
//nolint:paralleltest // reads process wide allocation counters, which a parallel test would pollute
func TestScaleChangeCostIsProportionalToTheChange(t *testing.T) {
	const fleetFactor = 10

	small := scaleSets / fleetFactor

	smallAllocs, smallBytes := allocsOfOneObjectChange(t, small)
	largeAllocs, largeBytes := allocsOfOneObjectChange(t, scaleSets)

	t.Logf("one object change: %d sets %d allocs %d bytes; %d sets %d allocs %d bytes",
		small, smallAllocs, smallBytes, scaleSets, largeAllocs, largeBytes)

	assert.LessOrEqual(t, largeAllocs, smallAllocs+smallAllocs/4, "allocations follow the change, not the fleet")

	rebuildBytes := smallBytes / scaleSetsPerObject
	extraBytes := (largeBytes - smallBytes) / uint64(scaleSets-small)

	assert.LessOrEqual(t, extraBytes*50, rebuildBytes, "an unchanged flag set costs a fraction of a rebuilt one")
}

// TestScaleFullGenerationSwap: a generation that changes every object replaces every flag set in one swap, and a
// reader that loads the runtime sees one generation in every flag set.
func TestScaleFullGenerationSwap(t *testing.T) {
	t.Parallel()

	harness := newRig(t, flagruntime.Hooks{})
	harness.start()

	first := scaleGeneration(t, 1, scaleSets)
	harness.feed(first)

	before := harness.holder.Load()
	assert.Empty(t, mixedSets(before, 1, scaleSets))

	res := harness.feed(scaleGeneration(t, 2, scaleSets))
	after := harness.holder.Load()

	assert.Equal(t, flagruntime.OutcomeApplied, res.Outcome)
	assert.Equal(t, before.Snapshot+1, after.Snapshot, "one swap")
	assert.Equal(t, uint64(2), after.Generation)
	assert.Len(t, after.FlagSets, scaleSets)
	assert.Empty(t, mixedSets(after, 2, scaleSets), "every flag set carries the values of generation 2")

	var kept []string

	for name, old := range before.FlagSets {
		if after.FlagSets[name] == old {
			kept = append(kept, name)
		}
	}

	assert.Empty(t, kept, "every flag set was replaced")
	assert.Empty(t, mixedSets(before, 1, scaleSets), "the runtime a reader holds is not changed by the swap")
}

// mixedSets lists the flag sets, out of the sets the test generated, that are missing from the runtime or whose
// flags are not exactly the flags of generation gen (every flag, none more): the consistency fingerprint of a runtime.
func mixedSets(run *flagruntime.Runtime, gen uint64, sets int) []string {
	var bad []string

	for idx := range sets / scaleSetsPerObject {
		for slot := range scaleSetsPerObject {
			name := scaleSetName(idx, slot)

			set, ok := run.FlagSets[name]
			if !ok || len(set.Flags) != scaleFlagsPerSet || !carries(set, scaleValue(gen, idx)) {
				bad = append(bad, name)
			}
		}
	}

	return bad
}

// carries reports whether every flag of the set has the value want.
func carries(set *flagruntime.FlagSet, want int) bool {
	for i := range scaleFlagsPerSet {
		if value(set, fmt.Sprintf("flag-%03d", i)) != want {
			return false
		}
	}

	return true
}

// TestScaleGoroutinesDoNotGrowWithFlagSets: the engine is one goroutine whatever the number of flag sets. The rig
// of every row carries its own pprof label, so only the goroutines of that engine are counted.
func TestScaleGoroutinesDoNotGrowWithFlagSets(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		sets           int
		wantGoroutines int
	}{
		{name: "one object", sets: scaleSetsPerObject, wantGoroutines: 1},
		{name: "a tenth of the fleet", sets: scaleSets / 10, wantGoroutines: 1},
		{name: "the fleet", sets: scaleSets, wantGoroutines: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			harness := newRig(t, flagruntime.Hooks{})
			harness.start()

			for gen := uint64(1); gen <= 2; gen++ {
				require.Equal(t, flagruntime.OutcomeApplied, harness.feed(scaleGeneration(t, gen, tt.sets)).Outcome)
			}

			require.Len(t, harness.holder.Load().FlagSets, tt.sets, "the fleet of the row is loaded")
			assert.Empty(t, mixedSets(harness.holder.Load(), 2, tt.sets))
			assert.Equal(t, tt.wantGoroutines, harness.labelledGoroutines())
		})
	}
}

// scalePositions lists the positions a reader that starts at start visits.
func scalePositions(sets, stride, start int) []int {
	out := make([]int, 0, (sets-start+stride-1)/stride)

	for pos := start; pos < sets; pos += stride {
		out = append(out, pos)
	}

	return out
}

// TestScaleReadersDuringContinuousReloads: readers evaluate through the evaluator while the engine swaps whole
// generations. No evaluation fails, and the value of every result is the one of the generation of the runtime the
// reader loaded (the generation is in the value, see scaleValue), whatever swaps happen during the pass.
func TestScaleReadersDuringContinuousReloads(t *testing.T) {
	t.Parallel()

	const (
		readers     = 4
		generations = 8
		stride      = 37
	)

	// the swaps are whole generations: a smaller fleet than the full one keeps the number of swaps affordable
	sets := min(scaleSets, 500)

	harness := newRig(t, flagruntime.Hooks{})
	harness.start()
	harness.feed(scaleGeneration(t, 1, sets))

	eval := flagruntime.NewEvaluator(newService(t), nil)

	var (
		stop      atomic.Bool
		wg        sync.WaitGroup
		evaluated atomic.Int64
		pinned    atomic.Int64
	)

	// pass evaluates every stride-th flag set of a runtime, from position reader; the values must be the ones of the
	// generation of that runtime. It returns the number of results it checked.
	pass := func(run *flagruntime.Runtime, reader int) int64 {
		ctx := ffcontext.NewEvaluationContext("user")

		var checked int64

		for pos := reader; pos < sets; pos += stride {
			idx, slot := pos/scaleSetsPerObject, pos%scaleSetsPerObject

			set, route := run.Route(scaleKey(idx, slot))
			if !assert.Equal(t, flagruntime.RouteFlagSet, route) {
				return checked
			}

			res, err := eval.IntVariationDetails(t.Context(), set, "flag-000", ctx, -1)
			if err != nil {
				assert.Fail(t, "the evaluation failed", err.Error())

				return checked
			}

			if !assert.False(t, res.Failed) {
				return checked
			}

			assert.Equal(t, scaleValue(run.Generation, idx), res.Value, "another generation than the runtime")

			checked++
		}

		return checked
	}

	// The pinned reader loads generation 1, waits until generation 2 is published, and only then evaluates what it
	// loaded: the runtime it holds must still answer with generation 1. The gate is opened by the cleanup too, so a
	// failed test cannot leave the reader parked.
	loaded, published := make(chan struct{}), make(chan struct{})
	publish := sync.OnceFunc(func() { close(published) })

	t.Cleanup(publish)

	wg.Go(func() {
		run := harness.holder.Load()

		close(loaded)
		<-published

		assert.Equal(t, uint64(1), run.Generation)
		assert.Greater(t, harness.holder.Load().Generation, run.Generation, "the swap was published before the pass")
		pinned.Add(pass(run, 0))
	})

	for reader := 1; reader < readers; reader++ {
		wg.Go(func() {
			// at least one pass, whatever the scheduler does
			for first := true; first || !stop.Load(); first = false {
				evaluated.Add(pass(harness.holder.Load(), reader))
			}
		})
	}

	expired, stopTimer := bound()
	defer stopTimer()

	select {
	case <-loaded:
	case <-expired:
		require.FailNow(t, "the pinned reader did not load a runtime")
	}

	for gen := uint64(2); gen <= generations; gen++ {
		res := harness.feed(scaleGeneration(t, gen, sets))
		assert.Equal(t, flagruntime.OutcomeApplied, res.Outcome)

		publish()
	}

	stop.Store(true)
	wg.Wait()

	assert.Positive(t, evaluated.Load())
	assert.EqualValues(t, len(scalePositions(sets, stride, 0)), pinned.Load(), "the pinned reader checked all")
	assert.Equal(t, uint64(generations), harness.holder.Load().Generation)
	assert.Empty(t, mixedSets(harness.holder.Load(), generations, sets))
}

// serialEnv is set by the memory test: setting it forbids t.Parallel, so the test runs alone.
const serialEnv = "SEMAPHORE_SCALE_MEMORY_SERIAL"

// liveHeap is the live heap after a collection: HeapAlloc counts the objects that are not yet swept, so the
// collection runs twice (the second one frees what the finalisers and the first sweep left).
func liveHeap() uint64 {
	var stats runtime.MemStats

	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&stats)

	return stats.HeapAlloc
}

// growth is after - before, floored at zero (the heap can shrink between two measures).
func growth(after, before uint64) uint64 {
	if after < before {
		return 0
	}

	return after - before
}

// TestScaleMemoryDuringSwap measures the live heap of a fleet (scaleSets flag sets of scaleFlagsPerSet flags):
//
//   - one generation held is the baseline B (measured at 1.4 MB of runtime before it, 5.9 MB at 500 flag sets, 58 MB
//     at 5000);
//   - a full-generation swap while a reader still holds the previous runtime holds two versions: at most 2 x B
//     (measured 1.54 to 1.61 x: the two generations share the engine's tables and the shared flag definitions);
//   - once the reader lets go, the heap is back to about the baseline: at most 1.3 x B (measured 1.08 x at the full
//     size, 1.19 x at 500 sets: the engine keeps a few fixed structures of the last round);
//   - a one-object change (ten flag sets) while a reader holds the previous runtime adds the rebuilt flag sets plus
//     the name tables of the new runtime (a few words per unchanged flag set, the map copies): at most 2 x the
//     share of the rebuilt flag sets plus 256 B per flag set of the fleet, and at most 5% of B (measured 1.3% at
//     the full size, 2.4% at 500). It never costs a second generation.
//
// The heap is deterministic after a collection (the spread of the figures over repeated runs is below 0.1%), so
// the margins above are model margins, not noise margins. The test reads the heap of the whole process, which a
// parallel test would pollute, so it runs alone (the parallel tests of the package are paused until every serial
// test ended). t.Setenv makes that explicit: a test that sets an environment variable cannot call t.Parallel.
// Every figure is logged.
func TestScaleMemoryDuringSwap(t *testing.T) {
	const (
		fullSwapFactor   = 2.0
		releasedFactor   = 1.3
		tableBytesPerSet = 256
		partialShareMax  = 0.05
	)

	t.Setenv(serialEnv, "1")

	harness := newRig(t, flagruntime.Hooks{})
	harness.start()

	empty := liveHeap()

	require.Equal(t, flagruntime.OutcomeApplied, harness.feed(scaleGeneration(t, 1, scaleSets)).Outcome)

	one := growth(liveHeap(), empty)
	require.NotZero(t, one)

	// a reader that holds generation 1 while generation 2 replaces every flag set
	twoHeld := heldSwap(t, harness, scaleGeneration(t, 2, scaleSets), 1, empty)

	assert.LessOrEqual(t, float64(twoHeld), fullSwapFactor*float64(one), "two generations at most during the swap")
	assert.Greater(t, float64(twoHeld), 1.3*float64(one), "the measure sees both generations (the reader held one)")

	// the reader let go
	released := growth(liveHeap(), empty)

	assert.LessOrEqual(t, float64(released), releasedFactor*float64(one), "back to one generation")

	// one object changed (ten flag sets of the fleet) while a reader holds the previous runtime
	before := liveHeap()
	partial := growth(heldSwap(t, harness, partialContent(t, 3), 2, 0), before)
	share := float64(one) * float64(scaleSetsPerObject) / float64(scaleSets)

	assert.LessOrEqual(t, float64(partial), 2*share+tableBytesPerSet*scaleSets, "the rebuilt sets and the tables")
	assert.LessOrEqual(t, float64(partial), partialShareMax*float64(one), "far from a second generation")

	t.Logf("fleet %d sets x %d flags: empty %d B, one generation %d B, swap with reader %d B (%.2f x), "+
		"released %d B (%.2f x), one object change %d B (%.2f x the share %.0f B)",
		scaleSets, scaleFlagsPerSet, empty, one, twoHeld, float64(twoHeld)/float64(one),
		released, float64(released)/float64(one), partial, float64(partial)/share, share)
}

// partialContent is generation 3 of the fleet where only the object idx changed from generation 2.
func partialContent(tb testing.TB, idx int) *flagruntime.Content {
	tb.Helper()

	return scaleFleet(tb, 3, scaleSets, func(obj int) int {
		if obj == idx {
			return scaleValue(3, obj)
		}

		return scaleValue(2, obj)
	})
}

// heldSwap loads the runtime (a reader that holds it), feeds the content and returns the live heap above base while
// the reader still holds the old runtime. The reader lets go when the function returns.
func heldSwap(
	t *testing.T, harness *rig, content *flagruntime.Content, wantHeldGeneration uint64, base uint64,
) uint64 {
	t.Helper()

	reader := harness.holder.Load()

	require.Equal(t, flagruntime.OutcomeApplied, harness.feed(content).Outcome)

	heap := growth(liveHeap(), base)

	assert.Equal(t, wantHeldGeneration, reader.Generation, "the reader still holds its generation")
	assert.Empty(t, mixedSets(reader, wantHeldGeneration, scaleSets), "and it is intact")

	return heap
}

const (
	scaleFlagsPerSet   = 100
	scaleSetsPerObject = 10
)

// scaleObjectName, scaleSetName and scaleKey name the parts of a generated fleet.
func scaleObjectName(idx int) string { return fmt.Sprintf("obj-%04d", idx) }

func scaleSetName(obj, slot int) string { return fmt.Sprintf("set-%04d-%d", obj, slot) }

func scaleKey(obj, slot int) string { return "key-" + scaleSetName(obj, slot) }

// scaleValue is the value that every flag of the object idx carries in generation gen; it identifies both.
func scaleValue(gen uint64, idx int) int { return int(min(gen, math.MaxInt64))*1_000_000 + idx }

// scaleFleet generates, in memory, sets flag sets of scaleFlagsPerSet flags. scaleSetsPerObject flag sets share
// one flags object, and every object has its own content. The flags of the object idx carry valueOf(idx).
func scaleFleet(
	tb testing.TB, gen uint64, sets int, valueOf func(idx int) int,
) *flagruntime.Content {
	tb.Helper()

	names := make([]string, scaleFlagsPerSet)
	for i := range names {
		names[i] = fmt.Sprintf("flag-%03d", i)
	}

	objects := objs{}
	flagSets := make([]flagspec.FlagSet, 0, sets)

	for idx := range sets / scaleSetsPerObject {
		objects[scaleObjectName(idx)] = flagsObj(valueOf(idx), names...)

		for slot := range scaleSetsPerObject {
			flagSets = append(flagSets, fset(scaleSetName(idx, slot), src(scaleObjectName(idx)), scaleKey(idx, slot)))
		}
	}

	objects[setsName] = setsObj(tb, flagSets...)

	return content(gen, objects)
}

// scaleGeneration is a fleet whose objects all carry the values of generation gen.
func scaleGeneration(tb testing.TB, gen uint64, sets int) *flagruntime.Content {
	tb.Helper()

	return scaleFleet(tb, gen, sets, func(idx int) int { return scaleValue(gen, idx) })
}

// scaleVariant is generation 1 with the flags of the listed objects changed.
func scaleVariant(tb testing.TB, sets int, changed ...int) *flagruntime.Content {
	tb.Helper()

	return scaleFleet(tb, 1, sets, func(idx int) int {
		if slices.Contains(changed, idx) {
			return scaleValue(2, idx)
		}

		return scaleValue(1, idx)
	})
}

// scaleSetNames lists the names of the flag sets that use the given objects, sorted.
func scaleSetNames(objects ...int) []string {
	out := make([]string, 0, len(objects)*scaleSetsPerObject)

	for _, idx := range objects {
		for slot := range scaleSetsPerObject {
			out = append(out, scaleSetName(idx, slot))
		}
	}

	return sortedStrings(out)
}

// buildCommitted builds a content and makes it the base of the builder.
func buildCommitted(tb testing.TB, builder *flagruntime.Builder, in *flagruntime.Content) *flagruntime.Built {
	tb.Helper()

	built, err := builder.Build(context.Background(), in)
	require.NoError(tb, err)

	builder.Commit(built)

	return built
}
