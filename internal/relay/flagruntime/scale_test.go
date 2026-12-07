package flagruntime_test

import (
	"context"
	"fmt"
	"math"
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
