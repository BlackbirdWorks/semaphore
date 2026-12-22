//go:build bench

package flagruntime_test

import (
	"context"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
)

const (
	benchSets          = 5000
	benchFlagsPerSet   = 100
	benchSetsPerObject = 10
)

// fleet generates, in memory, benchSets flag sets of benchFlagsPerSet flags. Ten flag sets share one flags
// object, every object has its own content (its own checksum), and a flag set has one API key. variant picks
// the content of the first object, so that two variants give a one-object change.
func fleet(tb testing.TB, variant int) *flagruntime.Content {
	tb.Helper()

	return scaleFleet(tb, 1, benchSets, func(idx int) int {
		if idx == 0 {
			return 100000 + variant
		}

		return idx + 1
	})
}

// BenchmarkBuildFull is a cold start: every object is parsed and every flag set is built.
func BenchmarkBuildFull(b *testing.B) {
	published := fleet(b, 0)
	svc := newService(b)

	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		built, err := flagruntime.NewBuilder(svc, flagruntime.BuilderOptions{}).Build(context.Background(), published)
		require.NoError(b, err)
		require.Equal(b, benchSets, built.Stats.Rebuilt)
	}
}

// BenchmarkBuildOneObjectChange changes one flags object that ten flag sets list.
func BenchmarkBuildOneObjectChange(b *testing.B) {
	variants := [2]*flagruntime.Content{fleet(b, 0), fleet(b, 1)}
	builder := flagruntime.NewBuilder(newService(b), flagruntime.BuilderOptions{})

	built, err := builder.Build(context.Background(), variants[0])
	require.NoError(b, err)
	builder.Commit(built)

	b.ReportAllocs()
	b.ResetTimer()

	i := 0

	for b.Loop() {
		i++

		built, err = builder.Build(context.Background(), variants[i%2])
		if err != nil {
			require.NoError(b, err)
		}

		builder.Commit(built)

		if built.Stats.Rebuilt != benchSetsPerObject || built.Stats.Parsed != 1 {
			require.Equal(b, benchSetsPerObject, built.Stats.Rebuilt)
			require.Equal(b, 1, built.Stats.Parsed)
		}
	}
}

// BenchmarkBuildNoOp is a new generation with the same objects.
func BenchmarkBuildNoOp(b *testing.B) {
	published := fleet(b, 0)
	builder := flagruntime.NewBuilder(newService(b), flagruntime.BuilderOptions{})

	built, err := builder.Build(context.Background(), published)
	require.NoError(b, err)
	builder.Commit(built)

	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		built, err = builder.Build(context.Background(), published)
		if err != nil {
			require.NoError(b, err)
		}

		builder.Commit(built)

		if built.Stats.Rebuilt != 0 || built.Stats.Parsed != 0 {
			require.Equal(b, 0, built.Stats.Rebuilt)
			require.Equal(b, 0, built.Stats.Parsed)
		}
	}
}

// engineBench runs an engine over the fleet and returns a function that submits a content and waits for its swap.
func engineBench(b *testing.B, first *flagruntime.Content) func(*flagruntime.Content) {
	b.Helper()

	rounds := make(chan flagruntime.RoundResult, 1)
	eng := flagruntime.NewEngine(nil, newService(b), flagruntime.NewHolder(), flagruntime.WithHooks(flagruntime.Hooks{
		AfterRound: func(res flagruntime.RoundResult) { rounds <- res },
	}))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer close(done)

		eng.Run(ctx)
	}()

	go func() {
		for change := range eng.Changes() {
			_ = change // the consumer only drains
		}
	}()

	b.Cleanup(func() {
		cancel()
		<-done
	})

	step := func(content *flagruntime.Content) {
		eng.Submit(content)

		res := <-rounds
		if res.Outcome != flagruntime.OutcomeApplied {
			require.Equal(b, flagruntime.OutcomeApplied, res.Outcome)
		}
	}

	step(first)

	return step
}

// BenchmarkEngineOneObjectChange measures Submit to swap for a change of one flags object.
func BenchmarkEngineOneObjectChange(b *testing.B) {
	variants := [2]*flagruntime.Content{fleet(b, 0), fleet(b, 1)}
	step := engineBench(b, variants[0])

	b.ReportAllocs()
	b.ResetTimer()

	gen := uint64(1)

	for b.Loop() {
		gen++

		step(&flagruntime.Content{Generation: gen, Objects: variants[gen%2].Objects})
	}
}

// BenchmarkEngineNoOp measures Submit to swap for a new generation with the same objects.
func BenchmarkEngineNoOp(b *testing.B) {
	base := fleet(b, 0)
	step := engineBench(b, base)

	b.ReportAllocs()
	b.ResetTimer()

	gen := uint64(1)

	for b.Loop() {
		gen++

		step(&flagruntime.Content{Generation: gen, Objects: base.Objects})
	}
}

// BenchmarkContestedKeys resolves 10000 keys that a new flag set shares with the flag set that runs: the cost is
// linear in the keys.
func BenchmarkContestedKeys(b *testing.B) {
	const keys = 10000

	declared := make([]string, keys)
	for idx := range declared {
		declared[idx] = fmt.Sprintf("key-%05d", idx)
	}

	builder := flagruntime.NewBuilder(newService(b), flagruntime.BuilderOptions{})
	files := objs{"f1": flagsObj(1, "x")}

	built, err := builder.Build(context.Background(), content(1, files.with(objs{
		docs2: setsObj(b, fset("holder", src("f1"), declared...)),
	})))
	require.NoError(b, err)
	builder.Commit(built)

	contested := content(2, files.with(objs{
		docs1: setsObj(b, fset("newcomer", src("f1"), declared...)),
		docs2: setsObj(b, fset("holder", src("f1"), declared...)),
	}))

	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		_, err = builder.Build(context.Background(), contested)
		if err != nil {
			require.NoError(b, err)
		}
	}
}

// BenchmarkScaleFullSwap measures Submit to swap for a generation that changes every flag set of the fleet, and
// reports the peak of the heap in use after a swap.
func BenchmarkScaleFullSwap(b *testing.B) {
	gens := [2]*flagruntime.Content{scaleGeneration(b, 1, scaleSets), scaleGeneration(b, 2, scaleSets)}
	// the seed carries values of neither generation, so the first iteration is a full rebuild too
	step := engineBench(b, scaleSeed(b))

	var stats runtime.MemStats

	peak := uint64(0)
	gen := uint64(1)

	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		gen++

		step(&flagruntime.Content{Generation: gen, Objects: gens[gen%2].Objects})

		b.StopTimer()
		runtime.ReadMemStats(&stats)

		peak = max(peak, stats.HeapInuse)

		b.StartTimer()
	}

	b.ReportMetric(float64(peak)/(1<<20), "peak-heap-MB")
}

// BenchmarkScaleOneObjectChange reports the cost of the same one-object change (ten flag sets of 100 flags) in a
// small fleet and in a large one. It reports the allocations and bytes of the change at the two fleet sizes; nothing
// is asserted.
func BenchmarkScaleOneObjectChange(b *testing.B) {
	const fleetFactor = 10

	for _, sets := range []int{scaleSets / fleetFactor, scaleSets} {
		b.Run(fmt.Sprintf("sets=%d", sets), func(b *testing.B) {
			base, next := scaleVariant(b, sets), scaleVariant(b, sets, 0)
			builder := flagruntime.NewBuilder(newService(b), flagruntime.BuilderOptions{})
			buildCommitted(b, builder, base)
			b.ReportAllocs()

			for b.Loop() {
				built, err := builder.Build(b.Context(), next)
				require.NoError(b, err)
				require.Len(b, built.Rebuilt, scaleSetsPerObject)
			}
		})
	}
}

// BenchmarkScaleReadersDuringSwaps evaluates through the evaluator from several goroutines while the engine swaps
// whole generations, and reports the p99 latency of an evaluation: a figure for the report, never asserted.
func BenchmarkScaleReadersDuringSwaps(b *testing.B) {
	const readers = 4

	gens := [2]*flagruntime.Content{scaleGeneration(b, 1, scaleSets), scaleGeneration(b, 2, scaleSets)}
	rounds := make(chan flagruntime.RoundResult, 1)
	holder := flagruntime.NewHolder()
	svc := newService(b)
	eng := flagruntime.NewEngine(nil, svc, holder, flagruntime.WithHooks(flagruntime.Hooks{
		AfterRound: func(res flagruntime.RoundResult) { rounds <- res },
	}))

	ctx, cancel := context.WithCancel(b.Context())
	done := make(chan struct{})

	go func() {
		defer close(done)

		eng.Run(ctx)
	}()

	go func() {
		for change := range eng.Changes() {
			_ = change // the consumer only drains
		}
	}()

	// the seed carries values of neither generation, so the first iteration is a full rebuild too
	eng.Submit(scaleSeed(b))

	res := <-rounds
	requireApplied(b, &res)

	eval := flagruntime.NewEvaluator(svc, nil)

	var (
		stop      atomic.Bool
		wg        sync.WaitGroup
		mu        sync.Mutex
		latencies []time.Duration
		failed    atomic.Int64
	)

	for reader := range readers {
		wg.Go(func() {
			evalCtx := ffcontext.NewEvaluationContext("user")

			var own []time.Duration

			for pos := reader; !stop.Load(); pos = (pos + 1) % scaleSets {
				set, _ := holder.Load().Route(scaleKey(pos/scaleSetsPerObject, pos%scaleSetsPerObject))

				//idioms:allow wallclock: measures real wall-clock elapsed duration
				started := time.Now()

				res, err := eval.IntVariationDetails(b.Context(), set, "flag-000", evalCtx, -1)
				if err != nil || res.Failed {
					failed.Add(1)

					continue
				}

				own = append(own, time.Since(started))
			}

			mu.Lock()

			latencies = append(latencies, own...)
			mu.Unlock()
		})
	}

	b.ReportAllocs()
	b.ResetTimer()

	gen := uint64(1)

	for b.Loop() {
		gen++

		eng.Submit(&flagruntime.Content{Generation: gen, Objects: gens[gen%2].Objects})

		round := <-rounds
		requireApplied(b, &round)
	}

	b.StopTimer()
	stop.Store(true)
	wg.Wait()

	require.Zero(b, failed.Load(), "failed evaluations")
	slices.Sort(latencies)

	if len(latencies) > 0 {
		b.ReportMetric(float64(latencies[len(latencies)*99/100].Nanoseconds()), "eval-p99-ns")
	}

	cancel()
	<-done
}

// requireApplied fails the benchmark on a round that did not swap: the old runtime would keep serving.
func requireApplied(b *testing.B, res *flagruntime.RoundResult) {
	b.Helper()

	if res.Outcome != flagruntime.OutcomeApplied {
		require.Equal(b, flagruntime.OutcomeApplied, res.Outcome, res.Detail)
	}
}

// scaleSeed is the fleet the engines start from: it carries the values of neither generation of the benchmarks.
func scaleSeed(b *testing.B) *flagruntime.Content {
	b.Helper()

	return scaleFleet(b, 1, scaleSets, func(idx int) int { return scaleValue(9, idx) })
}

// BenchmarkMembershipOnlyReload is the cost of a build when a segments object changes its members and nothing else:
// the flag set that lists it is rebuilt (catalog, signatures of the flags that use segments), and the other flag
// sets are carried over. The flags objects are not read again.
func BenchmarkMembershipOnlyReload(b *testing.B) {
	for _, flags := range []int{100, 5000} {
		b.Run(fmt.Sprintf("%d flags using the segment", flags), func(b *testing.B) {
			var yaml strings.Builder

			for i := range flags {
				fmt.Fprintf(&yaml, "f%d:\n  variations: {on: true, off: false}\n  targeting:\n"+
					"    - {name: r, query: 'targetingKey in segment(\"beta\")', variation: on}\n"+
					"  defaultRule: {variation: off}\n", i)
			}

			svc := newService(b)
			builder := flagruntime.NewBuilder(svc, flagruntime.BuilderOptions{})
			base := objs{
				"f1":      obj(flagruntime.KindFlags, []byte(yaml.String())),
				"f2":      flagsObj(1, "z"),
				segObject: segObj(docBetaUnused),
				setsName:  withSegmentSources(b),
			}

			built, err := builder.Build(b.Context(), content(1, base))
			require.NoError(b, err)
			builder.Commit(built)

			docs := [2]string{docBetaUnused, docBetaTwo} // the same segment names: only the members change

			b.ReportAllocs()
			b.ResetTimer()

			for i := range b.N {
				built, err = builder.Build(
					b.Context(),
					content(uint64(i+2), base.with(objs{segObject: segObj(docs[i%2])})),
				)
				if err != nil {
					require.NoError(b, err)
				}

				builder.Commit(built)
			}
		})
	}
}
