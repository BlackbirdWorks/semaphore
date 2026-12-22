package flagruntime_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/loadtest"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

const benchFlags = `
bool-static:
  variations: {on: true, off: false}
  defaultRule: {variation: on}
bool-rule:
  variations: {on: true, off: false}
  targeting:
    - name: beta-users
      query: beta eq true
      variation: on
  defaultRule: {name: everyone, variation: off}
  metadata: {team: payments, tier: gold}
object-flag:
  variations:
    a: {name: alpha, level: 1}
    b: {name: beta, level: 2}
  targeting:
    - name: pro
      query: plan eq "pro"
      variation: b
  defaultRule: {variation: a}
  metadata: {team: payments}
int-flag:
  variations: {low: 1, high: 10}
  defaultRule:
    percentage: {low: 50, high: 50}
`

const staticAudienceDoc = segHeader + "  - name: audience\n    members: [alice, carol]\n"

type flagruntimeSet struct{ name, key string }

// benchContext is a realistic context with a few attributes.
func benchContext() ffcontext.EvaluationContext {
	return ffcontext.NewEvaluationContextBuilder("user-42").
		AddCustom("beta", true).AddCustom("country", "FR").AddCustom("plan", "pro").AddCustom("teamId", "t1").Build()
}

// BenchmarkRoute is the lookup of an API key in a runtime of 2000 flag sets.
func BenchmarkRoute(b *testing.B) {
	sets := make([]flagruntimeSet, 0, 2000)
	for idx := range 2000 {
		sets = append(sets, flagruntimeSet{name: fmt.Sprintf("set-%d", idx), key: fmt.Sprintf("key-%08d", idx)})
	}

	run := runtimeWith(b, bigSets(b, sets))

	for _, bench := range []struct {
		name, key string
		wantRoute flagruntime.Route
	}{
		{name: "hit", key: "key-00001234", wantRoute: flagruntime.RouteFlagSet},
		{name: "miss", key: "key-nonexistent", wantRoute: flagruntime.RouteUnknown},
		{name: "miss-64k", key: strings.Repeat("k", 64<<10), wantRoute: flagruntime.RouteUnknown},
	} {
		b.Run(bench.name, func(b *testing.B) {
			_, route := run.Route(bench.key)
			require.Equal(b, bench.wantRoute, route, "the lookup measured is the one that the row names")

			b.ReportAllocs()

			for b.Loop() {
				_, route = run.Route(bench.key)
			}

			require.Equal(b, bench.wantRoute, route)
		})
	}
}

func bigSets(tb testing.TB, sets []flagruntimeSet) objs {
	tb.Helper()

	docs := make([]flagspec.FlagSet, 0, len(sets))
	for _, set := range sets {
		docs = append(docs, fset(set.name, src(flagsName), set.key))
	}

	return objs{flagsName: flagsObj(1, "f"), setsName: setsObj(tb, docs...)}
}

// BenchmarkSingleEvaluation compares the version 1 client with the runtime evaluator for the same flag file: the
// allocations of the runtime must not exceed the ones of version 1 for a scalar flag.
//
// The runtime follows the read-only contract of version 1: nothing is copied, so the cost is the one of the engine
// (see also BenchmarkNestedMetadata).
func BenchmarkSingleEvaluation(b *testing.B) {
	data := []byte(benchFlags)
	path := b.TempDir() + "/flags.yaml"
	require.NoError(b, writeFile(path, data))

	legacy := versionOne(b, path, nil, "", nil)
	eval := flagruntime.NewEvaluator(newService(b), nil)
	set := runtimeOf(b, data, "yaml")
	ctx := benchContext()

	for _, flag := range []string{boolStatic, boolRule, objectFlag, "int-flag"} {
		b.Run(flag+"/v1", func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				//nolint:errcheck // benchmark measures steady-state call
				_, _ = legacy.RawVariation(flag, ctx, nil)
			}
		})

		b.Run(flag+"/runtime", func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				//nolint:errcheck // benchmark measures steady-state call
				_, _ = eval.RawVariation(b.Context(), set, flag, ctx, nil)
			}
		})
	}

	b.Run("bool-typed/v1", func(b *testing.B) {
		b.ReportAllocs()

		for b.Loop() {
			//nolint:errcheck // benchmark measures steady-state call
			_, _ = legacy.BoolVariationDetails(boolRule, ctx, false)
		}
	})

	b.Run("bool-typed/runtime", func(b *testing.B) {
		b.ReportAllocs()

		for b.Loop() {
			//nolint:errcheck // benchmark measures steady-state call
			_, _ = eval.BoolVariationDetails(b.Context(), set, boolRule, ctx, false)
		}
	})
}

// BenchmarkAllFlags compares the evaluation of a flag set of 100 flags.
func BenchmarkAllFlags(b *testing.B) {
	data := []byte(loadtest.ManyFlagsYAML(100))
	path := b.TempDir() + "/flags.yaml"
	require.NoError(b, writeFile(path, data))

	legacy := versionOne(b, path, nil, "", nil)
	eval := flagruntime.NewEvaluator(newService(b), nil)
	set := runtimeOf(b, data, "yaml")
	require.Len(b, set.Flags, 100)

	ctx := benchContext()

	b.Run("v1", func(b *testing.B) {
		b.ReportAllocs()

		for b.Loop() {
			_ = legacy.AllFlagsState(ctx)
		}
	})

	b.Run("runtime", func(b *testing.B) {
		b.ReportAllocs()

		for b.Loop() {
			_ = eval.AllFlagsState(b.Context(), set, ctx)
		}
	})
}

// BenchmarkNestedMetadata is a flag whose metadata holds objects and arrays: the runtime (the relay) hands out the
// containers of the table, which it only reads, and version 1 (the library) hands its caller a deep copy, which is
// the cost of the row.
func BenchmarkNestedMetadata(b *testing.B) {
	data := readFile(b, shapesFile)
	legacy := versionOne(b, shapesFile, nil, "", nil)
	eval := flagruntime.NewEvaluator(newService(b), nil)
	set := runtimeOf(b, data, "yaml")
	ctx := benchContext()

	b.Run("v1", func(b *testing.B) {
		b.ReportAllocs()

		for b.Loop() {
			//nolint:errcheck // benchmark measures steady-state call
			_, _ = legacy.RawVariation(boolRule, ctx, nil)
		}
	})

	b.Run("runtime", func(b *testing.B) {
		b.ReportAllocs()

		for b.Loop() {
			//nolint:errcheck // benchmark measures steady-state call
			_, _ = eval.RawVariation(b.Context(), set, boolRule, ctx, nil)
		}
	})
}

// BenchmarkDynamicSegments is the cost of an evaluation that reaches a dynamic segment answered from the cache of
// the resolver (one batch, no call to the store), against a flag of the same set that uses none.
func BenchmarkDynamicSegments(b *testing.B) {
	source := segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice}})
	builder := viewBuilder(b, &memBinder{source: source})
	built, buildErr := builder.Build(b.Context(), viewContent(b, lookupDoc))
	require.NoError(b, buildErr)

	builder.Commit(built)

	set := built.Runtime.FlagSets["a"]
	eval := flagruntime.NewEvaluator(newService(b), nil)
	evalCtx := ffcontext.NewEvaluationContext(memberAlice)

	for _, flag := range []string{"plain-flag", audienceFlag} {
		b.Run(flag, func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				_, err := eval.BoolVariationDetails(b.Context(), set, flag, evalCtx, false)
				if err != nil {
					require.NoError(b, err)
				}
			}
		})
	}

	b.Run("all-flags", func(b *testing.B) {
		b.ReportAllocs()

		for b.Loop() {
			_ = eval.AllFlagsState(b.Context(), set, evalCtx)
		}
	})
}

// BenchmarkVariation_DynamicSegment is the evaluation of one flag that reads dynamic segments answered by the cache of
// the resolver: one term, a term the rules name twice, and two segments (one batch of several lookups). It reports; it
// asserts no budget.
func BenchmarkVariation_DynamicSegment(b *testing.B) {
	source := segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice}})
	builder := viewBuilder(b, &memBinder{source: source})
	built, buildErr := builder.Build(b.Context(), viewContent(b, lookupDoc))
	require.NoError(b, buildErr)

	builder.Commit(built)

	set := built.Runtime.FlagSets["a"]
	eval := flagruntime.NewEvaluator(newService(b), nil)
	evalCtx := ffcontext.NewEvaluationContext(memberAlice)

	for _, flag := range []string{audienceFlag, "either-flag", "tenant-flag"} {
		b.Run(flag, func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				_, err := eval.BoolVariationDetails(b.Context(), set, flag, evalCtx, false)
				if err != nil {
					require.NoError(b, err)
				}
			}
		})
	}
}

// loadedSnapshotSet is a flag set whose audience segment is a loaded snapshot of the same members.
func loadedSnapshotSet(tb testing.TB) *flagruntime.FlagSet {
	tb.Helper()

	source := segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice, carolKey}})
	builder := viewBuilder(tb, &memBinder{source: source})
	built, err := builder.Build(tb.Context(), viewContent(tb, audienceDoc(connAudiences, "")))
	require.NoError(tb, err)

	set := built.Runtime.FlagSets["a"]
	require.NoError(tb, set.Segments.View.RefreshVersions(tb.Context(), time.Unix(1_000, 0)))

	return set
}

func staticSet(tb testing.TB) *flagruntime.FlagSet {
	tb.Helper()

	built, err := viewBuilder(tb, &memBinder{}).Build(tb.Context(), viewContent(tb, staticAudienceDoc))
	require.NoError(tb, err)

	return built.Runtime.FlagSets["a"]
}

// BenchmarkSnapshotSegment is the evaluation of a flag that uses a loaded snapshot segment against the same flag over
// a static segment with the same members. Allocations are the gate: a snapshot segment calls no store.
func BenchmarkSnapshotSegment(b *testing.B) {
	snap := loadedSnapshotSet(b)
	eval := flagruntime.NewEvaluator(newService(b), nil)
	evalCtx := ffcontext.NewEvaluationContext(memberAlice)

	for name, set := range map[string]*flagruntime.FlagSet{"snapshot": snap, "static": staticSet(b)} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				_, err := eval.BoolVariationDetails(b.Context(), set, audienceFlag, evalCtx, false)
				if err != nil {
					require.NoError(b, err)
				}
			}
		})
	}
}
