package flagruntime_test

import (
	"fmt"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// keyBinder binds a definition to the source that its key names: every flag set has a store of its own.
type keyBinder struct {
	sources map[string]*segmenttest.MemorySource
}

func (b keyBinder) Bind(_ string, defs []segmentruntime.BoundDefinition) (*segmentruntime.Binding, error) {
	source := b.sources[defs[0].Key]

	return &segmentruntime.Binding{Provider: source, Versioner: source, Source: source}, nil
}

// stateVisitor keeps the states of EachFlagState.
type stateVisitor struct{ got map[string]any }

func (*stateVisitor) Expect(int) {}

func (v *stateVisitor) Visit(key string, state *flagstate.FlagState) { v.got[key] = state.Value }

// publicSegmentsRig builds count flag sets without keys. Flag set n holds the flag "aud-n" that tests the lookup
// segment "audience" of its own store, where only "user-n" is a member: the same segment name in every flag set.
func publicSegmentsRig(t *testing.T, count int) (*flagruntime.FlagSet, []*segmenttest.MemorySource) {
	t.Helper()

	return publicSegmentsRigWith(t, count, &segmentruntime.Env{})
}

// publicSegmentsRigWith is publicSegmentsRig with the settings of env (its binder is the one of the rig).
func publicSegmentsRigWith(
	t *testing.T, count int, env *segmentruntime.Env,
) (*flagruntime.FlagSet, []*segmenttest.MemorySource) {
	t.Helper()

	var (
		sources = make([]*segmenttest.MemorySource, 0, count)
		bySet   = map[string]*segmenttest.MemorySource{}
		objects = objs{}
		sets    = make([]flagspec.FlagSet, 0, count)
	)

	for idx := range count {
		id := strconv.Itoa(idx)
		source := segmenttest.NewMemorySource(map[string][]string{"audience": {"user-" + id}})
		sources = append(sources, source)
		bySet["k"+id] = source

		flags := fmt.Sprintf("aud-%s:\n  variations: {on: true, off: false}\n  targeting:\n"+
			"    - {name: a, query: 'targetingKey in segment(\"audience\")', variation: on}\n"+
			"  defaultRule: {name: default, variation: off}\n", id)
		doc := lookupDoc + "    key: k" + id + "\n    lru: {enabled: false}\n"

		objects["f"+id] = obj(flagruntime.KindFlags, []byte(flags))
		objects["s"+id] = segObj(doc)
		sets = append(sets, flagspec.FlagSet{
			Name: "pub-" + id, Sources: src("f" + id), SegmentSources: []string{"s" + id},
		})
	}

	objects[setsName] = setsObj(t, sets...)

	env.Binder = keyBinder{sources: bySet}

	built := buildAndCommit(t, viewBuilderWith(t, env), content(1, objects))
	set, route := built.Runtime.Route("")
	require.Equal(t, flagruntime.RouteFlagSet, route)

	return set, sources
}

func aud(idx int) string { return "aud-" + strconv.Itoa(idx) }

func audKeys(count int) []string {
	keys := make([]string, 0, count)
	for idx := range count {
		keys = append(keys, aud(idx))
	}

	return keys
}

func valuesOf(states flagstate.AllFlags) map[string]any {
	out := map[string]any{}
	for key, state := range states.GetFlags() {
		out[key] = state.Value
	}

	return out
}

// publicPath evaluates the flags of a public flag set for a user.
type publicPath struct {
	run  func(t *testing.T, eval *flagruntime.Evaluator, set *flagruntime.FlagSet, user string, count int) map[string]any
	name string
}

func publicPaths() []publicPath {
	return []publicPath{
		{
			name: "single",
			run: func(t *testing.T, eval *flagruntime.Evaluator, set *flagruntime.FlagSet, user string, count int,
			) map[string]any {
				t.Helper()

				out := map[string]any{}

				for _, key := range audKeys(count) {
					got, err := eval.BoolVariationDetails(
						t.Context(),
						set,
						key,
						ffcontext.NewEvaluationContext(user),
						false,
					)
					require.NoError(t, err)
					assert.Equal(t, segment.StatusHealthy, got.SegmentStatus, key)

					out[key] = got.Value
				}

				return out
			},
		},
		{
			name: "all flags",
			run: func(t *testing.T, eval *flagruntime.Evaluator, set *flagruntime.FlagSet, user string, _ int,
			) map[string]any {
				t.Helper()

				return valuesOf(eval.AllFlagsState(t.Context(), set, ffcontext.NewEvaluationContext(user)))
			},
		},
		{
			name: "named flags",
			run: func(t *testing.T, eval *flagruntime.Evaluator, set *flagruntime.FlagSet, user string, count int,
			) map[string]any {
				t.Helper()

				return valuesOf(
					eval.GetFlagStates(t.Context(), set, ffcontext.NewEvaluationContext(user), audKeys(count)),
				)
			},
		},
		{
			name: "each flag",
			run: func(t *testing.T, eval *flagruntime.Evaluator, set *flagruntime.FlagSet, user string, _ int,
			) map[string]any {
				t.Helper()

				visitor := &stateVisitor{got: map[string]any{}}
				eval.EachFlagState(t.Context(), set, ffcontext.NewEvaluationContext(user), nil, visitor)

				return visitor.got
			},
		},
	}
}

func callTotals(sources []*segmenttest.MemorySource) int {
	total := 0
	for _, source := range sources {
		total += source.Calls(segmenttest.OpContains)
	}

	return total
}

// A flag of a flag set without keys that uses a lookup segment asks the store of its own flag set, however many flag
// sets without keys there are, on a single evaluation, a list of flags and all flags; the same segment name of another
// flag set never answers for it, and one evaluation is one round trip for each flag set.
func TestPublicLookupSegments(t *testing.T) {
	t.Parallel()

	eval := flagruntime.NewEvaluator(newService(t), nil)

	for _, count := range []int{1, 2, 3} {
		for _, path := range publicPaths() {
			t.Run(fmt.Sprintf("%s with %d flag sets", path.name, count), func(t *testing.T) {
				t.Parallel()

				set, sources := publicSegmentsRig(t, count)

				for idx := range count {
					before := callTotals(sources)
					got := path.run(t, eval, set, "user-"+strconv.Itoa(idx), count)

					require.Len(t, got, count)

					for other := range count {
						assert.Equal(t, other == idx, got[aud(other)], "%s asked about user-%d", aud(other), idx)
					}

					assert.Equal(t, count, callTotals(sources)-before, "one round trip for each flag set")
				}
			})
		}
	}
}

// The span of an evaluation that asks the stores of several flag sets tells the total: the calls of every store, not
// those of the last one that was asked.
func TestPublicLookupSegmentsSpanCountsAllStores(t *testing.T) {
	t.Parallel()

	for _, count := range []int{1, 2, 3} {
		t.Run(fmt.Sprintf("%d flag sets", count), func(t *testing.T) {
			t.Parallel()

			recorder := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
			set, _ := publicSegmentsRigWith(t, count, &segmentruntime.Env{
				Traced: true, Tracing: tracing.New(provider, nil, nil),
			})

			ctx, evaluation := provider.Tracer("test").Start(t.Context(), "evaluation")
			flagruntime.NewEvaluator(newService(t), nil).
				AllFlagsState(ctx, set, ffcontext.NewEvaluationContext("user-0"))
			evaluation.End()

			got := map[string]int64{}

			for _, span := range recorder.Ended() {
				if span.Name() != "evaluation" {
					continue
				}

				for _, kv := range span.Attributes() {
					got[string(kv.Key)] = kv.Value.AsInt64()
				}
			}

			assert.Equal(t, int64(count), got["semaphore.segment.store_calls"])
			assert.Equal(t, int64(count), got["semaphore.segment.store_lookups"])
		})
	}
}
