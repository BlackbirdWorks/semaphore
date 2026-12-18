package flagruntime_test

import (
	"fmt"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

// keyBinder binds a definition to the source that its key names: every flag set has a store of its own.
type keyBinder struct{ sources map[string]*segmenttest.MemorySource }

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

	var (
		sources []*segmenttest.MemorySource
		bySet   = map[string]*segmenttest.MemorySource{}
		in      = objs{}
		sets    []flagspec.FlagSet
	)

	for n := range count {
		id := strconv.Itoa(n)
		source := segmenttest.NewMemorySource(map[string][]string{"audience": {"user-" + id}})
		sources = append(sources, source)
		bySet["k"+id] = source

		flags := fmt.Sprintf("aud-%s:\n  variations: {on: true, off: false}\n  targeting:\n"+
			"    - {name: a, query: 'targetingKey in segment(\"audience\")', variation: on}\n"+
			"  defaultRule: {name: default, variation: off}\n", id)
		doc := lookupDoc + "    key: k" + id + "\n    lru: {enabled: false}\n"

		in["f"+id] = obj(flagruntime.KindFlags, []byte(flags))
		in["s"+id] = segObj(doc)
		sets = append(sets, flagspec.FlagSet{
			Name: "pub-" + id, Sources: src("f" + id), SegmentSources: []string{"s" + id},
		})
	}

	in[setsName] = setsObj(t, sets...)

	built := buildAndCommit(t, viewBuilder(t, keyBinder{sources: bySet}), content(1, in))
	set, route := built.Runtime.Route("")
	require.Equal(t, flagruntime.RouteFlagSet, route)

	return set, sources
}

// A flag of a flag set without keys that uses a lookup segment asks the store of its own flag set, however many flag
// sets without keys there are, on a single evaluation, a list of flags and all flags; the same segment name of another
// flag set never answers for it, and one evaluation is one round trip.
func TestPublicLookupSegments(t *testing.T) {
	t.Parallel()

	eval := flagruntime.NewEvaluator(newService(t), nil)

	paths := map[string]func(t *testing.T, set *flagruntime.FlagSet, user string, count int) map[string]any{
		"single": func(t *testing.T, set *flagruntime.FlagSet, user string, count int) map[string]any {
			t.Helper()

			out := map[string]any{}

			for n := range count {
				key := "aud-" + strconv.Itoa(n)
				got, err := eval.BoolVariationDetails(t.Context(), set, key, ffcontext.NewEvaluationContext(user), false)
				require.NoError(t, err)
				assert.Equal(t, segment.StatusHealthy, got.SegmentStatus, key)

				out[key] = got.Value
			}

			return out
		},
		"all flags": func(t *testing.T, set *flagruntime.FlagSet, user string, _ int) map[string]any {
			out := map[string]any{}
			states := eval.AllFlagsState(t.Context(), set, ffcontext.NewEvaluationContext(user))

			for key, state := range states.GetFlags() {
				out[key] = state.Value
			}

			return out
		},
		"named flags": func(t *testing.T, set *flagruntime.FlagSet, user string, count int) map[string]any {
			out := map[string]any{}
			keys := make([]string, 0, count)

			for n := range count {
				keys = append(keys, "aud-"+strconv.Itoa(n))
			}

			states := eval.GetFlagStates(t.Context(), set, ffcontext.NewEvaluationContext(user), keys)
			for key, state := range states.GetFlags() {
				out[key] = state.Value
			}

			return out
		},
		"each flag": func(t *testing.T, set *flagruntime.FlagSet, user string, _ int) map[string]any {
			visitor := &stateVisitor{got: map[string]any{}}
			eval.EachFlagState(t.Context(), set, ffcontext.NewEvaluationContext(user), nil, visitor)

			return visitor.got
		},
	}

	for _, count := range []int{1, 2, 3} {
		for name, run := range paths {
			t.Run(fmt.Sprintf("%s with %d flag sets", name, count), func(t *testing.T) {
				t.Parallel()

				set, sources := publicSegmentsRig(t, count)

				for n := range count {
					user := "user-" + strconv.Itoa(n)
					before := callTotals(sources)
					got := run(t, set, user, count)

					require.Len(t, got, count)

					for m := range count {
						assert.Equal(t, m == n, got["aud-"+strconv.Itoa(m)], "%s asked about %s", "aud-"+strconv.Itoa(m), user)
					}

					after := callTotals(sources)
					calls := 0

					for i := range after {
						calls += after[i] - before[i]
					}

					assert.Equal(t, count, calls, "one round trip for each flag set that holds a flag asked")
				}
			})
		}
	}
}

func callTotals(sources []*segmenttest.MemorySource) []int {
	out := make([]int, len(sources))
	for i, source := range sources {
		out[i] = source.Calls(segmenttest.OpContains)
	}

	return out
}
