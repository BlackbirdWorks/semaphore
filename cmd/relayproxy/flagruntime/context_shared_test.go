package flagruntime_test

import (
	"fmt"
	"maps"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/ffcontext"
	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

const (
	sharedFlagCount = 1000
	sharedRequests  = 200
	sharedSegments  = segHeader + "  - name: beta\n    members: [user-3, user-7, user-11]\n" +
		"  - name: audience\n    connection: audiences\n    mode: lookup\n"
)

// sharedFlagKinds are the kinds of flag of the set below; each one evaluates the context in another way.
func sharedFlagKinds() []string {
	return []string{
		// 0: a static flag, no rule
		"  defaultRule: {name: default, variation: on}\n",
		// 1: query rules over attributes, the second one reads the enrichment of the flag set
		"  targeting:\n    - {name: gold, query: 'tier eq \"gold\" and age gt 30', variation: on}\n" +
			"    - {name: eu, query: 'region eq \"eu\" and env eq \"prod\" and plan in [\"team\", \"pro\"]', variation: on}\n" +
			"  defaultRule: {name: default, variation: off}\n  metadata: {owner: perf, ticket: NUM}\n",
		// 2: a percentage rollout
		"  defaultRule: {name: default, percentage: {on: 50, off: 50}}\n",
		// 3: a JsonLogic rule
		"  targeting:\n    - name: logic\n      query: '{\"and\": [{\"==\": [{\"var\": \"plan\"}, \"team\"]}, " +
			"{\">\": [{\"var\": \"age\"}, 20]}]}'\n      variation: on\n  defaultRule: {name: default, variation: off}\n",
		// 4: a progressive rollout
		"  defaultRule:\n    name: ramp\n    progressiveRollout:\n" +
			"      initial: {variation: off, percentage: 0, date: 2025-06-01T00:00:00Z}\n" +
			"      end: {variation: on, percentage: 100, date: 2025-07-01T00:00:00Z}\n",
		// 5: a scheduled step that is due and a step that is not
		"  targeting:\n    - {name: gold, query: 'tier eq \"gold\"', variation: off}\n" +
			"  defaultRule: {name: default, variation: off}\n" +
			"  scheduledRollout:\n    - date: 2025-06-01T00:00:00Z\n      targeting:\n" +
			"        - {name: gold, query: 'country eq \"FR\"', variation: on}\n" +
			"    - date: 2030-01-01T00:00:00Z\n      defaultRule: {name: default, variation: on}\n",
		// 6: a static segment and an experimentation window
		"  targeting:\n    - {name: beta, query: 'targetingKey in segment(\"beta\")', variation: on}\n" +
			"  defaultRule: {name: default, variation: off}\n" +
			"  experimentation:\n    start: 2025-06-01T00:00:00Z\n    end: 2030-01-01T00:00:00Z\n",
		// 7: a dynamic segment, on the key and on an attribute of a nested object
		"  targeting:\n    - {name: audience, query: 'targetingKey in segment(\"audience\")', variation: on}\n" +
			"    - {name: nested, query: 'user.id in segment(\"audience\")', variation: on}\n" +
			"  defaultRule: {name: default, variation: off}\n",
		// 8: a bucketing key that is an attribute, with a percentage
		"  bucketingKey: teamId\n  defaultRule: {name: default, percentage: {on: 30, off: 70}}\n",
	}
}

func sharedFlagsYAML() string {
	var builder strings.Builder

	kinds := sharedFlagKinds()

	for i := range sharedFlagCount {
		kind := strings.ReplaceAll(kinds[i%len(kinds)], "NUM", strconv.Itoa(i))
		fmt.Fprintf(&builder, "flag-%04d:\n  variations: {on: true, off: false}\n%s", i, kind)
	}

	return builder.String()
}

// sharedContext is the context of the request number n: attributes of every type the rules read, a nested object, and
// a key that is, or is not, a member of the segments. A fresh context is made for each call.
func sharedContext(request int) ffcontext.EvaluationContext {
	tiers := []string{"gold", "vip", "free"}
	countries := []string{"FR", "DE", "ES"}
	plans := []string{"team", "pro", "free"}

	return ffcontext.NewEvaluationContextBuilder("user-"+strconv.Itoa(request%16)).
		AddCustom("tier", tiers[request%len(tiers)]).
		AddCustom("country", countries[request%len(countries)]).
		AddCustom("age", 15+request%40).
		AddCustom("plan", plans[request%len(plans)]).
		AddCustom("teamId", "team-"+strconv.Itoa(request%5)).
		AddCustom("user", map[string]any{"id": "user-" + strconv.Itoa(request%16)}).
		AddCustom("ratio", 1.5).
		AddCustom("flag", request%2 == 0).
		Build()
}

func sharedSet(t *testing.T) *flagruntime.FlagSet {
	t.Helper()

	members := []string{"user-1", "user-5", "user-9", "user-13"}
	source := segment.NewMemorySource(map[string][]string{audienceSegmentName: members})
	// the lookups of 200 requests on a loaded machine must not meet the timeout of the call to the store
	callTimeout := bootstrap.Duration(longCall)
	builder := viewBuilderWith(t, &flagruntime.SegmentEnv{
		Binder:   &memBinder{source: source},
		Resolver: &bootstrap.SegmentResolver{CallTimeout: &callTimeout},
	})
	built, err := builder.Build(t.Context(), content(1, objs{
		"f1":      obj(flagruntime.KindFlags, []byte(sharedFlagsYAML())),
		segObject: segObj(sharedSegments),
		setsName: setsObj(t, controlplane.FlagSet{
			Name: "a", Sources: src("f1"), SegmentSources: []string{segObject}, APIKeys: []string{keyA},
		}),
	}))
	require.NoError(t, err)
	builder.Commit(built)

	set := built.Runtime.FlagSets["a"]
	require.Len(t, set.Flags, sharedFlagCount)

	return set
}

// stateOf is what a client sees of a flag: the parts of an evaluation that depend on the context.
type stateOf struct {
	Value         any
	Metadata      map[string]any
	Variant       string
	Reason        string
	ErrorCode     string
	SegmentStatus segment.Status
}

func fromState(state *flagstate.FlagState) stateOf {
	return stateOf{
		Value: state.Value, Variant: state.VariationType, Reason: state.Reason,
		ErrorCode: state.ErrorCode, Metadata: maps.Clone(state.Metadata), SegmentStatus: state.SegmentStatus,
	}
}

type collectStates map[string]stateOf

func (collectStates) Expect(int) {}

// Visit is called on the goroutine of the request: a plain map is enough.
func (c collectStates) Visit(key string, state *flagstate.FlagState) { c[key] = fromState(state) }

// A request that evaluates the flags one after the other, from a context it prepared once, answers for every flag as
// the evaluation of that flag alone on a fresh context does, for every kind of rule that reads the context: a rule that
// enriches, a percentage, a progressive rollout, a scheduled step, an experimentation, a static and a dynamic segment.
// The requests run in parallel, and a request does not change its context.
func TestEvaluator_BulkEvaluationEqualsEachFlagAlone(t *testing.T) {
	t.Parallel()

	set := sharedSet(t)
	eval := flagruntime.NewEvaluator(newService(t), &flagruntime.EvaluatorConfig{
		Environment:                 prodEnv,
		EvaluationContextEnrichment: map[string]any{regionKey: "eu"},
	})
	keys := make([]string, 0, len(set.Flags))

	for key := range set.Flags {
		keys = append(keys, key)
	}

	var wg sync.WaitGroup

	for request := range sharedRequests {
		wg.Go(func() {
			ctx := sharedContext(request)
			before := maps.Clone(ctx.GetCustom())

			all := eval.AllFlagsState(t.Context(), set, ctx)
			each := collectStates{}
			eval.EachFlagState(t.Context(), set, ctx, nil, each)
			some := eval.GetFlagStates(t.Context(), set, ctx, keys[:len(keys)/3])

			assert.Equal(t, before, ctx.GetCustom(), "the request must not change its context")
			assert.Len(t, each, len(keys))
			assert.Len(t, some.GetFlags(), len(keys)/3)

			flags := all.GetFlags()

			for _, key := range keys {
				alone, err := eval.RawVariation(t.Context(), set, key, sharedContext(request), nil)
				if err != nil {
					assert.Fail(t, "the flag is not evaluated alone", "%s: %v", key, err)

					continue
				}

				want := stateOf{
					Value: alone.Value, Variant: alone.VariationType, Reason: alone.Reason,
					ErrorCode: alone.ErrorCode, Metadata: alone.Metadata, SegmentStatus: alone.SegmentStatus,
				}
				got := flags[key]

				assert.Equal(t, want, fromState(&got), "AllFlagsState, request %d, %s", request, key)
				assert.Equal(t, want, each[key], "EachFlagState, request %d, %s", request, key)
			}
		})
	}

	wg.Wait()
}
