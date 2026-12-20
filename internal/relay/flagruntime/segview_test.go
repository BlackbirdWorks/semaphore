package flagruntime_test

import (
	"log/slog"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

// A dynamic segment in the lookup mode is served: the members of the store target, the answer of a healthy store
// carries no status, a store that fails answers not a member with STORE_ERROR, and the flag is never cacheable.
// uncachedDoc is the lookup segment of lookupDoc with no cache: a second call goes to the store.
const uncachedDoc = lookupDoc + "    lru: {enabled: false}\n"

func TestDynamicSegmentIsServed(t *testing.T) {
	t.Parallel()

	eval := flagruntime.NewEvaluator(newService(t), nil)

	tests := []struct {
		fail            error
		name            string
		target          string
		wantStatus      segment.Status
		wantValue       bool
		wantCacheable   bool
		wantStoreCalled int
	}{
		{name: "member", target: memberAlice, wantValue: true, wantStatus: segment.StatusHealthy, wantStoreCalled: 1},
		{name: "not a member", target: memberBob, wantStatus: segment.StatusHealthy, wantStoreCalled: 1},
		{
			name: "store error", target: memberAlice, fail: errStoreDown, wantStatus: segment.StatusStoreError,
			wantStoreCalled: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice}})
			source.Fail(segmenttest.OpContains, tt.fail)

			set := viewSet(t, &memBinder{source: source}, lookupDoc)
			got, err := eval.BoolVariationDetails(t.Context(),
				set,
				"audience-flag",
				ffcontext.NewEvaluationContext(tt.target),
				false,
			)

			require.NoError(t, err)
			assert.Equal(t, tt.wantValue, got.Value)
			assert.Equal(t, tt.wantStatus, got.SegmentStatus)
			assert.Equal(t, tt.wantCacheable, got.Cacheable)
			assert.Equal(t, tt.wantStoreCalled, source.Calls(segmenttest.OpContains))
		})
	}
}

// The memberships of an evaluation are fetched in one batch before the rules run: one call to the store for one
// flag, and one for all the flags of a bulk evaluation. A flag without dynamic segments costs no call.
func TestDynamicSegmentsAreFetchedInOneBatch(t *testing.T) {
	t.Parallel()

	eval := flagruntime.NewEvaluator(newService(t), nil)

	tests := []struct {
		run       func(set *flagruntime.FlagSet) any
		name      string
		wantCalls int
	}{
		{
			name: "one flag", wantCalls: 1,
			run: func(set *flagruntime.FlagSet) any {
				got, err := eval.BoolVariationDetails(t.Context(),
					set,
					"audience-flag",
					ffcontext.NewEvaluationContext(memberAlice),
					false,
				)
				require.NoError(t, err)

				return got.Value
			},
		},
		{
			name: "plain flag", wantCalls: 0,
			run: func(set *flagruntime.FlagSet) any {
				got, err := eval.BoolVariationDetails(t.Context(),
					set,
					"plain-flag",
					ffcontext.NewEvaluationContext(memberAlice),
					false,
				)
				require.NoError(t, err)

				return got.Value
			},
		},
		{
			name: "all flags", wantCalls: 1,
			run: func(set *flagruntime.FlagSet) any {
				states := eval.AllFlagsState(t.Context(), set, ffcontext.NewEvaluationContext(memberAlice))

				return states.GetFlags()["twin-flag"].Value
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice}})

			// no cache: a second call to the store would show, where a cached answer would hide it
			env := &segmentruntime.Env{Binder: &memBinder{source: source}}
			set := buildAndCommit(t, viewBuilderWith(t, env), viewContent(t, uncachedDoc)).Runtime.FlagSets["a"]

			assert.Equal(t, true, tt.run(set))
			assert.Equal(t, tt.wantCalls, source.Calls(segmenttest.OpContains))
		})
	}
}

// The view is part of the generation: a build that leaves the flag set unchanged carries the same view, a definition
// that changes gets a new one, and a binder that fails leaves the segment unserved with a problem on the flag set.
func TestSegmentViewFollowsTheFlagSet(t *testing.T) {
	t.Parallel()

	source := segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice}})
	binder := &memBinder{source: source}
	builder := viewBuilder(t, binder)

	first := buildAndCommit(t, builder, viewContent(t, lookupDoc))
	next := viewContent(t, lookupDoc)
	next.Generation = 2
	same := buildAndCommit(t, builder, next)

	require.NotNil(t, first.Runtime.FlagSets["a"].Segments.View)
	assert.Same(t, first.Runtime.FlagSets["a"].Segments.View, same.Runtime.FlagSets["a"].Segments.View)
	assert.Equal(t, int32(1), binder.binds.Load(), "an unchanged flag set binds nothing")

	changed := viewContent(t, lookupDoc+"    lru: {ttl: 1m}\n")
	changed.Generation = 3
	other := buildAndCommit(t, builder, changed)

	assert.NotSame(t, first.Runtime.FlagSets["a"].Segments.View, other.Runtime.FlagSets["a"].Segments.View)
	assert.Equal(t, int32(2), binder.binds.Load())

	broken := viewSet(t, &memBinder{source: source, failed: true}, lookupDoc)
	assert.Nil(t, broken.Segments.View)
	assert.Equal(t, flagruntime.StateDegraded, broken.State)
}

// The attributes that only the enrichment of the flag set gives are fetched in the same batch as the others: a bulk
// request makes one call, not one for each rule.
func TestPrefetchReadsTheEnrichedAttributes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		enrich    map[string]any
		request   map[string]any
		name      string
		wantCalls int
		wantValue bool
	}{
		{
			name:      "only the enrichment",
			enrich:    map[string]any{tenantAttribute: memberAlice},
			wantCalls: 1,
			wantValue: true,
		},
		{
			name: "the enrichment wins", enrich: map[string]any{tenantAttribute: memberBob},
			request: map[string]any{tenantAttribute: memberAlice}, wantCalls: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice}})
			env := &segmentruntime.Env{Binder: &memBinder{source: source}}
			set := buildAndCommit(t, viewBuilderWith(t, env), viewContent(t, uncachedDoc)).Runtime.FlagSets["a"]
			eval := flagruntime.NewEvaluator(newService(t), &flagruntime.EvaluatorConfig{
				EvaluationContextEnrichment: tt.enrich,
				FlagSetEnrichment:           nil,
				TrackEvent:                  nil,
				Environment:                 "",
				DisableSemaphoreMetadata:    false,
			})

			evalCtx := ffcontext.NewEvaluationContextBuilder("k")
			for name, value := range tt.request {
				evalCtx.AddCustom(name, value)
			}

			states := eval.AllFlagsState(t.Context(), set, evalCtx.Build())

			assert.Equal(t, tt.wantValue, states.GetFlags()["tenant-twin"].Value)
			assert.Equal(t, tt.wantValue, states.GetFlags()["tenant-flag"].Value)
			assert.Equal(t, tt.wantCalls, source.Calls(segmenttest.OpContains))
		})
	}
}

// The snapshot mode is served like the lookup mode when the connections of the bootstrap file are not known.
func TestSnapshotIsServedWithoutKnownConnections(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		doc            string
		wantRejections int
		wantServed     bool
	}{
		{name: "snapshot", doc: audienceDoc(connAudiences, ""), wantServed: true},
		{name: "lookup", doc: audienceDoc(connAudiences, "lookup"), wantServed: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice}})
			builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{
				Segments: &segmentruntime.Env{Binder: &memBinder{source: source}},
			})
			built := buildAndCommit(t, builder, viewContent(t, tt.doc))

			assert.Len(t, built.SegmentRejections, tt.wantRejections)
			assert.Equal(t, tt.wantServed, built.Runtime.FlagSets["a"].Segments.View != nil)
		})
	}
}

// A flag whose segment is not served has the same status and cacheability on every endpoint, whatever the other flags
// of the set use: NOT_CONFIGURED, not cacheable, on a single evaluation and in a bulk one.
func TestUnservedSegmentHasOneStatusOnEveryEndpoint(t *testing.T) {
	t.Parallel()

	const doc = lookupDoc + "  - name: ghost\n    connection: nowhere\n    mode: lookup\n"

	tests := []struct {
		name       string
		flag       string
		wantStatus segment.Status
	}{
		{name: "rejected", flag: "ghost-flag", wantStatus: segment.StatusNotConfigured},
		{name: "served", flag: audienceFlag, wantStatus: segment.StatusHealthy},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice}})
			set := viewSet(t, &memBinder{source: source}, doc)
			eval := flagruntime.NewEvaluator(newService(t), nil)
			evalCtx := ffcontext.NewEvaluationContext(memberAlice)

			single, err := eval.BoolVariationDetails(t.Context(), set, tt.flag, evalCtx, false)
			require.NoError(t, err)

			all := eval.AllFlagsState(t.Context(), set, evalCtx)
			one := eval.GetFlagStates(t.Context(), set, evalCtx, []string{tt.flag})
			bulk, listed := all.GetFlags()[tt.flag], one.GetFlags()[tt.flag]

			assert.Equal(t, tt.wantStatus, single.SegmentStatus, "single")
			assert.Equal(t, tt.wantStatus, bulk.SegmentStatus, "bulk")
			assert.Equal(t, tt.wantStatus, listed.SegmentStatus, "bulk of listed flags")

			_, bulkCacheable := bulk.Metadata[flagruntime.MetadataCacheable]

			assert.Equal(t, single.Cacheable, bulkCacheable)
		})
	}
}

// A store that is down does not write a line for every evaluation: the evaluations answer STORE_ERROR and the
// outage is told by the log of the connection (once, when it goes down) and by the metrics.
func TestAnOutageDoesNotLogForEveryEvaluation(t *testing.T) {
	t.Parallel()

	const evaluations = 1_000

	tests := []struct {
		ctx  ffcontext.Context
		name string
		flag string
	}{
		{name: "read by the batch", flag: audienceFlag, ctx: ffcontext.NewEvaluationContext(memberAlice)},
		{
			name: "read by the rule", flag: "typed-flag",
			ctx: ffcontext.NewEvaluationContextBuilder("k").AddCustom("user", struct {
				ID string `json:"id"`
			}{ID: memberAlice}).Build(),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var records atomic.Int64

			svc := flagdef.NewService(flagdef.WithLogger(slog.New(countingHandler{records: &records})))
			t.Cleanup(svc.Close)

			source := segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice}})
			source.Fail(segmenttest.OpContains, errStoreDown)

			set := viewSet(t, &memBinder{source: source}, lookupDoc)
			eval := flagruntime.NewEvaluator(svc, nil)

			for range evaluations {
				got, err := eval.BoolVariationDetails(t.Context(), set, tt.flag, tt.ctx, false)
				require.NoError(t, err)
				require.Equal(t, segment.StatusStoreError, got.SegmentStatus)
			}

			assert.Zero(t, records.Load())
		})
	}
}

// A lookup that the batch could not read (an attribute inside a typed object) is asked when the rule reaches it.
func TestSegmentViewAsksWhatTheBatchCouldNotRead(t *testing.T) {
	t.Parallel()

	type user struct {
		ID string `json:"id"`
	}

	source := segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice}})
	set := viewSet(t, &memBinder{source: source}, lookupDoc)
	eval := flagruntime.NewEvaluator(newService(t), nil)

	evalCtx := ffcontext.NewEvaluationContextBuilder("k").AddCustom("user", user{ID: memberAlice}).Build()
	got, err := eval.BoolVariationDetails(t.Context(), set, "typed-flag", evalCtx, false)

	require.NoError(t, err)
	assert.True(t, got.Value)
	assert.Equal(t, 1, source.Calls(segmenttest.OpContains))
}
