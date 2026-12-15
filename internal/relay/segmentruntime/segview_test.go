package segmentruntime_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

var (
	errStoreDown    = errors.New("the store is down")
	errNoConnection = errors.New("no such connection")
)

// memBinder binds every definition of the connection "audiences" to one in-memory source.
type memBinder struct {
	source  *segmenttest.MemorySource
	missing []segment.MissingKey
	mu      sync.Mutex
	binds   atomic.Int32
	failed  bool
	// sized gives the binding the size check of a store that can count a set.
	sized bool
}

func (b *memBinder) Bind(
	connection string, defs []segmentruntime.BoundDefinition,
) (*segmentruntime.Binding, error) {
	b.binds.Add(1)

	b.mu.Lock()

	for i := range defs {
		b.missing = append(b.missing, defs[i].Missing)
	}

	b.mu.Unlock()

	if b.failed || connection != connAudiences {
		return nil, errNoConnection
	}

	binding := &segmentruntime.Binding{Provider: b.source, Versioner: b.source, Source: b.source}
	if b.sized {
		binding.Sizer = b.source
	}

	return binding, nil
}

const (
	viewFlagsYAML = `
audience-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: audience, query: 'targetingKey in segment("audience")', variation: on}
  defaultRule: {name: default, variation: off}
twin-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: audience, query: 'targetingKey in segment("audience")', variation: on}
  defaultRule: {name: default, variation: off}
typed-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: audience, query: 'user.id in segment("audience")', variation: on}
  defaultRule: {name: default, variation: off}
either-flag:
  variations: {on: true, off: false}
  targeting:
    - name: audience
      query: 'targetingKey in segment("audience") or
        targetingKey in segment("strict")'
      variation: on
  defaultRule: {name: default, variation: off}
tenant-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: tenant, query: 'tenant in segment("audience")', variation: on}
  defaultRule: {name: default, variation: off}
tenant-twin:
  variations: {on: true, off: false}
  targeting:
    - {name: tenant, query: 'tenant in segment("audience")', variation: on}
  defaultRule: {name: default, variation: off}
ghost-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: ghost, query: 'targetingKey in segment("ghost")', variation: on}
  defaultRule: {name: default, variation: off}
plain-flag:
  variations: {on: true, off: false}
  defaultRule: {name: default, variation: on}
`
	lookupDoc = segHeader + "  - name: audience\n    connection: audiences\n    mode: lookup\n"
)

func viewBuilder(tb testing.TB, binder segmentruntime.Binder) *flagruntime.Builder {
	tb.Helper()

	return viewBuilderWith(tb, &segmentruntime.Env{Binder: binder})
}

func viewBuilderWith(tb testing.TB, env *segmentruntime.Env) *flagruntime.Builder {
	tb.Helper()

	stores := segmentruntime.StoreTable{connAudiences: {Kind: kindRedis, Capabilities: bothStore()}}

	return flagruntime.NewBuilder(newService(tb), flagruntime.BuilderOptions{SegmentStores: stores, Segments: env})
}

func viewContent(tb testing.TB, doc string) *flagruntime.Content {
	tb.Helper()

	return content(1, objs{
		"f1":      obj(flagruntime.KindFlags, []byte(viewFlagsYAML)),
		segObject: segObj(doc),
		setsName: setsObj(tb, flagspec.FlagSet{
			Name: "a", Sources: src("f1"), SegmentSources: []string{segObject}, APIKeys: []string{keyA},
		}),
	})
}

func viewSet(t *testing.T, binder segmentruntime.Binder, doc string) *flagruntime.FlagSet {
	t.Helper()

	return buildAndCommit(t, viewBuilder(t, binder), viewContent(t, doc)).Runtime.FlagSets["a"]
}

// RefreshVersions polls the version key of a segment when its interval is due: a change of the version is a cache
// miss, so the next lookup asks the store again; a poll that is not due reads nothing.
func TestSegmentViewRefreshVersions(t *testing.T) {
	t.Parallel()

	const doc = lookupDoc + "    version: {key: audience-version}\n"

	start := time.Unix(1_000, 0)
	eval := flagruntime.NewEvaluator(newService(t), nil)
	source := segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice}})
	set := viewSet(t, &memBinder{source: source}, doc)
	view := set.Segments.View
	ctx := ffcontext.NewEvaluationContext(memberBob)

	tests := []struct {
		name         string
		at           time.Duration
		change       bool
		wantValue    bool
		wantVersions int
	}{
		{name: "first poll", at: 0, wantVersions: 1},
		{name: "not due", at: time.Second, change: true, wantVersions: 1},
		{name: "due, new members", at: 6 * time.Second, wantVersions: 2, wantValue: true},
	}

	// the rows are the steps of one history: they run in order, on one store
	for _, tt := range tests {
		if tt.change {
			source.Set(audienceSegmentName, []string{memberAlice, memberBob})
		}

		require.NoError(t, view.RefreshVersions(t.Context(), start.Add(tt.at)), tt.name)

		got, err := eval.BoolVariationDetails(t.Context(), set, "audience-flag", ctx, false)
		require.NoError(t, err, tt.name)
		assert.Equal(t, tt.wantValue, got.Value, tt.name)
		assert.Equal(t, tt.wantVersions, source.Calls(segmenttest.OpVersion), tt.name)
	}
}

// The watcher polls a view when its interval is due on the time it has waited, and stops when its context ends. The
// test drives the waits one by one: a tick of one second, a default interval of five.
func TestRunSegmentVersions(t *testing.T) {
	t.Parallel()

	source := segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice}})
	holder := flagruntime.NewHolder()
	eng := flagruntime.NewEngine(
		nil,
		newService(t),
		holder,
		flagruntime.WithSegmentStores(
			segmentruntime.StoreTable{connAudiences: {Kind: kindRedis, Capabilities: bothStore()}},
		),
		flagruntime.WithSegments(&segmentruntime.Env{Binder: &memBinder{source: source}}),
	)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	engineDone := make(chan struct{})

	go func() {
		defer close(engineDone)

		eng.Run(ctx)
	}()

	eng.Submit(revision(viewContent(t, lookupDoc+"    version: {key: v}\n"), 1))

	_, err := eng.Await(ctx, 1)
	require.NoError(t, err)

	var (
		failures atomic.Int32
		tick     = newTicker()
		done     = make(chan struct{})
	)

	go func() {
		defer close(done)

		segmentruntime.RunVersions(ctx, viewsOf(holder), &segmentruntime.Poll{
			Wait:    tick.wait,
			OnPass:  tick.onPass,
			OnIdle:  tick.onIdle,
			Tick:    time.Second,
			OnError: func(error) { failures.Add(1) },
		})
	}()

	bounded := func(what string, ch <-chan struct{}) {
		select {
		case <-ch:
		case <-time.After(5 * time.Second):
			assert.Fail(t, what)
		}
	}

	source.Fail(segmenttest.OpVersion, errStoreDown)

	// the ticks of one second: the first poll is due at once, the next one five seconds later
	steps := []struct {
		name         string
		wantFailures int32
	}{
		{name: "1s", wantFailures: 1},
		{name: "2s", wantFailures: 1},
		{name: "3s", wantFailures: 1},
		{name: "4s", wantFailures: 1},
		{name: "5s", wantFailures: 1},
		{name: "6s", wantFailures: 2},
	}

	for _, step := range steps {
		tick.joined(t, 1)
		assert.Equal(t, step.wantFailures, failures.Load(), step.name)
	}

	cancel()

	for _, stopped := range []chan struct{}{done, engineDone} {
		bounded("a loop did not stop when its context ended", stopped)
	}
}

// A view reports what it serves.
func TestSegmentViewReports(t *testing.T) {
	t.Parallel()

	source := segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice}})
	view := viewSet(t, &memBinder{source: source}, lookupDoc).Segments.View

	var none *segmentruntime.View

	healthy, failing := view.Health()
	assert.Equal(t, 1, healthy)
	assert.Equal(t, 0, failing)
	assert.Equal(t, []string{connAudiences}, view.Connections())
	assert.True(t, view.Serves(audienceSegmentName))
	assert.False(t, view.Serves("other"))
	assert.False(t, none.Serves(audienceSegmentName))
	assert.Nil(t, none.Connections())
}

// The definitions of a flag set that read a missing key differently are one binding and one resolver, and a request
// that reaches both asks the store once (one call for the evaluation); the cache settings of the file and of the
// definition apply, and the observer counts what the resolvers do.
func TestSegmentViewGroupsAndSettings(t *testing.T) {
	t.Parallel()

	const doc = lookupDoc + "    lru: {ttl: 1m, maxEntries: 10}\n" +
		"  - name: strict\n    connection: audiences\n    mode: lookup\n    missingKey: unknown\n"

	var (
		counters resolver.Counters
		calls    = time.Second
		entries  = 100
	)

	source := segmenttest.NewMemorySource(
		map[string][]string{audienceSegmentName: {memberAlice}, "strict": {memberBob}},
	)
	binder := &memBinder{source: source}
	stores := segmentruntime.StoreTable{connAudiences: {Kind: kindRedis, Capabilities: bothStore()}}
	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{
		SegmentStores: stores, Segments: &segmentruntime.Env{
			Binder: binder, Observer: &counters,
			Resolver: &bootstrap.SegmentResolver{CallTimeout: durationOf(calls)},
			LRU:      &flagspec.LRUSettings{MaxEntries: &entries},
		},
	})
	set := buildAndCommit(t, builder, viewContent(t, doc)).Runtime.FlagSets["a"]
	eval := flagruntime.NewEvaluator(newService(t), nil)

	assert.ElementsMatch(t, []segment.MissingKey{segment.MissingNotMember, segment.MissingUnknown}, binder.missing)

	tests := []struct {
		name      string
		target    string
		wantValue bool
	}{
		{name: "first group", target: memberAlice, wantValue: true},
		{name: "second group", target: memberBob, wantValue: true},
		{name: "neither", target: "carol"},
	}

	for _, tt := range tests {
		got, err := eval.BoolVariationDetails(
			t.Context(),
			set,
			"either-flag",
			ffcontext.NewEvaluationContext(tt.target),
			false,
		)
		require.NoError(t, err, tt.name)
		assert.Equal(t, tt.wantValue, got.Value, tt.name)
	}

	assert.Equal(t, 3, source.Calls(segmenttest.OpContains), "one call for each evaluation, whatever the missing keys")

	_, err := eval.BoolVariationDetails(
		t.Context(),
		set,
		"either-flag",
		ffcontext.NewEvaluationContext(memberAlice),
		false,
	)
	require.NoError(t, err)
	assert.Positive(t, counters.Snapshot().Hits, "the second evaluation of alice is answered by the cache")
}

func durationOf(d time.Duration) *bootstrap.Duration {
	v := bootstrap.Duration(d)

	return &v
}

// A segment without a version key is never polled.
func TestSegmentViewWithoutVersionKeyIsNotPolled(t *testing.T) {
	t.Parallel()

	source := segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice}})
	view := viewSet(t, &memBinder{source: source}, lookupDoc+"    version: {value: v1}\n").Segments.View

	require.NoError(t, view.RefreshVersions(t.Context(), time.Unix(1_000, 0)))
	assert.Equal(t, 0, source.Calls(segmenttest.OpVersion))
}

const (
	tenantAttribute = "tenant"
	audienceFlag    = "audience-flag"
)

// The interval of a group is the shortest effective interval of its definitions: the default of five seconds only
// stands for a definition that gives none, so an explicit minute alone is a minute.
func TestSegmentViewPollInterval(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		doc       string
		at        []time.Duration
		wantCalls int
	}{
		{
			name: "a minute alone", doc: lookupDoc + "    version: {key: v1, interval: 1m}\n",
			at: []time.Duration{0, 6 * time.Second, 59 * time.Second, 61 * time.Second}, wantCalls: 2,
		},
		{
			name: "a minute and the default",
			doc:  lookupDoc + "    version: {key: v1, interval: 1m}\n" + sprintOther(""),
			at:   []time.Duration{0, 4 * time.Second, 6 * time.Second}, wantCalls: 4,
		},
		{
			name: "a minute and ten minutes",
			doc:  lookupDoc + "    version: {key: v1, interval: 1m}\n" + sprintOther(", interval: 10m"),
			at:   []time.Duration{0, 6 * time.Second, 11 * time.Second}, wantCalls: 2,
		},
		{
			name: "a minute and ten seconds",
			doc:  lookupDoc + "    version: {key: v1, interval: 1m}\n" + sprintOther(", interval: 10s"),
			at:   []time.Duration{0, 6 * time.Second, 11 * time.Second}, wantCalls: 4,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice}})
			view := viewSet(t, &memBinder{source: source}, tt.doc).Segments.View

			for _, at := range tt.at {
				require.NoError(t, view.RefreshVersions(t.Context(), time.Unix(1_000, 0).Add(at)))
			}

			assert.Equal(t, tt.wantCalls, source.Calls(segmenttest.OpVersion))
		})
	}
}

func sprintOther(interval string) string {
	return "  - name: other\n    connection: audiences\n    mode: lookup\n    version: {key: v2" + interval + "}\n"
}

// A view answers only the segments it serves: a lookup of another name stays Unknown, although the store would answer
// it.
func TestSegmentViewContains(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		segment   string
		id        string
		wantState segment.State
	}{
		{name: "served member", segment: audienceSegmentName, id: memberAlice, wantState: segment.Member},
		{name: "served not a member", segment: audienceSegmentName, id: memberBob, wantState: segment.NotMember},
		{name: "unserved", segment: "ghost", id: memberAlice, wantState: segment.Unknown},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// the in-memory source answers NotMember for a segment it does not hold
			source := segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice}})
			view := viewSet(t, &memBinder{source: source}, lookupDoc).Segments.View

			lookups := []segment.Lookup{{Segment: tt.segment, ID: tt.id}}

			require.NoError(t, view.Contains(t.Context(), lookups))
			assert.Equal(t, tt.wantState, lookups[0].State)
		})
	}
}
