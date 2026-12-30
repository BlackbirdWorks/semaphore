package segmentruntime_test

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"os"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	resultAnswered = "answered"
	resultTimeout  = "timeout"
)

var errStoreRefused = errors.New("the store refused")

// connStore is the store client of one connection: it answers after delay (the clock of the bubble) and counts its
// round trips; a stalled one answers nothing until its context ends; a panicking one panics.
type connStore struct {
	segment.NoCapabilities

	// release ends a stalled call that the resolver left running when its bound fired (a client that ignores its
	// context).
	release chan struct{}
	// fail is the error of a store that answers with one.
	fail  error
	delay time.Duration
	trips atomic.Int64
	stall bool
	boom  bool
}

type multiBinder struct {
	stores map[string]*connStore
	bound  time.Duration
}

// isMember is the data of every store: a pure function, so the expected answer needs no copy of a store.
func isMember(name, id string) bool {
	h := fnv.New32a()
	_, _ = h.Write([]byte(name + "/" + id))

	return h.Sum32()%2 == 0
}

func (s *connStore) Contains(ctx context.Context, lookups []segment.Lookup) error {
	s.trips.Add(1)

	if s.boom {
		panic("a store client panics")
	}

	if s.fail != nil {
		return s.fail
	}

	if s.stall {
		select {
		case <-ctx.Done():
			return fmt.Errorf("stalled store: %w", ctx.Err())
		case <-s.release:
			return nil
		}
	}

	if s.delay > 0 {
		wait(s.delay)
	}

	for i := range lookups {
		lookups[i].State = segment.NotMember
		if isMember(lookups[i].Segment, lookups[i].ID) {
			lookups[i].State = segment.Member
		}
	}

	return nil
}

// wait is a round trip of length. A sleep shorter than a millisecond lasts about a millisecond on some hosts (the timer
// of the poller), so a short round trip yields the processor until its time has passed: the other calls run meanwhile,
// as they do while a real connection waits.
func wait(length time.Duration) {
	if length >= time.Millisecond {
		//idioms:allow nosleep: simulates real network round-trip latency for concurrency test
		time.Sleep(length)

		return
	}

	//idioms:allow wallclock: sub-millisecond busy-yield simulates real round-trip latency
	for start := time.Now(); time.Since(start) < length; {
		runtime.Gosched()
	}
}

func (b *multiBinder) Bind(
	connection string, _ []segmentruntime.BoundDefinition,
) (*segmentruntime.Binding, error) {
	source := segmenttest.NewMemorySource(nil)

	return &segmentruntime.Binding{
		Provider: b.stores[connection], Versioner: source, Source: source, LookupBound: b.bound,
	}, nil
}

// multiView is a view of the segments s0..s(2n-1): s(2k) and s(2k+1) are on connection c<k>.
func multiView(tb testing.TB, conns int, binder segmentruntime.Binder) *segmentruntime.View {
	tb.Helper()

	return multiViewEnv(tb, conns, patient(&segmentruntime.Env{Binder: binder}))
}

// multiViewEnv is [multiView] with the whole environment of the segments (to trace, for one).
func multiViewEnv(tb testing.TB, conns int, env *segmentruntime.Env) *segmentruntime.View {
	tb.Helper()

	doc := append(make([]string, 0, 1+2*conns), segHeader)
	table := segmentruntime.StoreTable{}

	for c := range conns {
		name := fmt.Sprintf("c%d", c)
		table[name] = segmentruntime.Store{Kind: kindRedis, Capabilities: bothStore()}

		for k := range 2 {
			doc = append(doc, fmt.Sprintf("  - name: s%d\n    connection: %s\n    mode: lookup\n", 2*c+k, name))
		}
	}

	builder := flagruntime.NewBuilder(newService(tb), flagruntime.BuilderOptions{
		SegmentStores: table, Segments: env,
	})

	built, err := builder.Build(context.Background(), viewContent(tb, strings.Join(doc, "")))
	require.NoError(tb, err)

	builder.Commit(built)

	return built.Runtime.FlagSets["a"].Segments.View
}

// objectsView is a view of the segments s0..s(2n-1) like [multiView], each one in a segments object of its own, so the
// two segments of a connection are two groups on that connection.
func objectsView(tb testing.TB, conns int, binder segmentruntime.Binder) *segmentruntime.View {
	tb.Helper()

	table := segmentruntime.StoreTable{}
	objects := objs{"f1": obj(flagruntime.KindFlags, []byte(viewFlagsYAML))}
	names := make([]string, 0, 2*conns)

	for conn := range conns {
		name := fmt.Sprintf("c%d", conn)
		table[name] = segmentruntime.Store{Kind: kindRedis, Capabilities: bothStore()}

		for k := range 2 {
			object := fmt.Sprintf("object%d", 2*conn+k)
			names = append(names, object)
			objects[object] = segObj(segHeader + fmt.Sprintf(
				"  - name: s%d\n    connection: %s\n    mode: lookup\n", 2*conn+k, name))
		}
	}

	objects[setsName] = setsObj(tb, flagspec.FlagSet{
		Name: "a", Sources: src("f1"), SegmentSources: names, APIKeys: []string{keyA},
	})

	builder := flagruntime.NewBuilder(newService(tb), flagruntime.BuilderOptions{
		SegmentStores: table, Segments: patient(&segmentruntime.Env{Binder: binder}),
	})

	built, err := builder.Build(context.Background(), content(1, objects))
	require.NoError(tb, err)

	builder.Commit(built)

	return built.Runtime.FlagSets["a"].Segments.View
}

func newStores(conns int, delay time.Duration) map[string]*connStore {
	out := map[string]*connStore{}
	for c := range conns {
		out[fmt.Sprintf("c%d", c)] = &connStore{delay: delay, release: make(chan struct{})}
	}

	return out
}

func wantStates(lookups []segment.Lookup) []segment.State {
	out := make([]segment.State, len(lookups))
	for i, l := range lookups {
		out[i] = segment.NotMember
		if isMember(l.Segment, l.ID) {
			out[i] = segment.Member
		}
	}

	return out
}

func statesOf(lookups []segment.Lookup) []segment.State {
	out := make([]segment.State, len(lookups))
	for i, l := range lookups {
		out[i] = l.State
	}

	return out
}

// The lookups of one evaluation that reach two connections are asked at the same time: a healthy pair costs the longer
// of the two round trips, not their sum; a stalled connection costs its own bound and leaves the answer of the other.
func TestViewContains_ConnectionsAtTheSameTime(t *testing.T) {
	t.Parallel()

	const bound = 10 * time.Millisecond

	tests := []struct {
		name       string
		delays     [2]time.Duration
		cancelAt   time.Duration
		wantWaited time.Duration
		stalled    int // 1 + index, 0 for none
		wantC1     segment.State
		wantC0     segment.State
		wantErr    bool
	}{
		{
			name: "healthy, the longer of the two", delays: [2]time.Duration{time.Millisecond, 3 * time.Millisecond},
			wantWaited: 3 * time.Millisecond, wantC0: segment.Member, wantC1: segment.Member,
		},
		{
			name: "the first connection stalled", delays: [2]time.Duration{time.Millisecond, time.Millisecond},
			stalled: 1, wantWaited: bound, wantErr: true, wantC0: segment.Unknown, wantC1: segment.Member,
		},
		{
			name: "the second connection stalled", delays: [2]time.Duration{time.Millisecond, time.Millisecond},
			stalled: 2, wantWaited: bound, wantErr: true, wantC0: segment.Member, wantC1: segment.Unknown,
		},
		{
			name: "the request ends first", delays: [2]time.Duration{time.Millisecond, time.Millisecond}, stalled: 3,
			cancelAt: 4 * time.Millisecond, wantWaited: 4 * time.Millisecond, wantErr: true,
			wantC0: segment.Unknown, wantC1: segment.Unknown,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				stores := newStores(2, 0)
				stores["c0"].delay, stores["c1"].delay = tt.delays[0], tt.delays[1]

				for _, store := range stores {
					t.Cleanup(func() { close(store.release) })
				}

				stores["c0"].stall = tt.stalled == 1 || tt.stalled == 3
				stores["c1"].stall = tt.stalled == 2 || tt.stalled == 3

				view := multiView(t, 2, &multiBinder{stores: stores, bound: bound})

				// both ids are members of their segment
				lookups := []segment.Lookup{
					{Segment: "s0", ID: findMember("s0")}, {Segment: "s2", ID: findMember("s2")},
				}

				ctx := t.Context()

				if tt.cancelAt > 0 {
					var cancel context.CancelFunc

					ctx, cancel = context.WithCancel(ctx)
					time.AfterFunc(tt.cancelAt, cancel)
				}

				started := time.Now()
				err := view.Contains(ctx, lookups)

				assert.Equal(t, tt.wantWaited, time.Since(started))
				assert.Equal(t, tt.wantErr, err != nil)
				assert.Equal(t, []segment.State{tt.wantC0, tt.wantC1}, statesOf(lookups))
				assert.EqualValues(t, 1, stores["c0"].trips.Load())
				assert.EqualValues(t, 1, stores["c1"].trips.Load())
			})
		})
	}
}

func findMember(name string) string {
	for i := 0; ; i++ {
		if id := fmt.Sprintf("m%d", i); isMember(name, id) {
			return id
		}
	}
}

// A panic of the store client of one connection is that connection's error: the other answers, the evaluation returns.
func TestViewContains_PanicOfOneConnection(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		stores := newStores(2, time.Millisecond)
		stores["c1"].boom = true

		view := multiView(t, 2, &multiBinder{stores: stores, bound: time.Second})
		lookups := []segment.Lookup{{Segment: "s0", ID: findMember("s0")}, {Segment: "s2", ID: "x"}}

		err := view.Contains(t.Context(), lookups)

		require.Error(t, err)
		assert.Equal(t, []segment.State{segment.Member, segment.Unknown}, statesOf(lookups))
	})
}

func tripsOf(stores map[string]*connStore) map[string]int64 {
	out := map[string]int64{}
	for name, store := range stores {
		out[name] = store.trips.Load()
	}

	return out
}

// tripsSince is the connections whose round trips grew since before, with how much.
func tripsSince(stores map[string]*connStore, before map[string]int64) map[string]int64 {
	out := map[string]int64{}

	for name, store := range stores {
		if grown := store.trips.Load() - before[name]; grown != 0 {
			out[name] = grown
		}
	}

	return out
}

// randomCase is the lookups of one case of the differential test, each with an id of its own (so no cache answers), and
// the connections that they reach.
func randomCase(rng *rand.Rand, number, conns int) ([]segment.Lookup, map[string]int64) {
	lookups := make([]segment.Lookup, 1+rng.IntN(6))
	reached := map[string]int64{}

	for k := range lookups {
		seg := rng.IntN(2 * conns)
		lookups[k] = segment.Lookup{Segment: fmt.Sprintf("s%d", seg), ID: fmt.Sprintf("u%d-%d", number, k)}
		reached[fmt.Sprintf("c%d", seg/2)] = 1
	}

	return lookups, reached
}

// The answer of the concurrent path is the answer of the lookups taken one connection at a time: random lookups over
// two or three connections, every case with its own ids, one round trip for each connection that the case reaches and
// none for the others.
func TestViewContains_DifferentialAgainstTheModel(t *testing.T) {
	t.Parallel()

	for _, conns := range []int{2, 3} {
		t.Run(fmt.Sprintf("%d connections", conns), func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				stores := newStores(conns, time.Millisecond)
				view := multiView(t, conns, &multiBinder{stores: stores, bound: time.Second})
				rng := rand.New(rand.NewPCG(uint64(conns), 7))

				var wrong, badTrips int

				for number := range 2000 {
					lookups, reached := randomCase(rng, number, conns)
					before := tripsOf(stores)
					err := view.Contains(t.Context(), lookups)

					if err != nil || !assert.ObjectsAreEqual(wantStates(lookups), statesOf(lookups)) {
						wrong++
					}

					if !assert.ObjectsAreEqual(reached, tripsSince(stores, before)) {
						badTrips++
					}
				}

				assert.Zero(t, wrong, "cases that differ from the model")
				assert.Zero(t, badTrips, "connections with a round trip count other than one for a reached connection")
			})
		})
	}
}

// BenchmarkViewContains is the cost of the lookups of one evaluation: on one connection (the common path) and on two,
// with a round trip of a fixed time on each store (the delay is real time here). A "hits" case asks the same ids each
// time, so the cache of the resolver answers all of them and no store is called; a "groups" case puts the two segments
// of a connection in two segments objects.
func BenchmarkViewContains(b *testing.B) {
	for _, bench := range []struct {
		name   string
		conns  int
		delay  time.Duration
		hits   bool
		groups bool
	}{
		{name: "one connection", conns: 1},
		{name: "two connections", conns: 2},
		{name: "one connection 1ms", conns: 1, delay: time.Millisecond},
		{name: "two connections 1ms", conns: 2, delay: time.Millisecond},
		{name: "one connection 150us", conns: 1, delay: 150 * time.Microsecond},
		{name: "two connections 150us", conns: 2, delay: 150 * time.Microsecond},
		{name: "one connection hits", conns: 1, hits: true},
		{name: "two connections hits", conns: 2, hits: true},
		{name: "one connection two groups hits", conns: 1, hits: true, groups: true},
		{name: "one connection two groups", conns: 1, groups: true},
	} {
		b.Run(bench.name, func(b *testing.B) {
			binder := &multiBinder{stores: newStores(bench.conns, bench.delay), bound: time.Second}

			build := multiView
			if bench.groups {
				build = objectsView
			}

			view := build(b, bench.conns, binder)
			lookups := make([]segment.Lookup, 2*bench.conns)

			b.ReportAllocs()

			for iter := 0; b.Loop(); iter++ {
				if bench.hits {
					iter = 0
				}

				for k := range lookups {
					lookups[k] = segment.Lookup{Segment: fmt.Sprintf("s%d", k), ID: fmt.Sprintf("u%d-%d", iter, k)}
				}

				//nolint:errcheck // benchmark measures steady-state call
				_ = view.Contains(context.Background(), lookups)
			}
		})
	}
}

// The span of a batch whose lookup hit its bound has the status Error with the description "timeout" and the result
// "timeout". The span of the request that holds it keeps its status: a degraded answer is still a 200.
func TestView_Fetch_SpanOfATimedOutLookup(t *testing.T) {
	t.Parallel()

	tests := []struct {
		storeErr        error
		name            string
		wantResult      string
		wantDescription string
		wantStatus      codes.Code
		stall           bool
	}{
		{
			name:            "the bound fired",
			stall:           true,
			wantResult:      resultTimeout,
			wantStatus:      codes.Error,
			wantDescription: resultTimeout,
		},
		{
			name:            "the store gave up at its own deadline",
			storeErr:        fmt.Errorf("read tcp: %w", os.ErrDeadlineExceeded),
			wantResult:      resultTimeout,
			wantStatus:      codes.Error,
			wantDescription: resultTimeout,
		},
		{
			name:            "another failure of the store",
			storeErr:        errStoreRefused,
			wantResult:      "failed",
			wantStatus:      codes.Error,
			wantDescription: "segment lookups failed",
		},
		{name: resultAnswered, wantResult: resultAnswered, wantStatus: codes.Unset},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				recorder := tracetest.NewSpanRecorder()
				provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
				stores := newStores(1, time.Millisecond)
				stores["c0"].stall = tt.stall
				stores["c0"].fail = tt.storeErr

				t.Cleanup(func() { close(stores["c0"].release) })

				table := segmentruntime.StoreTable{"c0": {Kind: kindRedis, Capabilities: bothStore()}}
				env := &segmentruntime.Env{
					Binder: &multiBinder{stores: stores, bound: 10 * time.Millisecond}, Traced: true,
					Tracing: tracing.Providers{TracerProvider: provider},
				}
				builder := flagruntime.NewBuilder(
					newService(t),
					flagruntime.BuilderOptions{SegmentStores: table, Segments: env},
				)
				built, err := builder.Build(
					t.Context(), viewContent(t, segHeader+"  - name: s0\n    connection: c0\n    mode: lookup\n"),
				)
				require.NoError(t, err)

				builder.Commit(built)

				view := built.Runtime.FlagSets["a"].Segments.View

				ctx, request := provider.Tracer("test").Start(t.Context(), "request")
				lookups := []segment.Lookup{{Segment: "s0", ID: "x"}}
				//nolint:errcheck // test checks error path or returned state directly
				_ = view.Fetch(ctx, lookups)

				request.End()

				ended := recorder.Ended()
				require.Len(t, ended, 2)

				lookup, parent := ended[0], ended[1]

				assert.Equal(t, "segmentLookups", lookup.Name())
				assert.Equal(t, tt.wantStatus, lookup.Status().Code)
				assert.Equal(t, tt.wantDescription, lookup.Status().Description)
				assert.Contains(t, lookup.Attributes(), attribute.String("semaphore.segment.result", tt.wantResult))
				assert.Equal(t, parent.SpanContext().SpanID(), lookup.Parent().SpanID(), "a child of the request")
				assert.Equal(t, codes.Unset, parent.Status().Code, "the request span is not marked")
			})
		})
	}
}

// Only a connection whose lookups the cache cannot answer costs a round trip and a wait: a warm connection is answered
// from the cache beside a cold one, and a second evaluation of the same ids calls no store at all. Two segments objects
// on one connection are two groups, each with its own round trip, as before.
func TestViewContains_WarmConnectionsCostNoRoundTrip(t *testing.T) {
	t.Parallel()

	const delay = 3 * time.Millisecond

	tests := []struct {
		name       string
		wantTrips  map[string]int64
		build      func(testing.TB, int, segmentruntime.Binder) *segmentruntime.View
		ask        []segment.Lookup
		warm       []segment.Lookup
		wantWaited time.Duration
	}{
		{
			name: "both connections warm", build: multiView,
			warm:       []segment.Lookup{{Segment: "s0", ID: "a"}, {Segment: "s2", ID: "b"}},
			ask:        []segment.Lookup{{Segment: "s0", ID: "a"}, {Segment: "s2", ID: "b"}},
			wantTrips:  map[string]int64{},
			wantWaited: 0,
		},
		{
			name: "one connection warm, the other cold", build: multiView,
			warm:       []segment.Lookup{{Segment: "s0", ID: "a"}},
			ask:        []segment.Lookup{{Segment: "s0", ID: "a"}, {Segment: "s2", ID: "b"}},
			wantTrips:  map[string]int64{"c1": 1},
			wantWaited: delay,
		},
		{
			name: "two groups on one connection, both cold", build: objectsView,
			ask:        []segment.Lookup{{Segment: "s0", ID: "a"}, {Segment: "s1", ID: "b"}},
			wantTrips:  map[string]int64{"c0": 2},
			wantWaited: delay,
		},
		{
			name: "two groups on one connection, one warm", build: objectsView,
			warm:       []segment.Lookup{{Segment: "s0", ID: "a"}},
			ask:        []segment.Lookup{{Segment: "s0", ID: "a"}, {Segment: "s1", ID: "b"}},
			wantTrips:  map[string]int64{"c0": 1},
			wantWaited: delay,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				stores := newStores(2, delay)
				view := tt.build(t, 2, &multiBinder{stores: stores, bound: time.Second})

				if len(tt.warm) > 0 {
					require.NoError(t, view.Contains(t.Context(), slicesClone(tt.warm)))
				}

				before := tripsOf(stores)
				lookups := slicesClone(tt.ask)

				started := time.Now()
				err := view.Contains(t.Context(), lookups)

				require.NoError(t, err)
				assert.Equal(t, tt.wantWaited, time.Since(started))
				assert.Equal(t, tt.wantTrips, tripsSince(stores, before))
				assert.Equal(t, wantStates(lookups), statesOf(lookups))
			})
		})
	}
}

func slicesClone(in []segment.Lookup) []segment.Lookup { return append([]segment.Lookup(nil), in...) }
