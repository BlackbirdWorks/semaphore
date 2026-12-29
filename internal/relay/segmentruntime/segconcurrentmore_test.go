package segmentruntime_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime/pprof"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

var errConnectionDown = errors.New("the connection is down")

// failStore is the client of one connection that answers every lookup from the data of the tests, or fails.
type failStore struct {
	segment.NoCapabilities

	fail bool
}

type failBinder struct{ stores map[string]*failStore }

// absentStore is the client of a connection whose store has no set for the segment: every lookup stays Unknown and
// is marked Absent, or the call fails.
type absentStore struct {
	segment.NoCapabilities

	fail bool
}

type absentBinder struct{ stores map[string]*absentStore }

// clientStore is a store client that starts a client span from the context it is given, and keeps a value of that
// context (the logger of the request stands for it).
type clientStore struct {
	segment.NoCapabilities

	tracer trace.Tracer
	seen   chan any
}

type loggerKey struct{}

type clientBinder struct{ stores map[string]*clientStore }

func (s *failStore) Contains(_ context.Context, lookups []segment.Lookup) error {
	if s.fail {
		return errConnectionDown
	}

	for i := range lookups {
		lookups[i].State = segment.NotMember
		if isMember(lookups[i].Segment, lookups[i].ID) {
			lookups[i].State = segment.Member
		}
	}

	return nil
}

func (b *failBinder) Bind(
	connection string, _ []segmentruntime.BoundDefinition,
) (*segmentruntime.Binding, error) {
	source := segmenttest.NewMemorySource(nil)

	return &segmentruntime.Binding{
		Provider: b.stores[connection], Versioner: source, Source: source,
	}, nil
}

// One of the connections of an evaluation fails (or both): the lookups of its segments, each group of them, stay
// Unknown and the error is reported, and the lookups of the other connections keep their answers. This is what the
// one-at-a-time path gave. What an Unknown lookup becomes (onError of the segment) is decided above the view, where the
// rule is evaluated (flagruntime segcatalog), so it is the same for both paths.
func TestViewContains_OneConnectionFailsTheOthersAnswer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		fails []string
	}{
		{name: "the first connection fails", fails: []string{"c0"}},
		{name: "the second connection fails", fails: []string{"c1"}},
		{name: "both fail", fails: []string{"c0", "c1"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// a and c are on c0 (c has its own missingKey, which does not make a call of its own), b is
			// on c1
			doc := segHeader +
				"  - name: a\n    connection: c0\n    mode: lookup\n    onError: member\n" +
				"  - name: c\n    connection: c0\n    mode: lookup\n    missingKey: unknown\n    onError: unknown\n" +
				"  - name: b\n    connection: c1\n    mode: lookup\n"
			stores := map[string]*failStore{"c0": {}, "c1": {}}

			for _, name := range tt.fails {
				stores[name].fail = true
			}

			table := segmentruntime.StoreTable{
				"c0": {Kind: kindRedis, Capabilities: bothStore()}, "c1": {Kind: kindRedis, Capabilities: bothStore()},
			}
			builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{
				SegmentStores: table, Segments: patient(&segmentruntime.Env{Binder: &failBinder{stores: stores}}),
			})
			built, err := builder.Build(t.Context(), viewContent(t, doc))
			require.NoError(t, err)

			builder.Commit(built)

			view := built.Runtime.FlagSets["a"].Segments.View
			lookups := []segment.Lookup{{Segment: "a", ID: "x"}, {Segment: "b", ID: "y"}, {Segment: "c", ID: "z"}}

			err = view.Contains(t.Context(), lookups)
			require.ErrorIs(t, err, errConnectionDown, "the failure of the connection is reported")

			want := wantStates(lookups)
			for i, l := range lookups {
				if stores[map[string]string{"a": "c0", "c": "c0", "b": "c1"}[l.Segment]].fail {
					want[i] = segment.Unknown
				}
			}

			assert.Equal(t, want, statesOf(lookups))
		})
	}
}

func (s *absentStore) Contains(_ context.Context, lookups []segment.Lookup) error {
	if s.fail {
		return errConnectionDown
	}

	for i := range lookups {
		lookups[i].Absent = true
	}

	return nil
}

func (b *absentBinder) Bind(
	connection string, _ []segmentruntime.BoundDefinition,
) (*segmentruntime.Binding, error) {
	source := segmenttest.NewMemorySource(nil)

	return &segmentruntime.Binding{
		Provider: b.stores[connection], Versioner: source, Source: source,
	}, nil
}

// An absent key under missingKey: unknown on one connection keeps its Absent mark when the evaluation also asks a
// second connection (the batch path of the view), so it is not a store error; a failing second connection in the
// same evaluation is still an error and its lookup is not marked Absent.
func TestViewContains_AbsentSurvivesTheBatchOfTwoConnections(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		failSecond bool
	}{
		{name: "the second connection answers", failSecond: false},
		{name: "the second connection fails", failSecond: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc := segHeader +
				"  - name: a\n    connection: c0\n    mode: lookup\n    missingKey: unknown\n" +
				"  - name: b\n    connection: c1\n    mode: lookup\n    missingKey: unknown\n"
			stores := map[string]*absentStore{"c0": {}, "c1": {fail: tt.failSecond}}
			table := segmentruntime.StoreTable{
				"c0": {Kind: kindRedis, Capabilities: bothStore()}, "c1": {Kind: kindRedis, Capabilities: bothStore()},
			}
			builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{
				SegmentStores: table, Segments: patient(&segmentruntime.Env{Binder: &absentBinder{stores: stores}}),
			})
			built, err := builder.Build(t.Context(), viewContent(t, doc))
			require.NoError(t, err)

			builder.Commit(built)

			view := built.Runtime.FlagSets["a"].Segments.View
			lookups := []segment.Lookup{{Segment: "a", ID: "x"}, {Segment: "b", ID: "y"}}

			err = view.Contains(t.Context(), lookups)

			assert.Equal(t, segment.Unknown, lookups[0].State)
			assert.True(t, lookups[0].Absent, "the absent key keeps its mark: a healthy answer, not a store error")
			assert.Equal(t, segment.Unknown, lookups[1].State)

			if tt.failSecond {
				require.ErrorIs(t, err, errConnectionDown)
				assert.False(t, lookups[1].Absent, "a failed call is never absent")

				return
			}

			require.NoError(t, err)
			assert.True(t, lookups[1].Absent)
		})
	}
}

func (s *clientStore) Contains(ctx context.Context, lookups []segment.Lookup) error {
	_, span := s.tracer.Start(ctx, "client")
	span.End()

	s.seen <- ctx.Value(loggerKey{})

	for i := range lookups {
		lookups[i].State = segment.Member
	}

	return nil
}

func (b *clientBinder) Bind(
	connection string, _ []segmentruntime.BoundDefinition,
) (*segmentruntime.Binding, error) {
	source := segmenttest.NewMemorySource(nil)

	return &segmentruntime.Binding{
		Provider: b.stores[connection], Versioner: source, Source: source,
	}, nil
}

// The call of every connection of one evaluation, the ones on goroutines of their own too, runs under the span of the
// lookups of the request and sees the values of the request context.
func TestView_Fetch_EveryConnectionKeepsTheSpanAndTheContext(t *testing.T) {
	t.Parallel()

	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	stores := map[string]*clientStore{}

	for _, name := range []string{"c0", "c1", "c2"} {
		stores[name] = &clientStore{tracer: provider.Tracer(name), seen: make(chan any, 1)}
	}

	env := &segmentruntime.Env{
		Binder: &clientBinder{stores: stores}, Traced: true, Tracing: tracing.Providers{TracerProvider: provider},
	}
	view := multiViewEnv(t, 3, patient(env))

	ctx, request := provider.Tracer("test").Start(
		context.WithValue(t.Context(), loggerKey{}, "request logger"), "request",
	)
	lookups := []segment.Lookup{
		{Segment: "s0", ID: "x"}, {Segment: "s2", ID: "y"}, {Segment: "s4", ID: "z"},
	}

	require.NoError(t, view.Fetch(ctx, lookups))
	request.End()

	var lookupsSpan sdktrace.ReadOnlySpan

	clients := map[string]sdktrace.ReadOnlySpan{}

	for _, span := range recorder.Ended() {
		switch span.Name() {
		case "segmentLookups":
			lookupsSpan = span
		case "client":
			clients[span.InstrumentationScope().Name] = span
		}
	}

	require.NotNil(t, lookupsSpan)
	require.Len(t, clients, 3, "a client span for each connection")

	for name, span := range clients {
		assert.Equal(
			t, lookupsSpan.SpanContext().SpanID(), span.Parent().SpanID(), "%s: a child of the lookups span", name,
		)
		assert.Equal(t, lookupsSpan.SpanContext().TraceID(), span.SpanContext().TraceID(), name)
		assert.Equal(t, "request logger", <-stores[name].seen, "%s: the values of the request context", name)
	}
}

// goroutinesLabeled counts the goroutines that carry the label: those that started under [pprof.Do] inherit it.
func goroutinesLabeled(label string) int {
	var buf bytes.Buffer

	//nolint:errcheck // in-memory buffer write never fails
	_ = pprof.Lookup("goroutine").WriteTo(&buf, 1)

	count, current := 0, 0

	for line := range strings.SplitSeq(buf.String(), "\n") {
		if n, _, ok := strings.Cut(line, " @ "); ok {
			//nolint:errcheck // test helper parses controlled fixture input
			_, _ = fmt.Sscanf(n, "%d", &current)

			continue
		}

		if strings.HasPrefix(line, "# labels:") && strings.Contains(line, label) {
			count += current
		}
	}

	return count
}

// A request that ends while the calls of its connections wait leaves no goroutine of its own behind: when the lookups
// return, only the shared call of each store is left (it ends at its bound, as before the change), and after the bound
// no goroutine is left at all.
func TestViewContains_NoGoroutineAfterACancelMidWait(t *testing.T) {
	t.Parallel()

	const (
		conns = 3
		bound = 10 * time.Millisecond
	)

	synctest.Test(t, func(t *testing.T) {
		stores := newStores(conns, 0)
		for _, store := range stores {
			store.stall = true
		}

		view := multiView(t, conns, &multiBinder{stores: stores, bound: bound})
		ctx, cancel := context.WithCancel(t.Context())

		time.AfterFunc(time.Millisecond, cancel)

		lookups := []segment.Lookup{
			{Segment: "s0", ID: "x"}, {Segment: "s2", ID: "y"}, {Segment: "s4", ID: "z"},
		}

		var err error

		pprof.Do(ctx, pprof.Labels("leakcheck", "midwait"), func(ctx context.Context) {
			err = view.Contains(ctx, lookups)
		})

		require.Error(t, err)
		assert.Equal(t, []segment.State{segment.Unknown, segment.Unknown, segment.Unknown}, statesOf(lookups))

		// a waiter that told its end may not have exited yet: wait until every goroutine left is blocked
		synctest.Wait()
		assert.LessOrEqual(t, goroutinesLabeled(`"leakcheck":"midwait"`), conns, "no waiter is left, only the calls")

		time.Sleep(2 * bound)
		synctest.Wait()

		assert.Zero(t, goroutinesLabeled(`"leakcheck":"midwait"`), "goroutines left after the bound")
	})
}
