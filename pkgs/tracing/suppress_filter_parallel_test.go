package tracing_test

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// nopProcessor is a span processor that does nothing, so that a benchmark measures the filter and not the exporter.
type nopProcessor struct{}

func (nopProcessor) OnStart(context.Context, sdktrace.ReadWriteSpan) {}
func (nopProcessor) OnEnd(sdktrace.ReadOnlySpan)                     {}
func (nopProcessor) Shutdown(context.Context) error                  { return nil }
func (nopProcessor) ForceFlush(context.Context) error                { return nil }

// BenchmarkSuppressFilterParallel starts and ends spans from every CPU, as the request goroutines of the relay do, with
// nothing suppressed (the case of a relay without skipPaths) and with one suppressed span in flight all the time.
func BenchmarkSuppressFilterParallel(b *testing.B) {
	for _, held := range []bool{false, true} {
		name := "none suppressed"
		if held {
			name = "one suppressed in flight"
		}

		b.Run(name, func(b *testing.B) {
			filter := tracing.NewSuppressFilter(nopProcessor{})
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(filter))
			tracer := provider.Tracer("bench")

			if held {
				_, hold := tracer.Start(tracing.Suppress(b.Context()), "held")
				defer hold.End()
			}

			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					_, span := tracer.Start(b.Context(), "s")
					span.End()
				}
			})
		})
	}
}

// plainSpans is the name prefix of the spans that the filter must export.
const plainSpans = "plain"

// runTraces starts rounds traces of three spans each, every second one below a suppressed context, and names the spans
// after the kind of the trace.
func runTraces(ctx context.Context, tracer trace.Tracer, worker, rounds int) {
	for round := range rounds {
		id := strconv.Itoa(worker) + "-" + strconv.Itoa(round)
		base := ctx
		prefix := plainSpans

		if round%2 == 1 {
			base, prefix = tracing.Suppress(base), "suppressed"
		}

		rootCtx, root := tracer.Start(base, prefix+"-root-"+id)
		childCtx, child := tracer.Start(rootCtx, prefix+"-child-"+id)
		_, leaf := tracer.Start(childCtx, prefix+"-leaf-"+id)

		leaf.End()
		child.End()
		root.End()
	}
}

// TestSuppressFilter_ConcurrentSuppression runs traces that are suppressed and traces that are not from many
// goroutines at once, while a suppressed span stays in flight for part of the run, and checks that exactly the spans
// of the plain traces are exported: the filter decides the same as with one lock around everything.
func TestSuppressFilter_ConcurrentSuppression(t *testing.T) {
	t.Parallel()

	const (
		workers = 16
		rounds  = 200
	)

	tests := []struct {
		name string
		held bool // a suppressed span is in flight during the whole run
	}{
		{name: "nothing else in flight"},
		{name: "a suppressed span in flight", held: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			exp := tracetest.NewInMemoryExporter()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(
				tracing.NewSuppressFilter(sdktrace.NewSimpleSpanProcessor(exp))))
			tracer := provider.Tracer("test")

			var hold trace.Span
			if tt.held {
				_, hold = tracer.Start(tracing.Suppress(t.Context()), "held")
			}

			var wg sync.WaitGroup

			for worker := range workers {
				wg.Go(func() { runTraces(t.Context(), tracer, worker, rounds) })
			}

			wg.Wait()

			if hold != nil {
				hold.End()
			}

			spans := exp.GetSpans()
			require.Len(t, spans, workers*rounds/2*3, "three spans of every plain trace")

			for _, span := range spans {
				assert.True(t, strings.HasPrefix(span.Name, plainSpans+"-"), "exported %q", span.Name)
			}
		})
	}
}

// TestSuppressFilter_SeenByLaterSpans pins the guarantee: a span that is started after OnStart of a suppressed span
// has returned, on any goroutine, is suppressed when its parent is that span, and a span whose parent has ended is
// not, as with the lock around the whole set.
func TestSuppressFilter_SeenByLaterSpans(t *testing.T) {
	t.Parallel()

	const rounds = 500

	exp := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(
		tracing.NewSuppressFilter(sdktrace.NewSimpleSpanProcessor(exp))))
	tracer := provider.Tracer("test")

	var wg sync.WaitGroup

	for worker := range 8 {
		wg.Go(func() {
			for round := range rounds {
				_, root := tracer.Start(tracing.Suppress(t.Context()), "suppressed")
				parent := trace.ContextWithSpan(context.Background(), root)

				started := make(chan struct{})

				go func() {
					defer close(started)

					_, child := tracer.Start(parent, "later-"+strconv.Itoa(worker)+"-"+strconv.Itoa(round))
					child.End()
				}()

				<-started
				root.End()

				// the parent has ended: its id is no longer held, a span below it is a plain one
				_, after := tracer.Start(parent, "after-"+strconv.Itoa(worker)+"-"+strconv.Itoa(round))
				after.End()
			}
		})
	}

	wg.Wait()

	spans := exp.GetSpans()
	require.Len(t, spans, 8*rounds, "only the spans started after the parent ended are exported")

	for _, span := range spans {
		assert.True(t, strings.HasPrefix(span.Name, "after-"), "exported %q", span.Name)
	}
}

// captureProcessor keeps the spans a provider hands to its processors, so a test can drive a filter by hand.
type captureProcessor struct {
	started []sdktrace.ReadWriteSpan
}

func (c *captureProcessor) OnStart(_ context.Context, s sdktrace.ReadWriteSpan) {
	c.started = append(c.started, s)
}
func (*captureProcessor) OnEnd(sdktrace.ReadOnlySpan)      {}
func (*captureProcessor) Shutdown(context.Context) error   { return nil }
func (*captureProcessor) ForceFlush(context.Context) error { return nil }

// A span id that is noted twice (the SDK never does it) is one entry: the filter drops it once and, once it has
// ended, behaves as with nothing in flight.
func TestSuppressFilter_SameSpanNotedTwice(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		ends int
	}{
		{name: "ended once", ends: 1},
		{name: "ended twice", ends: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			capture := &captureProcessor{}
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(capture))
			tracer := provider.Tracer("test")

			_, held := tracer.Start(t.Context(), "held")
			_, plain := tracer.Start(t.Context(), plainSpans)
			require.Len(t, capture.started, 2)

			exp := tracetest.NewInMemoryExporter()
			filter := tracing.NewSuppressFilter(sdktrace.NewSimpleSpanProcessor(exp))
			marked := tracing.Suppress(t.Context())

			filter.OnStart(marked, capture.started[0])
			filter.OnStart(marked, capture.started[0])

			for range tt.ends {
				held.End()
				filter.OnEnd(capture.started[0])
			}

			plain.End()
			filter.OnStart(t.Context(), capture.started[1])
			filter.OnEnd(capture.started[1])

			spans := exp.GetSpans()

			names := make([]string, 0, len(spans))
			for _, s := range spans {
				names = append(names, s.Name)
			}

			// the held span is dropped by its first end; a second end of it is not held any more and is exported
			want := []string{plainSpans}
			if tt.ends == 2 {
				want = []string{"held", plainSpans}
			}

			assert.Equal(t, want, names)
		})
	}
}
