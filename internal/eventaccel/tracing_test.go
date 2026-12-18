package eventaccel_test

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/eventaccel"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// tracedQueue makes the requests of the scripted queue client spans of the context they get.
type tracedQueue struct {
	*scriptedQueue

	tracer trace.Tracer
}

func (q *tracedQueue) Receive(ctx context.Context) ([]eventaccel.Message, error) {
	_, span := q.tracer.Start(ctx, "queue.receive", trace.WithSpanKind(trace.SpanKindClient))
	defer span.End()

	return q.scriptedQueue.Receive(ctx)
}

func (q *tracedQueue) Delete(ctx context.Context, messages []eventaccel.Message) error {
	_, span := q.tracer.Start(ctx, "queue.delete", trace.WithSpanKind(trace.SpanKindClient))
	defer span.End()

	return q.scriptedQueue.Delete(ctx, messages)
}

// tracingWait is the wait of the accelerator: the window of 10 seconds ends when the test says so. Any other wait is
// the backoff after a failed receive: it ends at once, says whether the span of the turn had ended before it, and
// tells the test that it was reached (a context that ends first makes the loop stop before any backoff).
func tracingWait(
	window <-chan struct{}, sink *tracetest.SpanRecorder, endedWait *atomic.Bool, backedOff chan<- struct{},
) func(context.Context, time.Duration) error {
	return func(ctx context.Context, d time.Duration) error {
		if d != 10*time.Second {
			endedWait.Store(len(batchSpans(sink)) > 0)

			select {
			case backedOff <- struct{}{}:
			default:
			}

			return nil
		}

		select {
		case <-window:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func TestAccelerator_Run_Tracing(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		wantMessages string
		steps        []step
		wantBatch    bool
		wantFailed   bool
	}{
		{
			name:         "a turn with messages is a root span, the parent of the receive and of the delete request",
			steps:        []step{{messages: []string{s3Event("ObjectCreated:Put", key, etagABC)}}},
			wantMessages: "1", wantBatch: true,
		},
		{
			name:       "a receive that failed still has its root span, with the error status",
			steps:      []step{{err: errQueueDown}},
			wantFailed: true,
		},
		{name: "an empty long poll has its root span, the parent of the receive", steps: []step{{}}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sink := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

			t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

			queue := &tracedQueue{
				scriptedQueue: &scriptedQueue{
					steps: tt.steps, drained: make(chan struct{}), begun: make(chan struct{}),
				},
				tracer: provider.Tracer("test"),
			}

			poller := &recordingPoller{got: make(chan string, 4), answer: true}
			window := make(chan struct{})
			backedOff := make(chan struct{}, 1)

			var (
				logged    syncBuffer
				endedWait atomic.Bool
			)

			service, err := slogkit.New("json", "debug", slogkit.WithWriter(&logged))
			require.NoError(t, err)

			acc, err := eventaccel.New(&eventaccel.Config{
				Queue:   queue,
				Poller:  poller,
				Watches: []eventaccel.Watch{{Bucket: bucket, Prefix: key}},
				Wait:    tracingWait(window, sink, &endedWait, backedOff),
				Jitter:  func() float64 { return 0.5 },
				Tracing: tracing.New(provider, nil, nil),
				Logger:  service.Slog,
			})
			require.NoError(t, err)

			// the loop runs in a context that carries the span of a request: its turns are still roots
			providers := tracing.New(provider, nil, nil)
			requestCtx, request := providers.Tracer().
				Start(t.Context(), "request", trace.WithSpanKind(trace.SpanKindServer))
			ctx, cancel := context.WithCancel(requestCtx)
			done := make(chan error, 1)

			go func() { done <- acc.Run(ctx) }()

			<-queue.drained

			if tt.wantFailed {
				// cancelled before the backoff, the receive error is a shutdown: no error status, no wait
				<-backedOff
			}

			cancel()
			require.NoError(t, <-done)

			request.End()

			batches := batchSpans(sink)

			for _, turn := range batches {
				assert.NotEqual(t, request.SpanContext().TraceID(), turn.SpanContext().TraceID())
			}

			if tt.wantFailed {
				assert.True(t, endedWait.Load(), "the span of a failed receive ends before the backoff wait")
				assert.Equal(t, codes.Error, batches[0].Status().Code)
				assert.Equal(t, "receive failed", batches[0].Status().Description)
				assertLineOfTurn(t, logged.String(), batches[0])
			}

			if !tt.wantBatch {
				require.NotEmpty(t, batches, "every turn has a root span, the parent of its receive request")

				for _, turn := range batches {
					assert.False(t, turn.Parent().IsValid())
					assert.Zero(t, deleteChildren(sink, turn))
					assert.Empty(t, attributeOf(turn, "semaphore.eventaccel.messages"))
					assert.Equal(t, 1, receiveChildren(sink, turn), "the receive request is a child of the turn")
				}

				return
			}

			// the turns after the batch (the one that finds the queue empty) have no messages
			batches = slices.DeleteFunc(batches, func(turn sdktrace.ReadOnlySpan) bool {
				return attributeOf(turn, "semaphore.eventaccel.messages") == ""
			})

			require.Len(t, batches, 1)
			assert.Equal(t, trace.SpanKindInternal, batches[0].SpanKind())
			assert.Equal(t, codes.Unset, batches[0].Status().Code)
			assert.False(t, batches[0].Parent().IsValid())
			assert.Equal(t, tt.wantMessages, attributeOf(batches[0], "semaphore.eventaccel.messages"))
			assert.Equal(t, 1, deleteChildren(sink, batches[0]), "the delete request is a child of the batch")
			assert.Equal(t, 1, receiveChildren(sink, batches[0]), "the receive request is a child of the turn")
			assert.Equal(t, tracing.WorkBackground, attributeOf(batches[0], tracing.AttrWork))
			assert.Equal(t, tracing.ComponentEventQueue, attributeOf(batches[0], tracing.AttrComponent))
		})
	}
}

// batchSpans are the spans of the relay for a batch of messages.
func batchSpans(sink *tracetest.SpanRecorder) []sdktrace.ReadOnlySpan {
	var out []sdktrace.ReadOnlySpan

	for _, span := range sink.Ended() {
		if span.Name() == "eventqueue receive" {
			out = append(out, span)
		}
	}

	return out
}

func attributeOf(span sdktrace.ReadOnlySpan, key string) string {
	for _, kv := range span.Attributes() {
		if string(kv.Key) == key {
			return kv.Value.String()
		}
	}

	return ""
}

func deleteChildren(sink *tracetest.SpanRecorder, parent sdktrace.ReadOnlySpan) int {
	return childrenNamed(sink, parent, "queue.delete")
}

func receiveChildren(sink *tracetest.SpanRecorder, parent sdktrace.ReadOnlySpan) int {
	return childrenNamed(sink, parent, "queue.receive")
}

func childrenNamed(sink *tracetest.SpanRecorder, parent sdktrace.ReadOnlySpan, name string) int {
	count := 0

	for _, span := range sink.Ended() {
		if span.Name() == name && span.Parent().SpanID() == parent.SpanContext().SpanID() {
			count++
		}
	}

	return count
}

// assertLineOfTurn checks that a line of the log has the component of the queue and the IDs of the span of the turn.
func assertLineOfTurn(t *testing.T, logs string, turn sdktrace.ReadOnlySpan) {
	t.Helper()

	for line := range strings.SplitSeq(strings.TrimSpace(logs), "\n") {
		var fields map[string]any

		require.NoError(t, jsonv2.Unmarshal([]byte(line), &fields, jsonkit.Lenient()), line)

		if fields["component"] == "eventqueue" &&
			fields["trace_id"] == turn.SpanContext().TraceID().String() &&
			fields["span_id"] == turn.SpanContext().SpanID().String() {
			assert.Equal(t, 1, strings.Count(line, `"trace_id"`), line)

			return
		}
	}

	assert.Fail(t, "no line has the component and the IDs of the turn", logs)
}

// syncBuffer is a buffer that the logger of the accelerator and the test share.
type syncBuffer struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	n, _ := b.buf.Write(p)

	return n, nil
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.String()
}
