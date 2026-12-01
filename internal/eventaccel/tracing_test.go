package eventaccel_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/eventaccel"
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

func TestAccelerator_Run_Tracing(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		wantMessages string
		steps        []step
		wantStatus   codes.Code
		wantDelete   bool
	}{
		{
			name:         "a receive that brought a message, and its delete, are children of the span of the turn",
			steps:        []step{{messages: []string{s3Event("ObjectCreated:Put", key, etagABC)}}},
			wantMessages: "1", wantDelete: true,
		},
		{
			name: "a receive that failed has the error status", steps: []step{{err: errQueueDown}},
			wantStatus: codes.Error,
		},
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

			acc, err := eventaccel.New(&eventaccel.Config{
				Queue:   queue,
				Poller:  poller,
				Watches: []eventaccel.Watch{{Bucket: bucket, Prefix: key}},
				Wait: func(ctx context.Context, d time.Duration) error {
					if d != 10*time.Second {
						return nil
					}

					select {
					case <-window:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				},
				Jitter:  func() float64 { return 0.5 },
				Tracing: tracing.New(provider, nil, nil),
			})
			require.NoError(t, err)

			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)

			go func() { done <- acc.Run(ctx) }()

			<-queue.drained

			// the turn that ended the script is over when the next receive begins: it is blocked on the context
			require.Eventually(t, func() bool { return firstTurn(sink) != nil }, 5*time.Second, time.Millisecond)

			cancel()
			require.NoError(t, <-done)

			turn := firstTurn(sink)
			require.NotNil(t, turn)
			assert.Equal(t, tt.wantStatus, turn.Status().Code)
			assert.Equal(t, trace.SpanKindInternal, turn.SpanKind())
			assert.False(t, turn.Parent().IsValid())
			assert.Equal(t, tt.wantMessages, attributeOf(turn, "semaphore.eventaccel.messages"))

			wantChildren := 1

			if tt.wantDelete {
				wantChildren = 2 // the receive and the delete
			}

			assert.Equal(
				t,
				wantChildren,
				queueChildren(sink, turn),
				"the requests to the queue are children of the turn",
			)
		})
	}
}

// firstTurn is the first turn of the loop that ended, nil when none did.
func firstTurn(sink *tracetest.SpanRecorder) sdktrace.ReadOnlySpan {
	for _, span := range sink.Ended() {
		if span.Name() == "eventaccel.receive" {
			return span
		}
	}

	return nil
}

func attributeOf(span sdktrace.ReadOnlySpan, key string) string {
	for _, kv := range span.Attributes() {
		if string(kv.Key) == key {
			return kv.Value.String()
		}
	}

	return ""
}

// queueChildren counts the requests to the queue that are children of the span.
func queueChildren(sink *tracetest.SpanRecorder, parent sdktrace.ReadOnlySpan) int {
	count := 0

	for _, span := range sink.Ended() {
		if (span.Name() == "queue.receive" || span.Name() == "queue.delete") &&
			span.Parent().SpanID() == parent.SpanContext().SpanID() {
			count++
		}
	}

	return count
}
