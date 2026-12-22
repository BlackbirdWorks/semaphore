package kafkaexporter_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/kafkaexporter"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// cutLatency is the time that the broker takes to answer in the rows where the context cuts the send.
const cutLatency = 100 * time.Millisecond

// headerRecorder is a producer interceptor that keeps the headers of the messages the producer sends.
type headerRecorder struct {
	headers [][]sarama.RecordHeader
	mu      sync.Mutex
}

// cutter is a producer interceptor that ends the context of the export, with a cause, once the producer has taken the
// last of the messages: the send is then cut while it waits for the broker, when the call into the producer has
// nothing left to hand over (a cut before that would race with the close of the producer).
type cutter struct {
	cancel context.CancelCauseFunc
	cause  error
	taken  atomic.Int32
	last   int32
}

func (r *headerRecorder) OnSend(msg *sarama.ProducerMessage) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.headers = append(r.headers, append([]sarama.RecordHeader(nil), msg.Headers...))
}

func (r *headerRecorder) sent() [][]sarama.RecordHeader {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([][]sarama.RecordHeader(nil), r.headers...)
}

func (c *cutter) OnSend(*sarama.ProducerMessage) {
	if c.taken.Add(1) == c.last {
		c.cancel(c.cause)
	}
}

// cutAfterTake returns the context of an export that the producer config cuts with cause once the producer has taken
// both messages; with no cause it returns ctx itself. The broker answers long after the cut: the cut, not the answer,
// ends the send.
func cutAfterTake(
	ctx context.Context, t *testing.T, mock *sarama.MockBroker, cfg *sarama.Config, cause error,
) context.Context {
	t.Helper()

	if cause == nil {
		return ctx
	}

	mock.SetLatency(cutLatency)

	cut, cancel := context.WithCancelCause(ctx)

	t.Cleanup(func() { cancel(nil) })

	cfg.Producer.Interceptors = append(cfg.Producer.Interceptors, &cutter{cancel: cancel, cause: cause, last: 2})

	return cut
}

func TestExporter_Export_Tracing(t *testing.T) {
	t.Parallel()

	tests := []struct {
		// ctxCause, when set, cancels the context of the export before it starts, with this cause (the way the flush
		// ends the context of its exporter)
		ctxCause         error
		name             string
		version          sarama.KafkaVersion
		produceErr       sarama.KError
		tracingOff       bool
		wantSpan         bool
		wantHeader       bool
		wantStatus       codes.Code
		wantExportFailed bool
	}{
		{name: "a send is a producer span with the trace context in the headers", version: sarama.V2_0_0_0,
			wantSpan: true, wantHeader: true, wantStatus: codes.Unset},
		{name: "tracing off adds no span and no header", version: sarama.V2_0_0_0, tracingOff: true},
		{name: "a failed send is an error status", version: sarama.V2_0_0_0, produceErr: sarama.ErrUnknown,
			wantSpan: true, wantHeader: true, wantStatus: codes.Error, wantExportFailed: true},
		{name: "a producer without record headers gets the span only", version: sarama.V0_10_2_1,
			wantSpan: true, wantStatus: codes.Unset},
		{name: "a send cut because the relay stops is no error of the send", version: sarama.V2_0_0_0,
			ctxCause: context.Canceled, wantSpan: true, wantStatus: codes.Unset, wantExportFailed: true},
		{name: "a send cut by the flush deadline is an error status", version: sarama.V2_0_0_0,
			ctxCause: fmt.Errorf("flush deadline: %w", context.DeadlineExceeded),
			wantSpan: true, wantStatus: codes.Error, wantExportFailed: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			spans := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
			providers := tracing.New(provider, nil, nil)

			if tt.tracingOff {
				providers = tracing.Providers{}
			}

			// the flush span of the relay is the parent of the send
			spanName, spanOpts := tracing.Background(tracing.ComponentExporter, "flush")
			flushCtx, flush := tracing.New(provider, nil, nil).
				Tracer().
				Start(context.Background(), spanName, spanOpts...)

			rec := &headerRecorder{}
			cfg := producerConfig(&recorder{})
			cfg.Version = tt.version
			cfg.Producer.Interceptors = append(cfg.Producer.Interceptors, rec)

			mock := broker(t, tt.produceErr)
			exportCtx := cutAfterTake(flushCtx, t, mock, cfg, tt.ctxCause)

			exp := &kafkaexporter.Exporter{Settings: kafkaexporter.Settings{
				Topic: mockTopic, Addresses: []string{mock.Addr()}, Config: cfg,
			}, Tracing: providers}

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = exp.Close() })

			err := exp.Export(exportCtx, []exporter.ExportableEvent{event("u1"), event("u2")})

			flush.End()

			if tt.wantExportFailed {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			produced := producerSpans(spans)

			if !tt.wantSpan {
				assert.Empty(t, produced, "tracing is off: no producer span")
				assert.Equal(t, [][]sarama.RecordHeader{nil, nil}, rec.sent(), "tracing is off: no header")

				return
			}

			require.Len(t, produced, 1)
			span := produced[0]

			assert.Equal(t, "send "+mockTopic, span.Name())
			assert.Equal(t, flush.SpanContext().SpanID(), span.Parent().SpanID(), "the parent is the flush span")
			assert.Equal(t, flush.SpanContext().TraceID(), span.SpanContext().TraceID())
			assert.Equal(t, tt.wantStatus, span.Status().Code)
			assert.ElementsMatch(t, []attribute.KeyValue{
				attribute.String("messaging.system", "kafka"),
				attribute.String("messaging.destination.name", mockTopic),
				attribute.String("messaging.operation.name", "send"),
				attribute.String("messaging.operation.type", "send"),
				attribute.Int("messaging.batch.message_count", 2),
			}, span.Attributes())

			if tt.ctxCause != nil {
				// the producer goroutine may not have reached the interceptor when the context cut the send
				return
			}

			wantHeaders := [][]sarama.RecordHeader{nil, nil}

			if tt.wantHeader {
				traceparent := fmt.Sprintf("00-%s-%s-01", span.SpanContext().TraceID(), span.SpanContext().SpanID())
				header := []sarama.RecordHeader{{Key: []byte("traceparent"), Value: []byte(traceparent)}}
				wantHeaders = [][]sarama.RecordHeader{header, header}
			}

			assert.Equal(t, wantHeaders, rec.sent())
		})
	}
}

// A message stays in the log for every consumer: the baggage of the context (request data) never goes into its headers,
// and a second export of the same events (the retry of a flush) adds no second trace context to them.
func TestExporter_Export_HeadersCarryTraceContextOnly(t *testing.T) {
	t.Parallel()

	provider := sdktrace.NewTracerProvider()
	member, err := baggage.NewMember("user", "alice")
	require.NoError(t, err)

	bag, err := baggage.New(member)
	require.NoError(t, err)

	ctx := baggage.ContextWithBaggage(context.Background(), bag)

	rec := &headerRecorder{}
	cfg := producerConfig(&recorder{})
	cfg.Producer.Interceptors = append(cfg.Producer.Interceptors, rec)

	exp := &kafkaexporter.Exporter{Settings: kafkaexporter.Settings{
		Topic: mockTopic, Addresses: []string{broker(t, 0).Addr()}, Config: cfg,
	}, Tracing: tracing.New(provider, nil, nil)}
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = exp.Close() })

	events := []exporter.ExportableEvent{event("u1")}

	require.NoError(t, exp.Export(ctx, events))
	require.NoError(t, exp.Export(ctx, events))

	sent := rec.sent()
	require.Len(t, sent, 2)

	for _, headers := range sent {
		require.Len(t, headers, 1, "one header per message: the trace context")
		assert.Equal(t, "traceparent", string(headers[0].Key))
	}
}

// event is a feature event of the user.
func event(user string) *exporter.FeatureEvent {
	return &exporter.FeatureEvent{
		Kind: "feature", ContextKind: "user", UserKey: user, CreationDate: 1, Key: "flag", Variation: "on", Value: true,
		Default: false, Version: "", Source: "", Metadata: nil,
	}
}

// producerSpans are the ended spans of kind producer.
func producerSpans(spans *tracetest.SpanRecorder) []sdktrace.ReadOnlySpan {
	var produced []sdktrace.ReadOnlySpan

	for _, span := range spans.Ended() {
		if span.SpanKind() == trace.SpanKindProducer {
			produced = append(produced, span)
		}
	}

	return produced
}
