package tracing_test

import (
	"bytes"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

func TestProviders_Background(t *testing.T) {
	t.Parallel()

	t.Run("off returns the context and a span that records nothing", func(t *testing.T) {
		t.Parallel()

		ctx := trace.ContextWithSpan(t.Context(), tracenoop.Span{})

		got, span := tracing.Providers{}.Background(ctx, tracing.ComponentExporter, "flush")

		assert.Equal(t, ctx, got)
		assert.False(t, span.IsRecording())

		span.End()
	})

	t.Run("on starts a root span, whatever the context carries", func(t *testing.T) {
		t.Parallel()

		providers, sink, _ := newProviders(t)

		reqCtx, request := providers.Start(t.Context(), "test", "request", trace.SpanKindServer)
		link := trace.Link{SpanContext: request.SpanContext()}

		ctx, span := providers.Background(reqCtx, tracing.ComponentFlagSource, "poll",
			trace.WithLinks(link), trace.WithAttributes(attribute.String("semaphore.extra", "x")))
		_, child := providers.Start(ctx, "test", "call", trace.SpanKindClient)

		child.End()
		span.End()
		request.End()

		ended := sink.Ended()
		require.Len(t, ended, 3)

		child0, root := ended[0], ended[1]
		assert.Equal(t, "flagsource poll", root.Name())
		assert.Equal(t, trace.SpanKindInternal, root.SpanKind())
		assert.False(t, root.Parent().IsValid())
		assert.NotEqual(t, request.SpanContext().TraceID(), root.SpanContext().TraceID())
		assert.Equal(t, []attribute.KeyValue{
			attribute.String(tracing.AttrWork, tracing.WorkBackground),
			attribute.String(tracing.AttrComponent, tracing.ComponentFlagSource),
			attribute.String("semaphore.extra", "x"),
		}, root.Attributes())
		require.Len(t, root.Links(), 1)
		assert.Equal(t, request.SpanContext().SpanID(), root.Links()[0].SpanContext.SpanID())
		assert.Equal(t, root.SpanContext().SpanID(), child0.Parent().SpanID(), "the call is a child of the pass")
	})
}

func TestRequestSpanOptions(t *testing.T) {
	t.Parallel()

	providers, sink, _ := newProviders(t)

	_, span := providers.TracerProvider.Tracer("test").Start(t.Context(), "GET /x", tracing.RequestSpanOptions()...)
	span.End()

	ended := sink.Ended()
	require.Len(t, ended, 1)
	assert.Equal(
		t,
		[]attribute.KeyValue{attribute.String(tracing.AttrWork, tracing.WorkRequest)},
		ended[0].Attributes(),
	)
}

func TestLoggerOf(t *testing.T) {
	t.Parallel()

	t.Run("a context with a span adds its ids", func(t *testing.T) {
		t.Parallel()

		providers, _, _ := newProviders(t)

		ctx, span := providers.Background(t.Context(), tracing.ComponentExporter, "flush")

		var buf bytes.Buffer

		tracing.LoggerOf(ctx, slog.New(slog.NewTextHandler(&buf, nil))).InfoContext(ctx, "x")

		assert.Contains(t, buf.String(), "trace_id="+span.SpanContext().TraceID().String())
		assert.Contains(t, buf.String(), "span_id="+span.SpanContext().SpanID().String())
	})

	t.Run("a context without a span gives the logger back", func(t *testing.T) {
		t.Parallel()

		logger := slog.New(slog.DiscardHandler)

		assert.Same(t, logger, tracing.LoggerOf(t.Context(), logger))
	})
}
