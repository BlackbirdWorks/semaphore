package tracing_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

func TestProviders_Background(t *testing.T) {
	t.Parallel()

	t.Run("off returns the context and a span that records nothing", func(t *testing.T) {
		t.Parallel()

		ctx := trace.ContextWithSpan(t.Context(), noop.Span{})

		spanName, spanOpts := tracing.Background(tracing.ComponentExporter, "flush")
		got, span := tracing.Providers{}.Tracer().Start(ctx, spanName, spanOpts...)

		assert.Equal(t, trace.SpanContextFromContext(ctx), trace.SpanContextFromContext(got))
		assert.False(t, span.IsRecording())

		span.End()
	})

	t.Run("on starts a root span, whatever the context carries", func(t *testing.T) {
		t.Parallel()

		providers, sink, _ := newProviders(t)

		reqCtx, request := providers.Tracer().Start(t.Context(), "request", trace.WithSpanKind(trace.SpanKindServer))
		link := trace.Link{SpanContext: request.SpanContext()}

		spanName, spanOpts := tracing.Background(
			tracing.ComponentFlagSource,
			"poll",
			trace.WithLinks(link),
			trace.WithAttributes(attribute.String("semaphore.extra", "x")),
		)
		ctx, span := providers.Tracer().Start(reqCtx, spanName, spanOpts...)
		_, child := providers.Tracer().Start(ctx, "call", trace.WithSpanKind(trace.SpanKindClient))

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

func TestCutByShutdown(t *testing.T) {
	t.Parallel()

	tests := []struct {
		end   func() context.Context
		name  string
		isCut bool
	}{
		{name: "a live context", end: context.Background},
		{name: "cancelled", end: func() context.Context {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()

			return ctx
		}, isCut: true},
		{name: "cancelled with a cause", end: func() context.Context {
			ctx, cancel := context.WithCancelCause(context.Background())
			cancel(fmt.Errorf("stop: %w", context.Canceled))

			return ctx
		}, isCut: true},
		{name: "cancelled with a deadline as the cause", end: func() context.Context {
			ctx, cancel := context.WithCancelCause(context.Background())
			cancel(fmt.Errorf("flush deadline: %w", context.DeadlineExceeded))

			return ctx
		}},
		{name: "its own deadline passed", end: func() context.Context {
			ctx, cancel := context.WithDeadline(context.Background(), time.Unix(1, 0))
			t.Cleanup(cancel)

			return ctx
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.isCut, tracing.CutByShutdown(tt.end()))
		})
	}
}
