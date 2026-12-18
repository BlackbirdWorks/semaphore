package tracing_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// filterProvider builds a provider the way the relay does (the filter in front of the exporting processor) with the
// span limits given, as the SDK takes them from OTEL_SPAN_ATTRIBUTE_COUNT_LIMIT.
func filterProvider(attributeLimit int) (*sdktrace.TracerProvider, *tracetest.InMemoryExporter) {
	exp := tracetest.NewInMemoryExporter()

	var limits []sdktrace.TracerProviderOption
	if attributeLimit >= 0 {
		limits = append(limits, sdktrace.WithRawSpanLimits(sdktrace.SpanLimits{
			AttributeCountLimit:         attributeLimit,
			EventCountLimit:             -1,
			LinkCountLimit:              -1,
			AttributePerEventCountLimit: -1,
			AttributePerLinkCountLimit:  -1,
			AttributeValueLengthLimit:   -1,
		}))
	}

	opts := append([]sdktrace.TracerProviderOption{
		sdktrace.WithSpanProcessor(tracing.NewSuppressFilter(sdktrace.NewSimpleSpanProcessor(exp))),
	}, limits...)

	return sdktrace.NewTracerProvider(opts...), exp
}

func TestSuppressFilter_DropsWhatTheSDKLimitsDoNotAllow(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		limit int // -1: the default of the SDK
	}{
		{name: "default limit", limit: -1},
		{name: "one attribute", limit: 1},
		{name: "no attribute", limit: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			provider, exp := filterProvider(tt.limit)
			tracer := provider.Tracer("test")

			// a span below a suppressed context is not exported
			ctx, root := tracer.Start(tracing.Suppress(t.Context()), "suppressed")

			// a span that has only the suppressed span in its context (no mark) is not exported either
			_, grandchild := tracer.Start(trace.ContextWithSpan(context.Background(), root), "grandchild")
			grandchild.End()

			// nor a child started below the context the suppressed span returned
			_, child := tracer.Start(ctx, "child")
			child.End()

			root.End()

			assert.Empty(t, exp.GetSpans(), "nothing of a skipped request is exported")

			// a plain span is exported, with its own attributes and no marker of the filter
			_, plain := tracer.Start(t.Context(), "plain", trace.WithAttributes(attribute.String("k", "v")))
			plain.End()

			spans := exp.GetSpans()
			require.Len(t, spans, 1)

			if tt.limit == 0 {
				assert.Empty(t, spans[0].Attributes)

				return
			}

			assert.Equal(t, []attribute.KeyValue{attribute.String("k", "v")}, spans[0].Attributes)
		})
	}
}

func BenchmarkSuppressFilter(b *testing.B) {
	for _, suppress := range []bool{false, true} {
		name := "plain"
		if suppress {
			name = "suppressed"
		}

		b.Run(name, func(b *testing.B) {
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(
				tracing.NewSuppressFilter(sdktrace.NewSimpleSpanProcessor(tracetest.NewInMemoryExporter())),
			))
			tracer := provider.Tracer("bench")
			ctx := b.Context()

			if suppress {
				ctx = tracing.Suppress(ctx)
			}

			b.ReportAllocs()

			for b.Loop() {
				_, span := tracer.Start(ctx, "s")
				span.End()
			}
		})
	}
}
