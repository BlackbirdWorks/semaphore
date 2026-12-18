package tracing_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// TestProviders_Tracer_Off_KeepsCallerSpan checks that the tracer of a tracing-off Providers never hands back, nor
// changes, a recording span of the caller.
func TestProviders_Tracer_Off_KeepsCallerSpan(t *testing.T) {
	t.Parallel()

	remote := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{1},
		SpanID:     trace.SpanID{2},
		TraceFlags: trace.FlagsSampled,
		Remote:     true,
	})

	tests := map[string]struct {
		input     func(parent context.Context) context.Context
		recording bool
	}{
		"context with a recording span": {
			input:     func(parent context.Context) context.Context { return parent },
			recording: true,
		},
		"context with a non-recording span": {
			input: func(context.Context) context.Context {
				return trace.ContextWithRemoteSpanContext(context.Background(), remote)
			},
		},
		"context with no span": {
			input: func(context.Context) context.Context { return context.Background() },
		},
	}

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			on, sink, _ := newProviders(t)
			parentCtx, parent := on.Tracer().Start(t.Context(), "parent")
			input := test.input(parentCtx)

			ctx, span := tracing.Providers{}.Tracer().Start(input, "work")
			span.SetAttributes(attribute.String("k", "v"))
			span.SetStatus(codes.Error, "failed")
			span.RecordError(errBoom)
			span.End()

			assert.Equal(t, trace.SpanFromContext(input), trace.SpanFromContext(ctx))
			assert.Equal(t, input, ctx)
			assert.False(t, span.IsRecording())

			started := sink.Started()
			require.Len(t, started, 1)
			assert.True(t, parent.IsRecording())
			assert.Empty(t, sink.Ended())
			assert.Equal(t, codes.Unset, started[0].Status().Code)
			assert.Empty(t, started[0].Events())
			assert.Empty(t, started[0].Attributes())

			parent.End()

			ended := sink.Ended()
			require.Len(t, ended, 1)
			assert.Equal(t, codes.Unset, ended[0].Status().Code)
			assert.Empty(t, ended[0].Events())
			assert.Empty(t, ended[0].Attributes())
			assert.Equal(t, test.recording, trace.SpanFromContext(input) == parent)
		})
	}
}
