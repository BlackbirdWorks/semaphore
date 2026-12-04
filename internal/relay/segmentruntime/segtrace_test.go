package segmentruntime_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// The refresh of a snapshot set is a root span of its own, apart from the requests that evaluate against the set; a
// refresh that fails has the error status, and no span holds the name of a segment or a member.
func TestRunVersions_BackgroundSpans(t *testing.T) {
	t.Parallel()

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	providers := tracing.New(provider, nil, nil)
	rig := startTracedSnapshotRig(t, audienceDoc(), providers)

	rig.source.Set(audienceSegmentName, []string{memberAlice})
	rig.tick.tick(t, 12)

	// a request evaluates while the loop runs
	ctx, request := providers.Start(t.Context(), "test", "request", trace.SpanKindServer)
	_, err := rig.eval.BoolVariationDetails(ctx, rig.holder.Load().FlagSets["a"], "audience-flag",
		ffcontext.NewEvaluationContext(memberAlice), false)
	require.NoError(t, err)
	request.End()

	rig.source.Fail(segmenttest.OpVersion, errStoreDown)
	rig.tick.tick(t, 12)

	var snapshots, failed int

	for _, span := range sink.Ended() {
		assert.NotEqual(
			t,
			request.SpanContext().SpanID(),
			span.Parent().SpanID(),
			"no background span is a child of the request: %s",
			span.Name(),
		)

		switch span.Name() {
		case "segments snapshot refresh", "segments version check":
			snapshots++

			assert.False(t, span.Parent().IsValid(), "a pass is a root")
			assert.Equal(t, trace.SpanKindInternal, span.SpanKind())
			assert.NotEqual(t, request.SpanContext().TraceID(), span.SpanContext().TraceID())
			assert.Contains(t, span.Attributes(), attributeString(tracing.AttrWork, tracing.WorkBackground))
			assert.Contains(t, span.Attributes(), attributeString(tracing.AttrComponent, tracing.ComponentSegments))

			if span.Status().Code == codes.Error {
				failed++

				assert.Equal(t, "segment store refresh failed", span.Status().Description)
			}

			// the connection is a name of the bootstrap file; nothing of the segments or their members is in a span
			assert.Contains(t, span.Attributes(), attribute.String("semaphore.segment.connection", connAudiences))
			assert.Len(t, span.Attributes(), 3)
			assert.NotContains(t, span.Name(), memberAlice)
		}
	}

	assert.Positive(t, snapshots)
	assert.Positive(t, failed, "a failed refresh has the error status")
}

func attributeString(key, value string) attribute.KeyValue { return attribute.String(key, value) }
