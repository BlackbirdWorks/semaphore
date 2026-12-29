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

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// The breaker of a lookup segment takes each key from its definition, then from the bootstrap file (here: 3 failures).
func TestLifetime_BreakerOfASegment(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		own  string
		want resolver.BreakerState
	}{
		{name: "inherited", own: "", want: resolver.BreakerClosed},
		{name: "empty inherits", own: "    breaker: {}\n", want: resolver.BreakerClosed},
		{name: "own failures", own: "    breaker: {failures: 1}\n", want: resolver.BreakerOpen},
		{name: "turned off", own: "    breaker: {enabled: false, failures: 1}\n", want: resolver.BreakerClosed},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := lifeSource()
			builder := viewBuilderWith(t, lifeEnv(&memBinder{source: source}))
			content := viewContent(t, lifeDoc(lifeSeg(segLRUA, tt.own)))
			view := buildAndCommit(t, builder, content).Runtime.FlagSets["a"].Segments.View

			source.Fail(segmenttest.OpContains, errLifeStore)
			missOne(view, segLRUA)

			assert.Equal(t, tt.want, view.LookupStatus()[segLRUA].Breaker)
		})
	}
}

// The span of the lookups that a breaker refused has an error status and says why.
func TestView_Fetch_BreakerRefused(t *testing.T) {
	t.Parallel()

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	source := lifeSource()
	env := lifeEnv(&memBinder{source: source})
	env.Traced, env.Tracing = true, tracing.New(provider, nil, nil)

	content := viewContent(t, lifeDoc(lifeSeg(segLRUA, "    breaker: {failures: 1}\n")))
	view := buildAndCommit(t, viewBuilderWith(t, env), content).Runtime.FlagSets["a"].Segments.View

	source.Fail(segmenttest.OpContains, errLifeStore)
	require.Error(t, view.Fetch(t.Context(), []segment.Lookup{{Segment: segLRUA, ID: carol}}))
	require.ErrorIs(t, view.Fetch(t.Context(), []segment.Lookup{{Segment: segLRUA, ID: carol}}),
		resolver.ErrCircuitOpen)

	spans := sink.Ended()
	require.Len(t, spans, 2)
	assert.Equal(t, "segment lookups failed", spans[0].Status().Description)
	assert.Equal(t, codes.Error, spans[1].Status().Code)
	assert.Equal(t, "segment breaker open", spans[1].Status().Description)
	assert.Subset(t, spans[1].Attributes(), []attribute.KeyValue{
		attribute.String("semaphore.segment.breaker.state", "open"),
		attribute.String("semaphore.segment.breaker.cause", "store"),
		attribute.Int("semaphore.segment.breaker.consecutive_failures", 1),
	})
}
