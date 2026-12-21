package segmentruntime_test

import (
	"context"
	"encoding/json/v2"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// cutSource is a source whose version read stops the relay (calls stop) and fails: the failure is the cut.
type cutSource struct {
	*segmenttest.MemorySource

	stop func()
}

// cutBinder binds the connection to a [cutSource].
type cutBinder struct {
	source *cutSource
}

// The refresh of a snapshot set is a root span of its own, apart from the requests that evaluate against the set; a
// refresh that fails has the error status, and no span holds the name of a segment or a member.
func TestRunVersions_BackgroundSpans(t *testing.T) {
	t.Parallel()

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	providers := tracing.New(provider, nil, nil)

	// the loop runs in a context that carries the span of a request: its passes are still roots
	loopCtx, request := providers.Tracer().Start(t.Context(), "request", trace.WithSpanKind(trace.SpanKindServer))
	rig := startTracedSnapshotRig(loopCtx, t, audienceDoc(), providers)

	rig.source.Set(audienceSegmentName, []string{memberAlice})
	rig.tick.tick(t, 12)

	// a request evaluates while the loop runs
	ctx := loopCtx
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

// The line of a failed pass has the component of the loop and the IDs of the span of the pass that failed, once each;
// it is not the line of the request that the loop was started under.
func TestRunVersions_BackgroundSpans_LogLine(t *testing.T) {
	t.Parallel()

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	providers := tracing.New(provider, nil, nil)

	loopCtx, request := providers.Tracer().Start(t.Context(), "request", trace.WithSpanKind(trace.SpanKindServer))
	rig := startLoggedRig(loopCtx, t, audienceDoc(), providers, nil, func(w io.Writer) *slog.Logger {
		service, err := slogkit.New("json", "debug", slogkit.WithWriter(w))
		require.NoError(t, err)

		return service.Slog
	})

	rig.source.Set(audienceSegmentName, []string{memberAlice})
	rig.tick.tick(t, 12)
	rig.source.Fail(segmenttest.OpVersion, errStoreDown)
	rig.tick.tick(t, 12)
	request.End()

	failed := map[string]string{} // trace id to span id of the passes that failed

	for _, span := range sink.Ended() {
		if span.Status().Code == codes.Error {
			failed[span.SpanContext().TraceID().String()] = span.SpanContext().SpanID().String()
		}
	}

	require.NotEmpty(t, failed)

	rig.logs.mu.Lock()
	text := rig.logs.buf.String()
	rig.logs.mu.Unlock()

	var refreshLines int

	for line := range strings.SplitSeq(strings.TrimSpace(text), "\n") {
		var fields map[string]any

		require.NoError(t, json.Unmarshal([]byte(line), &fields, jsonkit.Lenient()), line)

		if fields["msg"] != "a segment could not be refreshed" {
			continue
		}

		refreshLines++

		//nolint:errcheck // optional type assertion in test fake or helper
		traceID, _ := fields["trace_id"].(string)
		assert.Equal(t, "segments", fields["component"], line)
		assert.Equal(t, failed[traceID], fields["span_id"], "the line has the span of a pass that failed: %s", line)
		assert.Equal(t, 1, strings.Count(line, `"trace_id"`), line)
		assert.NotContains(t, line, request.SpanContext().TraceID().String(), "the line is not the request's")
	}

	assert.Positive(t, refreshLines)
}

// The failure that RefreshVersions returns reads as the failure of the store: the span of the pass, which the loop logs
// with, is not in its text.
func TestView_RefreshVersions_Failure(t *testing.T) {
	t.Parallel()

	rig := startSnapshotRig(t, audienceDoc())
	rig.source.Fail(segmenttest.OpVersion, errStoreDown)

	views := viewsOf(rig.holder)()
	require.NotEmpty(t, views)

	err := views[0].RefreshVersions(t.Context(), time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC))

	require.ErrorIs(t, err, errStoreDown)
	assert.Equal(t, "current segment source: memory source version: "+errStoreDown.Error(), err.Error())
}

func attributeString(key, value string) attribute.KeyValue { return attribute.String(key, value) }

func (c *cutSource) Version(context.Context, string) (string, error) {
	if c.stop != nil {
		c.stop()
	}

	return "", errStoreDown
}

func (b *cutBinder) Bind(
	string,
	[]segmentruntime.BoundDefinition,
) (*segmentruntime.Binding, error) {
	return &segmentruntime.Binding{Provider: b.source, Versioner: b.source, Source: b.source}, nil
}

// countRefreshSpans counts the spans of a version check or a snapshot refresh, and the ones that ended with an error.
func countRefreshSpans(ended []sdktrace.ReadOnlySpan) (int, int) {
	var refreshes, failed int

	for _, span := range ended {
		if span.Name() == "segments version check" || span.Name() == "segments snapshot refresh" {
			refreshes++

			if span.Status().Code == codes.Error {
				failed++
			}
		}
	}

	return refreshes, failed
}

// A refresh that fails because the relay stops is not an error: the span has no error status. The same failure with the
// relay running has it.
func TestRunVersions_BackgroundSpans_CutIsNoError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		cut        bool
		wantFailed bool
	}{
		{name: "the relay stops during the refresh", cut: true, wantFailed: false},
		{name: "the store fails with the relay running", wantFailed: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sink := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

			t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

			base, stop := context.WithCancel(t.Context())
			defer stop()

			bind := func(source *segmenttest.MemorySource) segmentruntime.Binder {
				cut := &cutSource{MemorySource: source}
				if tt.cut {
					cut.stop = stop
				}

				return &cutBinder{source: cut}
			}

			rig := startRigWith(base, t, audienceDoc(), tracing.New(provider, nil, nil), bind)
			rig.source.Set(audienceSegmentName, []string{memberAlice})

			if tt.cut {
				// one tick: the pass stops the relay and ends; the loop ends with it
				<-rig.tick.entered

				rig.tick.ticks <- struct{}{}

				rig.tick.awaitEnd(t)
			} else {
				rig.tick.tick(t, 12)
			}

			refreshes, failed := countRefreshSpans(sink.Ended())

			assert.Positive(t, refreshes)
			assert.Equal(t, tt.wantFailed, failed > 0)
		})
	}
}
