package configsync_test

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// loggingRefresher logs a line with the logger of its context, as the code below a refresh does, and remembers the
// span of its context.
type loggingRefresher struct {
	span chan trace.SpanContext
}

func (r *loggingRefresher) Refresh(ctx context.Context) (service.RefreshOutcome, error) {
	logctx.From(ctx).InfoContext(ctx, "checking")

	r.span <- trace.SpanContextFromContext(ctx)

	return service.RefreshOutcome{}, nil
}

// A check that a request asks for runs apart from the request: its lines have the component of the gate and the IDs of
// its own span, and neither the request id nor the request span; its span is a root that links the request.
func TestGate_CheckNow_RunsApartFromTheRequest(t *testing.T) {
	t.Parallel()

	var logged bytes.Buffer

	slogger, err := slogkit.New("json", "debug", slogkit.WithWriter(&logged))
	require.NoError(t, err)

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	providers := tracing.New(provider, nil, nil)

	var (
		clk       manualClock
		refresher = &loggingRefresher{span: make(chan trace.SpanContext, 1)}
	)

	gate := newGate(&clk, newTimers()).WithTelemetry(slogger.Slog, providers)

	// the request: its logger has the request id, its context has its span
	reqCtx, request := providers.Start(t.Context(), "test", "request", trace.SpanKindServer)
	reqCtx = logctx.With(reqCtx, slogger.Slog.With(slog.String("request_id", "req-42")))

	require.True(t, gate.CheckNow(reqCtx, refresher))
	request.End()

	seen := <-refresher.span
	assert.NotEqual(
		t,
		request.SpanContext().TraceID(),
		seen.TraceID(),
		"the check does not run in the trace of the request",
	)

	var line map[string]any

	require.NoError(
		t,
		jsonv2.Unmarshal([]byte(strings.TrimSpace(logged.String())), &line, jsonkit.Lenient()),
		logged.String(),
	)
	assert.Equal(t, "configsync", line["component"])
	assert.NotContains(t, line, "request_id", "the line is not the request's")
	assert.Equal(t, seen.TraceID().String(), line["trace_id"])
	assert.Equal(t, seen.SpanID().String(), line["span_id"])

	var check sdktrace.ReadOnlySpan

	for _, span := range sink.Ended() {
		if span.Name() == "configsync check" {
			check = span
		}
	}

	require.NotNil(t, check)
	assert.False(t, check.Parent().IsValid(), "the check is a root")
	require.Len(t, check.Links(), 1)
	assert.Equal(t, request.SpanContext().SpanID(), check.Links()[0].SpanContext.SpanID())
}
