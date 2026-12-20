package configsync_test

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/configsync"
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

	gate := newGate(t, &clk, newTimers()).WithTelemetry(slogger.Slog, providers)

	// the request: its logger has the request id, its context has its span
	reqCtx, request := providers.Tracer().Start(t.Context(), "request", trace.WithSpanKind(trace.SpanKindServer))
	reqCtx = logctx.With(reqCtx, slogger.Slog.With(slog.String("request_id", "req-42")))

	require.True(t, gate.CheckNow(reqCtx, refresher, ""))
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

// requestValueKey keys a value that only the request context carries.
type requestValueKey struct{}

// serverValueKey keys a value that only the run context of the server carries.
type serverValueKey struct{}

// valuesRefresher reports the values and the state of the context a check runs on.
type valuesRefresher struct {
	seen chan checkContext
}

type checkContext struct {
	fromRequest any
	fromServer  any
}

func (r *valuesRefresher) Refresh(ctx context.Context) (service.RefreshOutcome, error) {
	r.seen <- checkContext{
		fromRequest: ctx.Value(requestValueKey{}),
		fromServer:  ctx.Value(serverValueKey{}),
	}

	return service.RefreshOutcome{}, nil
}

// A check that a request starts runs on the context of the server: a value of the request is not reachable from it, a
// value of the server is.
func TestGate_CheckNow_SeesNothingOfTheRequest(t *testing.T) {
	t.Parallel()

	var (
		clk       manualClock
		refresher = &valuesRefresher{seen: make(chan checkContext, 1)}
	)

	gate := configsync.NewGateWith(clk.Now, newTimers().after)
	runCtx := context.WithValue(t.Context(), serverValueKey{}, "server")

	runCtx, cancel := context.WithCancel(runCtx)
	done := make(chan struct{})

	go func() {
		defer close(done)

		assert.NoError(t, gate.Run(runCtx))
	}()

	t.Cleanup(func() {
		cancel()
		<-done
	})

	reqCtx := context.WithValue(t.Context(), requestValueKey{}, "request")

	require.True(t, gate.CheckNow(reqCtx, refresher, ""))

	seen := <-refresher.seen
	assert.Nil(t, seen.fromRequest, "no value of the request reaches the check")
	assert.Equal(t, "server", seen.fromServer, "the check derives from the context of the server")
}

// blockedRefresher holds a check until its context ends.
type blockedRefresher struct {
	entered chan struct{}
	ended   chan error
}

func (r *blockedRefresher) Refresh(ctx context.Context) (service.RefreshOutcome, error) {
	r.entered <- struct{}{}

	<-ctx.Done()

	r.ended <- context.Cause(ctx)

	return service.RefreshOutcome{}, fmt.Errorf("the check was cut: %w", context.Cause(ctx))
}

// The end of the run ends the check in flight, and Run returns when it has: no goroutine of the gate is left. A request
// that waits for that check is answered false, and a request that arrives afterwards is answered false at once.
func TestGate_Run_EndsTheCheckAtShutdown(t *testing.T) {
	t.Parallel()

	var clk manualClock

	gate := configsync.NewGateWith(clk.Now, newTimers().after)
	refresher := &blockedRefresher{entered: make(chan struct{}, 1), ended: make(chan error, 1)}

	runCtx, stop := context.WithCancel(t.Context())
	done := make(chan struct{})

	go func() {
		defer close(done)

		assert.NoError(t, gate.Run(runCtx))
	}()

	answered := make(chan bool, 1)

	go func() { answered <- gate.CheckNow(t.Context(), refresher, "") }()

	<-refresher.entered
	stop()

	assert.False(t, <-answered, "the request is answered without a finished check")
	require.ErrorIs(t, <-refresher.ended, context.Canceled, "the check was cancelled by the shutdown")

	<-done
	clk.advance(configsync.MinInterval) // a slot is free: the request is not held back by the rate limit

	assert.False(t, gate.CheckNow(t.Context(), refresher, ""), "a stopped gate checks nothing")
}

// RefreshFlagSet is Refresh: the double has one place to look at.
func (r *loggingRefresher) RefreshFlagSet(ctx context.Context, _ string) (service.RefreshOutcome, error) {
	return r.Refresh(ctx)
}

// RefreshFlagSet is Refresh: the double has one place to look at.
func (r *valuesRefresher) RefreshFlagSet(ctx context.Context, _ string) (service.RefreshOutcome, error) {
	return r.Refresh(ctx)
}

// RefreshFlagSet is Refresh: the double has one place to look at.
func (r *blockedRefresher) RefreshFlagSet(ctx context.Context, _ string) (service.RefreshOutcome, error) {
	return r.Refresh(ctx)
}
