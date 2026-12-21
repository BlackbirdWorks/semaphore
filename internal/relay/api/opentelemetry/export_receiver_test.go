package opentelemetry_test

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"google.golang.org/grpc"

	"github.com/blackbirdworks/semaphore/internal/relay/api/opentelemetry"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// exporting starts the service against the receiver that the environment names, as the relay does (Init, Install),
// and returns the function that ends one span and flushes it, and the log.
func exporting(t *testing.T) (func(), *slogutil.ObservedLogs) {
	t.Helper()

	restoreGlobals(t)

	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	ctx := logctx.With(t.Context(), logger)
	svc := opentelemetry.NewOtelService()

	require.NoError(t, svc.Init(ctx, &opentelemetry.Settings{}))
	svc.Install(ctx)

	t.Cleanup(func() { assert.NoError(t, svc.Stop(context.WithoutCancel(t.Context()))) })

	return func() {
		_, span := svc.TracerProvider().Tracer("test").Start(ctx, "work")
		span.End()

		//nolint:errcheck // failing exporter flush is the subject of the test
		_ = svc.TracerProvider().ForceFlush(ctx) // a failing receiver is the subject of the rows
	}, logs
}

// A receiver that answers 404 (an agent whose OTLP receiver is off, a wrong path) is one warning that names the status.
func TestExportState_HTTPReceiverAnswers404(t *testing.T) {
	receiver := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(receiver.Close)

	for name, value := range environment(nil) {
		t.Setenv(name, value)
	}

	t.Setenv(envEndpoint, receiver.URL)
	t.Setenv(envProtocol, protoHTTP)
	t.Setenv(envMetrics, noneValue)

	flush, logs := exporting(t)

	for range 50 {
		flush()
	}

	failing := logs.FilterMessageSnippet("trace export is failing").All()
	require.Len(t, failing, 1)
	assert.Equal(t, int64(404), failing[0].ContextMap()["httpStatus"])
	assert.NotContains(t, failing[0].ContextMap(), "grpcStatus")
	assert.Empty(t, logs.FilterMessage("OTel error").All())
}

// A gRPC receiver without the trace service answers Unimplemented: the warning names the status code.
func TestExportState_GRPCReceiverAnswersUnimplemented(t *testing.T) {
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	server := grpc.NewServer()

	//nolint:errcheck // listener close stops Serve during teardown
	go func() { _ = server.Serve(listener) }()

	t.Cleanup(server.Stop)

	for name, value := range environment(nil) {
		t.Setenv(name, value)
	}

	t.Setenv(envEndpoint, "http://"+listener.Addr().String())
	t.Setenv(envProtocol, protoGRPC)
	t.Setenv(envMetrics, noneValue)

	flush, logs := exporting(t)

	for range 50 {
		flush()
	}

	failing := logs.FilterMessageSnippet("trace export is failing").All()
	require.Len(t, failing, 1)
	assert.Equal(t, "Unimplemented", failing[0].ContextMap()["grpcStatus"])
	assert.NotContains(t, failing[0].ContextMap(), "httpStatus")
}

// An error of the SDK that is not a failed export is logged once, then left out and counted until the reminder.
func TestExportState_SDKErrorsAreLimited(t *testing.T) {
	receiver := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(receiver.Close)

	for name, value := range environment(nil) {
		t.Setenv(name, value)
	}

	t.Setenv(envEndpoint, receiver.URL)
	t.Setenv(envProtocol, protoHTTP)
	t.Setenv(envMetrics, noneValue)

	_, logs := exporting(t)

	for range 100 {
		otel.Handle(errTestError)
	}

	assert.Len(t, logs.FilterMessage("OTel error").All(), 1)
}
