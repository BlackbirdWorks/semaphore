package opentelemetry_test

import (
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

// exporting starts the service against the receiver at the endpoint, as the relay does (environment, Init, Install),
// and returns the function that ends one span and flushes it, and the log.
func exporting(t *testing.T, protocol, endpoint string) (func(), *slogutil.ObservedLogs) {
	t.Helper()

	for name, value := range environment(map[string]string{
		envEndpoint: endpoint, envProtocol: protocol, envMetrics: noneValue,
	}) {
		t.Setenv(name, value)
	}

	restoreGlobals(t)

	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	ctx := logctx.With(t.Context(), logger)
	svc := opentelemetry.NewOtelService()

	require.NoError(t, svc.Init(ctx, &opentelemetry.Settings{}))
	svc.Install(ctx)

	t.Cleanup(func() { _ = svc.Stop(t.Context()) })

	return func() {
		_, span := svc.TracerProvider().Tracer("test").Start(ctx, "work")
		span.End()

		_ = svc.TracerProvider().ForceFlush(ctx) // a failing receiver is the subject of the rows
	}, logs
}

// A receiver that answers 404 (an agent whose OTLP receiver is off, a wrong path) is one warning that names the status.
func TestExportState_HTTPReceiverAnswers404(t *testing.T) {
	receiver := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(receiver.Close)

	flush, logs := exporting(t, protoHTTP, receiver.URL)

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
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	server := grpc.NewServer()

	go func() { _ = server.Serve(listener) }()

	t.Cleanup(server.Stop)

	flush, logs := exporting(t, protoGRPC, "http://"+listener.Addr().String())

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

	_, logs := exporting(t, protoHTTP, receiver.URL)

	for range 100 {
		otel.Handle(errTestError)
	}

	assert.Len(t, logs.FilterMessage("OTel error").All(), 1)
}
