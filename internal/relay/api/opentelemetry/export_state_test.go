package opentelemetry_test

import (
	"context"
	"log/slog"
	"net"
	"os"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/blackbirdworks/semaphore/internal/relay/api/opentelemetry"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// flakyExporter fails while down is set.
type flakyExporter struct {
	err  error
	down atomic.Bool
}

func (e *flakyExporter) ExportSpans(context.Context, []sdktrace.ReadOnlySpan) error {
	if e.down.Load() {
		return e.err
	}

	return nil
}

func (*flakyExporter) Shutdown(context.Context) error { return nil }

// The export of the spans is told when its state changes: the first delivered batch once, the failure once however many
// batches fail (with the gRPC status code name, which is not a secret), the recovery once.
func TestExportStateLines(t *testing.T) {
	t.Parallel()

	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	ctx := logctx.With(t.Context(), logger)
	exporter := &flakyExporter{err: status.Error(codes.Unimplemented, "no otlp receiver")}
	exporter.down.Store(true)

	svc := opentelemetry.NewOtelService(opentelemetry.WithSpanExporter(exporter))
	settings := &opentelemetry.Settings{OTLPEndpoint: "http://127.0.0.1:4318"}

	require.NoError(t, svc.Init(ctx, settings))

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = svc.Stop(context.WithoutCancel(ctx)) })

	flush := func() {
		_, span := svc.TracerProvider().Tracer("test").Start(ctx, "work")
		span.End()

		//nolint:errcheck // failing exporter flush is the subject of the test
		_ = svc.TracerProvider().ForceFlush(ctx) // the error of a failing exporter is the subject of the test
	}

	for range 50 {
		flush()
	}

	failing := logs.FilterMessageSnippet("trace export is failing").All()
	require.Len(t, failing, 1, "one warning however many batches fail")
	assert.Equal(t, "Unimplemented", failing[0].ContextMap()["grpcStatus"])
	assert.NotContains(t, failing[0].ContextMap()["cause"], "no otlp receiver")

	exporter.down.Store(false)
	flush()
	flush()

	assert.Len(t, logs.FilterMessage("trace export recovered").All(), 1)
	assert.Empty(t, logs.FilterMessage("trace export delivered its first batch").All(), "recovery is not a first batch")
}

// A receiver whose port is closed (the SDK retries a real one for a minute per batch, so the error is the one it
// returns): one warning of class refused over 50 failed batches, one line when the receiver is back.
func TestExportStateLines_Refused(t *testing.T) {
	t.Parallel()

	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	ctx := logctx.With(t.Context(), logger)
	exporter := &flakyExporter{
		err: &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)},
	}
	exporter.down.Store(true)

	svc := opentelemetry.NewOtelService(opentelemetry.WithSpanExporter(exporter))
	require.NoError(t, svc.Init(ctx, &opentelemetry.Settings{OTLPEndpoint: "http://127.0.0.1:4318"}))

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = svc.Stop(context.WithoutCancel(ctx)) })

	for range 50 {
		_, span := svc.TracerProvider().Tracer("test").Start(ctx, "work")
		span.End()

		//nolint:errcheck // failing exporter flush is the subject of the test
		_ = svc.TracerProvider().ForceFlush(ctx) // the failing exporter is the subject of the test
	}

	failing := logs.FilterMessageSnippet("trace export is failing").All()
	require.Len(t, failing, 1)
	assert.Equal(t, "refused", failing[0].ContextMap()["error"])
	assert.Equal(t, int64(1), failing[0].ContextMap()["failedBatches"])

	exporter.down.Store(false)

	_, span := svc.TracerProvider().Tracer("test").Start(ctx, "work")
	span.End()

	//nolint:errcheck // failing exporter flush is the subject of the test
	_ = svc.TracerProvider().ForceFlush(ctx)

	assert.Len(t, logs.FilterMessage("trace export recovered").All(), 1)
}
