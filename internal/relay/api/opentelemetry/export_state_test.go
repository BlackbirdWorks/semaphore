package opentelemetry_test

import (
	"context"
	"log/slog"
	"sync/atomic"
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

func (e *flakyExporter) Shutdown(context.Context) error { return nil }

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
	opentelemetry.ExportEnvironment(settings)

	require.NoError(t, svc.Init(ctx, settings))

	t.Cleanup(func() { _ = svc.Stop(context.WithoutCancel(ctx)) })

	flush := func() {
		_, span := svc.TracerProvider().Tracer("test").Start(ctx, "work")
		span.End()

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
