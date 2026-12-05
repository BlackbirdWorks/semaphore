package opentelemetryexporter_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/exporter/opentelemetryexporter"
	"github.com/blackbirdworks/semaphore/testhelpers/usagefixture"
)

// A usage record is a count, not an evaluation: the exporter makes no span of it (the relay refuses the entry that
// would send it records).
func TestExporter_Export_Usage(t *testing.T) {
	t.Parallel()

	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	exp := &opentelemetryexporter.Exporter{TracerProvider: provider}

	require.NoError(t, exp.Export(t.Context(), usagefixture.Records()))
	assert.Empty(t, recorder.Ended())
}
