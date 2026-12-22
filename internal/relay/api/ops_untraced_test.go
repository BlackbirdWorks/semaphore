package api_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// The ops endpoints that are not the admin API have no server span, and the spans their handlers start are not
// exported as traces of their own.
func TestOpsRequestsWithoutAServerSpanExportNoSpan(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		path string
	}{
		{name: "ops manifest", path: openfeatureV0Manifest},
		{name: "ops readiness probe", path: readyzPath},
		{name: "ops info", path: info},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			recorder := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(tracing.NewSuppressFilter(recorder)))

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = provider.Shutdown(context.WithoutCancel(t.Context())) })

			srv := listenerServerTraced(t, provider)

			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, tt.path, http.NoBody)
			req.Header.Set("X-Api-Key", adminKey)

			srv.OpsHandler().ServeHTTP(httptest.NewRecorder(), req)

			assert.Empty(t, recorder.Ended(), "no span is exported")
		})
	}
}
