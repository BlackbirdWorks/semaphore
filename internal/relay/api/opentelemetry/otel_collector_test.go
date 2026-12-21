package opentelemetry_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/api/opentelemetry"
)

// collectorOf is a collector that sends the path of every request it gets to the channel. The channel is large enough
// for the few requests of a test, so the handler never blocks on it.
func collectorOf(t *testing.T, onRequest func()) (*httptest.Server, <-chan string) {
	t.Helper()

	paths := make(chan string, 16)
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		//nolint:errcheck // drains response body for connection reuse in test
		_, _ = io.Copy(io.Discard, r.Body)

		paths <- r.URL.Path

		if onRequest != nil {
			onRequest()
		}

		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(collector.Close)

	return collector, paths
}

// A span that ends just before Stop reaches the collector: the tracer provider stops first, and flushes the batch to
// the exporter, which is still open.
func TestOtelService_Stop_FlushesTheBatch(t *testing.T) {
	collector, paths := collectorOf(t, nil)

	for name, value := range environment(nil) {
		t.Setenv(name, value)
	}

	t.Setenv(envEndpoint, collector.URL)
	t.Setenv(envProtocol, protoHTTP)
	t.Setenv(envMetrics, noneValue)

	svc := opentelemetry.NewOtelService()

	require.NoError(t, svc.Init(t.Context(), &opentelemetry.Settings{}))
	assert.True(t, startedSpan(t, &svc, false))
	require.NoError(t, svc.Stop(t.Context()))

	select {
	case path := <-paths:
		assert.Equal(t, "/v1/traces", path)
	default:
		assert.Fail(t, "the span that ended before Stop did not reach the collector")
	}
}

// A collector that does not answer does not keep Stop from returning: the context of Stop bounds it. The handler ends
// the context when the request arrives, then holds the answer until the test is over.
func TestOtelService_Stop_BoundedByItsContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	release := make(chan struct{})
	collector, paths := collectorOf(t, func() {
		cancel()
		<-release
	})

	// the cleanups run last in, first out: the held request is answered before the collector is closed
	t.Cleanup(func() { close(release) })

	for name, value := range environment(nil) {
		t.Setenv(name, value)
	}

	t.Setenv(envEndpoint, collector.URL)
	t.Setenv(envProtocol, protoHTTP)
	t.Setenv(envMetrics, noneValue)

	svc := opentelemetry.NewOtelService()

	require.NoError(t, svc.Init(t.Context(), &opentelemetry.Settings{}))
	assert.True(t, startedSpan(t, &svc, false))

	err := svc.Stop(ctx)

	require.Error(t, err)
	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, "/v1/traces", <-paths)
}

// With a collector in the environment and another in the file, the file wins: the spans arrive at the collector of
// the file and none at the collector of the environment.
func TestOtelService_Environment_EndpointOfTheFileWins(t *testing.T) {
	fromFile, filePaths := collectorOf(t, nil)
	fromEnvironment, envPaths := collectorOf(t, nil)

	for name, value := range environment(nil) {
		t.Setenv(name, value)
	}

	t.Setenv(envEndpoint, fromEnvironment.URL)
	t.Setenv(envTracesEndpoint, fromEnvironment.URL)
	t.Setenv(envProtocol, protoHTTP)
	t.Setenv(envMetrics, noneValue)

	settings := &opentelemetry.Settings{OTLPEndpoint: fromFile.URL}

	opentelemetry.ExportEnvironment(os.Getenv, settings)

	svc := opentelemetry.NewOtelService()

	require.NoError(t, svc.Init(t.Context(), settings))
	assert.True(t, startedSpan(t, &svc, false))
	require.NoError(t, svc.Stop(t.Context()))

	assert.Equal(t, "/v1/traces", <-filePaths)
	assert.Empty(t, envPaths)
}

// The endpoint of a signal is used as given, the general one gets the path of the signal appended (http/protobuf).
func TestOtelService_Environment_EndpointPaths(t *testing.T) {
	tests := []struct {
		env      func(url string) map[string]string
		name     string
		wantPath string
	}{
		{
			name:     "the general endpoint gets the path of the signal",
			env:      func(url string) map[string]string { return map[string]string{envEndpoint: url + "/base"} },
			wantPath: "/base/v1/traces",
		},
		{
			name: "the endpoint of the traces is used as given",
			env: func(url string) map[string]string {
				return map[string]string{envEndpoint: url + "/base", envTracesEndpoint: url + "/custom/spans"}
			},
			wantPath: "/custom/spans",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			collector, paths := collectorOf(t, nil)

			env := environment(tt.env(collector.URL))
			env[envProtocol] = protoHTTP
			env[envMetrics] = noneValue

			for name, value := range env {
				t.Setenv(name, value)
			}

			svc := opentelemetry.NewOtelService()

			require.NoError(t, svc.Init(t.Context(), &opentelemetry.Settings{}))
			assert.True(t, startedSpan(t, &svc, false))
			require.NoError(t, svc.Stop(t.Context()))

			assert.Equal(t, tt.wantPath, <-paths)
		})
	}
}
