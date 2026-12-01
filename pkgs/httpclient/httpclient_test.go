package httpclient_test

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/pkgs/httpclient"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

func TestNewHTTPClient(t *testing.T) {
	t.Parallel()

	defaultTransport, ok := http.DefaultTransport.(*http.Transport)
	require.True(t, ok)

	transport := defaultTransport.Clone()

	tests := []struct {
		transport     http.RoundTripper
		wantTransport http.RoundTripper
		name          string
		timeout       time.Duration
		wantTimeout   time.Duration
	}{
		{
			name: "its own timeout and transport", timeout: 2 * time.Second, transport: transport,
			wantTimeout: 2 * time.Second, wantTransport: transport,
		},
		{name: "the default timeout and no transport", wantTimeout: 10 * time.Second},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := httpclient.NewHTTPClient(tt.timeout, tt.transport)

			assert.Equal(t, tt.wantTimeout, client.Timeout)
			assert.Equal(t, tt.wantTransport, client.Transport)
		})
	}
}

func TestHelperConstructors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		build       func() *http.Client
		name        string
		wantTimeout time.Duration
	}{
		{name: "the default client", build: httpclient.DefaultHTTPClient, wantTimeout: 10 * time.Second},
		{
			name:        "a client with a timeout",
			build:       func() *http.Client { return httpclient.WithTimeout(3 * time.Second) },
			wantTimeout: 3 * time.Second,
		},
		{
			name:        "a client with a timeout that is not positive gets the default",
			build:       func() *http.Client { return httpclient.WithTimeout(-time.Second) },
			wantTimeout: 10 * time.Second,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := tt.build()

			assert.Equal(t, tt.wantTimeout, client.Timeout)
			assert.Nil(t, client.Transport)
		})
	}
}

func TestNewTracedHTTPClient(t *testing.T) {
	t.Parallel()

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	base := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Header: http.Header{}, Request: req}, nil
	})

	t.Run("tracing off leaves the transport as it is", func(t *testing.T) {
		t.Parallel()

		client := httpclient.NewTracedHTTPClient(2*time.Second, base, tracing.Providers{})

		assert.Equal(t, 2*time.Second, client.Timeout)
		assert.Equal(t, fmt.Sprintf("%p", base), fmt.Sprintf("%p", client.Transport))
	})

	t.Run("tracing on records a client span", func(t *testing.T) {
		t.Parallel()

		client := httpclient.NewTracedHTTPClient(0, base, tracing.New(provider, nil, nil))
		assert.Equal(t, 10*time.Second, client.Timeout)

		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://example.test/hook/token", http.NoBody)
		require.NoError(t, err)

		resp, err := client.Do(req)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())

		ended := sink.Ended()
		require.NotEmpty(t, ended)
		assert.Equal(t, "HTTP POST", ended[len(ended)-1].Name())
	})
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }
