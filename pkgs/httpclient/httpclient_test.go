package httpclient_test

import (
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/httpclient"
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
		name        string
		build       func() *http.Client
		wantTimeout time.Duration
	}{
		{name: "the default client", build: httpclient.DefaultHTTPClient, wantTimeout: 10 * time.Second},
		{
			name:        "a client with a timeout",
			build:       func() *http.Client { return httpclient.HTTPClientWithTimeout(3 * time.Second) },
			wantTimeout: 3 * time.Second,
		},
		{
			name:        "a client with a timeout that is not positive gets the default",
			build:       func() *http.Client { return httpclient.HTTPClientWithTimeout(-time.Second) },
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
