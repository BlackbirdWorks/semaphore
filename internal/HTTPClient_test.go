package internal_test

import (
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal"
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

			client := internal.NewHTTPClient(tt.timeout, tt.transport)

			assert.Equal(t, tt.wantTimeout, client.Timeout)
			assert.Equal(t, tt.wantTransport, client.Transport)
		})
	}
}
