package tracing_test

import (
	"errors"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

var errNoURL = errors.New("no url")

type failTransport struct{}

func (failTransport) RoundTrip(*http.Request) (*http.Response, error) { return nil, errNoURL }

// A request with no URL is handled as an error, never a panic, with and without a secret path.
func TestProviders_Transport_NilURL(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		opts []tracing.TransportOption
	}{
		{name: "plain"},
		{name: "secret path", opts: []tracing.TransportOption{tracing.WithSecretPath()}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			providers, _, _ := newProviders(t)
			rt := providers.Transport(failTransport{}, tt.opts...)

			require.NotPanics(t, func() {
				resp, err := rt.RoundTrip(&http.Request{Method: http.MethodGet, Header: http.Header{}})
				if resp != nil {
					//nolint:errcheck // best-effort cleanup in test teardown
					_ = resp.Body.Close()
				}

				require.Error(t, err)
			})
		})
	}
}
