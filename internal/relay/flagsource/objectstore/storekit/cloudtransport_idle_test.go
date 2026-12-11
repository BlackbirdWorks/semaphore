package storekit_test

import (
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// plainTransport is a base with no CloseIdleConnections: a wrapper over it has nothing to close.
type plainTransport struct{}

func (plainTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: nil}, nil
}

// A client closes the idle connections of its transport through the transport chain: every wrapper of the cloud
// stores passes the call on, alone and nested with the instrumented transport (the chain of azurestore and gcsstore).
func TestWholeObjectsOnly_CloseIdleConnections(t *testing.T) {
	t.Parallel()

	traced := tracing.New(noop.NewTracerProvider(), nil, nil)

	tests := []struct {
		build func(base *http.Transport) http.RoundTripper
		name  string
	}{
		{
			name:  "the wrapper over the transport",
			build: func(base *http.Transport) http.RoundTripper { return storekit.WholeObjectsOnly(base) },
		},
		{
			name: "the instrumented transport over the wrapper over the transport",
			build: func(base *http.Transport) http.RoundTripper {
				return traced.Transport(storekit.WholeObjectsOnly(base))
			},
		},
		{
			name: "the wrapper over the instrumented transport over the transport",
			build: func(base *http.Transport) http.RoundTripper {
				return storekit.WholeObjectsOnly(traced.Transport(base))
			},
		},
		{
			name: "two wrappers over the transport",
			build: func(base *http.Transport) http.RoundTripper {
				return storekit.WholeObjectsOnly(storekit.WholeObjectsOnly(base))
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			states := make(chan http.ConnState, 8)

			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK)
			}))
			server.Config.ConnState = func(_ net.Conn, state http.ConnState) { states <- state }
			server.Start()
			t.Cleanup(server.Close)

			base := &http.Transport{}
			client := &http.Client{Transport: tt.build(base)}

			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL, http.NoBody)
			require.NoError(t, err)

			resp, err := client.Do(req)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())

			// the connection is idle: closing the idle connections of the client must reach the transport below
			client.CloseIdleConnections()

			// a failing run ends at the bound; a passing one does not wait for it
			bound := time.After(closeFailureBound)

			for closed := false; !closed; {
				select {
				case state := <-states:
					closed = state == http.StateClosed
				case <-bound:
					require.FailNow(t, "the connection stayed open after CloseIdleConnections")
				}
			}
		})
	}
}

func TestWholeObjectsOnly_CloseIdleConnections_BaseWithoutTheMethod(t *testing.T) {
	t.Parallel()

	client := &http.Client{Transport: storekit.WholeObjectsOnly(plainTransport{})}

	assert.NotPanics(t, client.CloseIdleConnections)
}
