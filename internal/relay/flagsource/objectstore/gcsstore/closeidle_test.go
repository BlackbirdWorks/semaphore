package gcsstore_test

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/gcsstore"
	"github.com/blackbirdworks/semaphore/testhelpers/cloudfake"
)

const closeWait = 10 * time.Second

// countingTransport counts the calls of CloseIdleConnections and answers every request with the fake of the API.
type countingTransport struct {
	inner  http.RoundTripper
	closed chan struct{}
}

func (c *countingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := c.inner.RoundTrip(r)
	if err != nil {
		return nil, fmt.Errorf("round trip: %w", err)
	}

	return resp, nil
}

func (c *countingTransport) CloseIdleConnections() { c.closed <- struct{}{} }

func TestStore_CloseIdleConnections(t *testing.T) {
	t.Parallel()

	t.Run("closes the idle connections of the transport the store built", func(t *testing.T) {
		t.Parallel()

		states := make(chan http.ConnState, 64)
		srv := httptest.NewUnstartedServer(cloudfake.NewGCS(""))
		srv.Config.ConnState = func(_ net.Conn, state http.ConnState) { states <- state }
		srv.Start()
		t.Cleanup(srv.Close)

		store, err := gcsstore.New(t.Context(), &gcsstore.Config{
			Bucket: gcsBucket, Endpoint: cloudfake.NewGCS("").Endpoint(srv.URL),
		})
		require.NoError(t, err)
		//nolint:errcheck // best-effort cleanup in test teardown
		t.Cleanup(func() { _ = store.Close(context.Background()) })

		//nolint:errcheck // error ignored; test checks side effects or faults
		_, _ = store.Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 10})

		ctx, cancel := context.WithTimeout(t.Context(), closeWait)
		defer cancel()

		waitFor(ctx, t, states, http.StateIdle)

		store.CloseIdleConnections()

		waitFor(ctx, t, states, http.StateClosed)
	})

	t.Run("leaves the transport the caller supplied alone", func(t *testing.T) {
		t.Parallel()

		srv := httptest.NewServer(cloudfake.NewGCS(""))
		t.Cleanup(srv.Close)

		transport := &countingTransport{inner: srv.Client().Transport, closed: make(chan struct{}, 4)}
		store, err := gcsstore.New(t.Context(), &gcsstore.Config{
			Bucket: gcsBucket, Endpoint: cloudfake.NewGCS("").Endpoint(srv.URL), RoundTripper: transport,
		})
		require.NoError(t, err)

		store.CloseIdleConnections()
		assert.Empty(t, transport.closed)
		require.NoError(t, store.Close(context.Background()))
	})
}

// waitFor reads states until want arrives or the context ends.
func waitFor(ctx context.Context, t *testing.T, states <-chan http.ConnState, want http.ConnState) {
	t.Helper()

	for {
		select {
		case got := <-states:
			if got == want {
				return
			}
		case <-ctx.Done():
			require.Failf(t, "connection state", "never saw %v", want)

			return
		}
	}
}
