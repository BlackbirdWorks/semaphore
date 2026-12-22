//go:build docker

package gopherstack_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

const (
	// daxStartBound bounds the start of the emulator.
	daxStartBound = 2 * time.Minute
	// daxIdle is how long an open connection is watched for a close: the forwarder closes at once, so a connection that
	// is still open after it is open for good.
	daxIdle = 300 * time.Millisecond
	// daxClosedBound bounds the wait for a close that must come at once.
	daxClosedBound = 10 * time.Second
	// daxBurst is the number of connections that arrive while the cluster is stopped.
	daxBurst = 32
)

// dialDAX connects to the DAX endpoint of the helper.
func dialDAX(ctx context.Context, endpoint string) (net.Conn, error) {
	conn, err := (&net.Dialer{Timeout: daxClosedBound}).DialContext(ctx, "tcp", endpoint)
	if err != nil {
		return nil, fmt.Errorf("dial DAX: %w", err)
	}

	return conn, nil
}

// closedWithin tells whether the peer closed the connection within the bound.
func closedWithin(conn net.Conn, bound time.Duration) bool {
	//nolint:errcheck // best-effort socket deadline update
	_ = conn.SetReadDeadline(clock.Now().Add(bound))

	buf := make([]byte, 1)
	_, err := conn.Read(buf)

	var netErr net.Error

	if err == nil {
		return false
	}

	return !errors.As(err, &netErr) || !netErr.Timeout()
}

func startedDAX(t *testing.T) *gopherstack.Server {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), daxStartBound)
	defer cancel()

	srv, err := gopherstack.StartDAX(ctx)
	require.NoError(t, err)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = srv.Terminate() })

	return srv
}

// The listener stays open while the cluster is stopped: the port cannot be taken, every connection that arrives is
// closed at once (also the ones that race with the stop), and the forwarding is back after StartDAXAgain.
func TestServer_StopDAX(t *testing.T) {
	t.Parallel()

	srv := startedDAX(t)

	live, err := dialDAX(t.Context(), srv.DAXEndpoint)
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = live.Close() }()

	assert.False(t, closedWithin(live, daxIdle), "the cluster forwards: the connection stays open")

	var arrivals sync.WaitGroup

	closed := make([]bool, daxBurst)

	for i := range daxBurst {
		arrivals.Go(func() {
			conn, dialErr := dialDAX(t.Context(), srv.DAXEndpoint)
			if dialErr != nil {
				assert.Fail(t, "dial failed", dialErr.Error())

				return
			}

			//nolint:errcheck // best-effort cleanup in defer
			defer func() { _ = conn.Close() }()

			// a connection that was let through before the stop is closed by it, a later one at once
			closed[i] = closedWithin(conn, daxClosedBound)
		})
	}

	srv.StopDAX(t)
	arrivals.Wait()

	assert.True(t, closedWithin(live, daxClosedBound), "the connection of before the stop is closed")
	assert.Equal(t, allTrue(daxBurst), closed, "every connection that raced with the stop ended closed")

	var lc net.ListenConfig

	taken, listenErr := lc.Listen(t.Context(), "tcp", srv.DAXEndpoint)
	if listenErr == nil {
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = taken.Close()
	}

	require.Error(t, listenErr, "the port stays bound to the helper while the cluster is stopped")

	late, err := dialDAX(t.Context(), srv.DAXEndpoint)
	require.NoError(t, err, "a stopped cluster still accepts the connection")

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = late.Close() }()

	assert.True(t, closedWithin(late, daxClosedBound), "and closes it at once")

	srv.StartDAXAgain(t)

	again, err := dialDAX(t.Context(), srv.DAXEndpoint)
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = again.Close() }()

	assert.False(t, closedWithin(again, daxIdle), "the cluster forwards again")
}

// Terminate releases the port and ends the forwarding, also when the cluster is stopped.
func TestServer_Terminate_ReleasesDAX(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		stopped bool
	}{
		{name: "running"},
		{name: "stopped", stopped: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(t.Context(), daxStartBound)
			defer cancel()

			srv, err := gopherstack.StartDAX(ctx)
			require.NoError(t, err)

			conn, err := dialDAX(ctx, srv.DAXEndpoint)
			require.NoError(t, err)

			//nolint:errcheck // best-effort cleanup in defer
			defer func() { _ = conn.Close() }()

			if tt.stopped {
				srv.StopDAX(t)
			}

			require.NoError(t, srv.Terminate())
			assert.True(t, closedWithin(conn, daxClosedBound))

			var lc net.ListenConfig

			lis, err := lc.Listen(ctx, "tcp", srv.DAXEndpoint)
			require.NoError(t, err, "the port is free after Terminate")
			require.NoError(t, lis.Close())
		})
	}
}

func allTrue(n int) []bool {
	out := make([]bool, n)
	for i := range out {
		out[i] = true
	}

	return out
}
