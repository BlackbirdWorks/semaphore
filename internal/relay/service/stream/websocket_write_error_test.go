package stream_test

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/notifier"
)

const (
	// shutdownRaceRounds and shutdownRaceClients size the shutdown race below: every client is one try at the window,
	// and the code before the fix loses it in a few rounds, so the test fails there on every run in well under two
	// seconds.
	shutdownRaceRounds  = 400
	shutdownRaceClients = 64
)

// A write that fails while more messages wait for the client closes the connection once and removes the client on the
// plain write-error path (the service stays open), and a service that closes after the failure leaves nothing behind.
func TestWebsocketWriteErrorWithQueuedMessagesClosesAndEmptiesTheHub(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		closeSvc  bool
		wantConns int
	}{
		{name: "service stays open", wantConns: 0},
		{name: "service closes after the failure", closeSvc: true, wantConns: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewWebsocketBroker(stream.WithWebsocketWriters(1))

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = svc.Close(context.Background()) })

			conn := newMockConn()
			conn.gate = make(chan struct{})
			conn.failWith = errErrorWebsocketConnection
			svc.Register(conn, setA)

			// the first message is in the write, the second waits behind it
			svc.BroadcastFlagChanges(setA, notifier.DiffCache{})
			svc.BroadcastFlagChanges(setA, notifier.DiffCache{})
			close(conn.gate)

			waitIdle(t, svc)

			if tt.closeSvc {
				require.NoError(t, svc.Close(context.Background()))
			}

			assert.Equal(t, int64(1), conn.closes.Load(), "the failed connection is closed once")
			assert.Equal(t, tt.wantConns, svc.Connections())
			assert.Zero(t, svc.Stats().Pending)
		})
	}
}

// A write that fails while the service shuts down never leaks the connection: it is closed at least once (shutdown may
// close it a second time, which is safe) and the client is gone. This is a loop because the window is inside serve,
// between the writer releasing the client lock and settle, and no gate reaches it.
func TestWebsocketWriteErrorRacingShutdownClosesTheConnection(t *testing.T) {
	t.Parallel()

	for round := range shutdownRaceRounds {
		svc := stream.NewWebsocketBroker(stream.WithWebsocketWriters(shutdownRaceClients))
		conns := make([]*mockConn, shutdownRaceClients)

		for i := range conns {
			conns[i] = newMockConn()
			conns[i].gate = make(chan struct{})
			conns[i].failWith = errErrorWebsocketConnection
			svc.Register(conns[i], setA)
		}

		// the first message of every client is in the write, the second waits behind it
		svc.BroadcastFlagChanges(setA, notifier.DiffCache{})
		svc.BroadcastFlagChanges(setA, notifier.DiffCache{})

		// the gates open one after the other while the shutdown runs
		var wg sync.WaitGroup

		wg.Go(func() {
			for _, conn := range conns {
				close(conn.gate)
			}
		})

		closeBounded(t, svc, func() {})
		wg.Wait()

		for i, conn := range conns {
			require.GreaterOrEqual(
				t, conn.closes.Load(), int64(1), "round %d client %d: the connection is closed", round, i,
			)
		}

		require.Zero(t, svc.Connections(), "round %d: the clients are gone", round)
	}
}
