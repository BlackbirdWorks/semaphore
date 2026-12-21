package events_test

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

// closeBound bounds the wait for the pool to close a socket.
const closeBound = 30 * time.Second

// stallServer listens on a local port and never answers: every client that connects is told apart by two channels,
// accepted (it connected) and gone (it closed its end).
type stallServer struct {
	accepted chan struct{}
	gone     chan struct{}
	addr     string
}

func startStallServer(t *testing.T) *stallServer {
	t.Helper()

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	server := &stallServer{
		accepted: make(chan struct{}, 8), gone: make(chan struct{}, 8), addr: listener.Addr().String(),
	}

	t.Cleanup(func() { assert.NoError(t, listener.Close()) })

	go func() {
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}

			server.accepted <- struct{}{}

			// a client that is still in the middle of its handshake when the test ends (the driver of MongoDB waits for
			// its connect timeout, a minute in the tests that pin the bound of the open) is cut off here, so that
			// nothing of the client outlives the test
			//nolint:errcheck // best-effort cleanup in test teardown
			cutOff := context.AfterFunc(t.Context(), func() { _ = conn.Close() })

			go func() {
				// reads the start-up message, answers nothing, ends when the client closes or the test ends
				//nolint:errcheck // drains response body for connection reuse in test
				_, _ = io.Copy(io.Discard, conn)

				cutOff()

				//nolint:errcheck // best-effort cleanup in test teardown
				_ = conn.Close()

				server.gone <- struct{}{}
			}()
		}
	}()

	return server
}

// An open that ends while its pool is still connecting closes the pool: the connection that the pool was making is
// closed, not kept in a pool that nobody owns. The server connects the socket and never answers, the open's context
// ends once the pool dialled, and the socket must be closed from the client side.
func TestUsageSource_PostgresOpenFailureClosesThePool(t *testing.T) {
	t.Parallel()

	server := startStallServer(t)
	source := openPostgresSource(
		t,
		"postgres://usr:"+testsecret.Decode("cHc=")+"@"+server.addr+"/db?sslmode=disable&connect_timeout=60",
	)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	go func() {
		select {
		case <-server.accepted:
			cancel()
		case <-ctx.Done():
		}
	}()

	reader, closer, err := source.Open(ctx)
	require.ErrorIs(t, err, context.Canceled)
	assert.Nil(t, reader)
	assert.Nil(t, closer)

	wait, stop := context.WithTimeout(t.Context(), closeBound)
	defer stop()

	select {
	case <-server.gone:
	case <-wait.Done():
		assert.Fail(t, "the failed open left its connection open", "waited %s", closeBound)
	}
}
