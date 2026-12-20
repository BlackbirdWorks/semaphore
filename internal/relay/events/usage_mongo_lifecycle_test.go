package events_test

import (
	"context"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
)

// openBound is what a failed open may take at most: the bound of the disconnect, with room to spare. The connect
// timeout of the client is far above it.
const openBound = 20 * time.Second

// An open that fails after its client exists disconnects the client: the server accepts the connection of the client
// and never answers, the context of the open ends once the client dialled, and the socket must be closed from the
// client side (as for the PostgreSQL pool). The driver ends a monitor that is in the middle of a handshake only when
// its connect timeout ends (the monitor's socket is the one the server sees), so the URI has a short one: the next test
// pins what the open itself waits for with a long one.
func TestUsageSource_MongoOpenFailureDisconnectsTheClient(t *testing.T) {
	t.Parallel()

	server := startStallServer(t)
	source := openMongoSource(t, "mongodb://"+server.addr+"/?directConnection=true&serverSelectionTimeoutMS=60000"+
		"&connectTimeoutMS=5000")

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

// The open dials the URI that the build resolved, not a second read of the secret: a URI that changes between the
// build and the first read does not move the reads to another database.
func TestUsageSource_MongoReaderDialsBuildTimeURI(t *testing.T) {
	t.Parallel()

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, listener.Close()) })

	var current atomic.Pointer[string]

	buildURI := "mongodb://" + listener.Addr().String() + "/?directConnection=true&serverSelectionTimeoutMS=2000" +
		"&connectTimeoutMS=2000"
	current.Store(&buildURI)

	opts := bootstrap.LoadOptions{
		LookupEnv: func(name string) (string, bool) {
			if name != envMongoURI {
				return "", false
			}

			return *current.Load(), true
		},
		ReadFile:           func(string) ([]byte, error) { return nil, os.ErrNotExist },
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}

	cfg, err := bootstrap.Parse([]byte(mongoConnections+
		"exporters:\n  e: {kind: mongodb, connection: db, eventType: usage}\n"), nil, opts)
	require.NoError(t, err)

	built, err := events.Builder{Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
	require.NoError(t, err)
	require.NotNil(t, built[0].Usage)

	t.Cleanup(func() { assert.NoError(t, built[0].Closer.Close()) })

	// the secret now names another server, which nothing listens on
	later := mongoURI()
	current.Store(&later)

	accepted := make(chan struct{})

	go func() {
		conn, acceptErr := listener.Accept()
		if acceptErr == nil {
			close(accepted)

			assert.NoError(t, conn.Close())
		}
	}()

	_, _, err = built[0].Usage.Open(t.Context())
	require.Error(t, err, "the listener is not a database")

	wait, stop := context.WithTimeout(t.Context(), closeBound)
	defer stop()

	select {
	case <-accepted:
	case <-wait.Done():
		require.NoError(t, wait.Err(), "the reader did not dial the URI of the build")
	}
}

// A failed open does not wait for the connect timeout of the client. The driver's Disconnect does not honour its
// context while the monitor of a server that never answers is in the middle of a handshake (it waited the whole 60
// seconds of connectTimeoutMS=60000 when the cancel came before the monitor listened for it), so the open bounds the
// wait itself: shutdown and reload do not hang on a stalled server.
func TestUsageSource_MongoOpenFailureDoesNotWaitForTheConnectTimeout(t *testing.T) {
	t.Parallel()

	server := startStallServer(t)
	source := openMongoSource(t, "mongodb://"+server.addr+"/?directConnection=true&serverSelectionTimeoutMS=60000"+
		"&connectTimeoutMS=60000")

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	go func() {
		select {
		case <-server.accepted:
			cancel()
		case <-ctx.Done():
		}
	}()

	returned := make(chan error, 1)

	go func() {
		_, _, err := source.Open(ctx)
		returned <- err
	}()

	wait, stop := context.WithTimeout(t.Context(), openBound)
	defer stop()

	select {
	case err := <-returned:
		require.ErrorIs(t, err, context.Canceled)
	case <-wait.Done():
		require.Fail(t, "the failed open waited for the connect timeout of the client", "waited %s", openBound)
	}
}
