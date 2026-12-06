package events_test

import (
	"context"
	"net"
	"os"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
)

// An open that fails after its client exists disconnects the client: the server accepts the connection of the client
// and never answers, the context of the open ends once the client dialled, and the socket must be closed from the
// client side (as for the PostgreSQL pool).
func TestUsageSource_MongoOpenFailureDisconnectsTheClient(t *testing.T) {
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

	buildURI := "mongodb://" + listener.Addr().String() + "/?directConnection=true&serverSelectionTimeoutMS=2000"
	current.Store(&buildURI)

	opts := bootstrap.LoadOptions{
		LookupEnv: func(name string) (string, bool) {
			if name != envMongoURI {
				return "", false
			}

			return *current.Load(), true
		},
		ReadFile: func(string) ([]byte, error) { return nil, os.ErrNotExist },
	}

	cfg, err := bootstrap.Parse([]byte(mongoConnections+
		"exporters:\n  e: {kind: mongodb, connection: db, eventType: usage}\n"), nil, opts)
	require.NoError(t, err)

	built, err := events.Builder{Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
	require.NoError(t, err)
	require.NotNil(t, built[0].Usage)

	t.Cleanup(func() { assert.NoError(t, built[0].Closer.Close()) })

	// the secret now names another server, which nothing listens on
	later := mongoURI
	current.Store(&later)

	accepted := make(chan struct{})

	go func() {
		conn, acceptErr := listener.Accept()
		if acceptErr == nil {
			close(accepted)

			_ = conn.Close()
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
