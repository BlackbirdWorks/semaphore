package postgresqlretriever_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/retriever/postgresqlretriever"
	"github.com/blackbirdworks/semaphore/testhelpers/pgfake"
)

// While a pool for one database is being opened (a slow login), a call for another database and a call for the same
// database with a context that ends do not wait for the registry lock.
func TestPoolRegistry_SlowOpeningBlocksOnlyItsOwnURI(t *testing.T) {
	t.Parallel()

	slow, healthy := pgfake.New(t), pgfake.New(t)
	entered, release := make(chan struct{}, 8), make(chan struct{})

	slow.HoldStartup(func(ctx context.Context) error {
		entered <- struct{}{}

		select {
		case <-release:
		case <-ctx.Done():
		}

		return nil
	})

	registry := postgresqlretriever.NewPoolRegistry()
	opened := make(chan error, 1)

	go func() {
		_, err := registry.GetPool(t.Context(), uriOf(slow))
		opened <- err
	}()

	<-entered

	bound := time.After(30 * time.Second) // only the bound of a failing run

	other := make(chan error, 1)

	go func() {
		_, err := registry.GetPool(t.Context(), uriOf(healthy))
		if err == nil {
			registry.ReleasePool(t.Context(), uriOf(healthy))
		}

		other <- err
	}()

	select {
	case err := <-other:
		require.NoError(t, err)
	case <-bound:
		require.FailNow(t, "a call for another database waited for the slow opening")
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	waiter := make(chan error, 1)

	go func() {
		_, err := registry.GetPool(ctx, uriOf(slow))
		waiter <- err
	}()

	select {
	case err := <-waiter:
		require.ErrorIs(t, err, context.Canceled)
	case <-bound:
		require.FailNow(t, "a call with an ended context waited for the slow opening")
	}

	close(release)
	require.NoError(t, <-opened)
	registry.ReleasePool(t.Context(), uriOf(slow))
	assert.NotNil(t, registry)
}

func TestPoolRegistry_GetPool_InvalidURIRedactsCredentials(t *testing.T) {
	t.Parallel()

	secret := testsecret.Decode("Q0FOQVJZLXBnc3FsLXBhc3MtNGRmMQ==")
	registry := postgresqlretriever.NewPoolRegistry()

	_, err := registry.GetPool(t.Context(), "postgres://admin:"+secret+"@db.example.com:badport/flags")
	require.Error(t, err)
	assert.NotContains(t, err.Error(), secret)
	assert.ErrorContains(t, err, "invalid PostgreSQL URI")
}

// The last release of a URI closes its pool, and the close waits for the connections in use. Meanwhile a call for
// another URI does not wait for it (the lock is not held across the close), and the release ends when the connection
// comes back.
func TestPoolRegistry_ReleaseWaitsForConnectionsWithoutHoldingOtherURIs(t *testing.T) {
	t.Parallel()

	busy, healthy := pgfake.New(t), pgfake.New(t)
	registry := postgresqlretriever.NewPoolRegistry()

	pool, err := registry.GetPool(t.Context(), uriOf(busy))
	require.NoError(t, err)

	conn, err := pool.Acquire(t.Context())
	require.NoError(t, err)

	released := make(chan struct{})

	go func() {
		defer close(released)

		registry.ReleasePool(t.Context(), uriOf(busy))
	}()

	bound := time.After(30 * time.Second) // only the bound of a failing run

	// the pool refuses new connections once its close began: the release is inside the close from here on
	for {
		extra, acquireErr := pool.Acquire(t.Context())
		if acquireErr != nil {
			break
		}

		extra.Release()
	}

	other := make(chan error, 1)

	go func() {
		_, getErr := registry.GetPool(t.Context(), uriOf(healthy))
		if getErr == nil {
			registry.ReleasePool(t.Context(), uriOf(healthy))
		}

		other <- getErr
	}()

	select {
	case getErr := <-other:
		require.NoError(t, getErr)
	case <-bound:
		conn.Release() // lets the failing run end
		require.FailNow(t, "a call for another database waited for the close of a pool")
	}

	select {
	case <-released:
		require.FailNow(t, "the pool closed with a connection in use")
	default:
	}

	conn.Release()
	<-released
}
