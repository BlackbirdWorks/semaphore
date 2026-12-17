package postgresqlretriever_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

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
