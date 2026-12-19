package postgresqlretriever_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/retriever"
	"github.com/blackbirdworks/semaphore/retriever/postgresqlretriever"
	"github.com/blackbirdworks/semaphore/testhelpers/pgfake"
)

// A Shutdown that runs while Init opens the pool leaves no pool behind: the pool that Init got goes back to the
// registry, so its connections close, and the retriever stays shut down.
func TestRetriever_Init_ShutdownWhileOpening(t *testing.T) {
	t.Parallel()

	srv := pgfake.New(t)
	srv.Set("public", fakeTable)

	entered, release := make(chan struct{}, 8), make(chan struct{})

	srv.HoldStartup(func(ctx context.Context) error {
		entered <- struct{}{}

		select {
		case <-release:
		case <-ctx.Done():
		}

		return nil
	})

	r := &postgresqlretriever.Retriever{URI: uriOf(srv), Table: fakeTable, Pools: postgresqlretriever.NewPoolRegistry()}
	initDone := make(chan error, 1)

	go func() { initDone <- r.Init(t.Context(), nil) }()

	<-entered

	require.NoError(t, r.Shutdown(t.Context()))
	close(release)
	require.NoError(t, <-initDone)

	// the bound only ends the wait of a failing run: a pool that was kept keeps its connections
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	require.NoError(t, srv.AwaitNoConnections(ctx))

	_, err := r.Retrieve(t.Context())
	require.Error(t, err)
	assert.NotEqual(t, retriever.RetrieverReady, r.Status())
}
