package retrievermanager_test

import (
	"context"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ctxRetriever reports the state of the context of each retrieval (nil: live) and, when block is set, holds the
// retrieval until its context ends or release is closed.
type ctxRetriever struct {
	seen    chan error
	release chan struct{}
	block   bool
}

func (r *ctxRetriever) Retrieve(ctx context.Context) ([]byte, error) {
	r.seen <- ctx.Err()

	if r.block {
		select {
		case <-ctx.Done():
			r.seen <- ctx.Err()

			return nil, fmt.Errorf("retrieve: %w", ctx.Err())
		case <-r.release:
		}
	}

	return []byte(singleFlagBody), nil
}

// TestManager_Polling_ContextOfThePoll: the retrievals of the background poll run on the context of the poll loop, not
// on the context Init was given. A startup context that is bounded, or that ends after Init returned, must not end
// the polls that come after it.
func TestManager_Polling_ContextOfThePoll(t *testing.T) {
	t.Parallel()

	r := &ctxRetriever{seen: make(chan error, 8)}
	ticker := newManualTicker()
	manager := newPollingManager(t, r, false, ticker.New)

	initCtx, endInit := context.WithCancel(t.Context())

	require.NoError(t, manager.Init(initCtx))
	require.NoError(t, <-r.seen, "the retrieval of Init")

	endInit() // the startup context ends: the relay is up, the poll goes on

	ticker.ticks <- time.Date(2025, 6, 15, 12, 0, 0, 0, time.UTC)

	assert.NoError(t, <-r.seen, "the retrieval of a poll after the startup context ended")

	require.NoError(t, manager.Shutdown(t.Context()))
}

// TestManager_StopPolling_EndsARetrievalInFlight: StopPolling and Shutdown end the context of a retrieval that is slow,
// so they return without waiting for it.
func TestManager_StopPolling_EndsARetrievalInFlight(t *testing.T) {
	t.Parallel()

	// a bubble: a stop that waits for a retrieval nobody ends is a deadlock of the bubble, which fails the test
	synctest.Test(t, func(t *testing.T) {
		r := &ctxRetriever{seen: make(chan error, 8), release: make(chan struct{})}
		ticker := newManualTicker()
		manager := newPollingManager(t, r, false, ticker.New)

		// Init retrieves once, with no block: the retriever blocks from the first poll on
		require.NoError(t, manager.Init(t.Context()))
		require.NoError(t, <-r.seen)

		r.block = true

		ticker.ticks <- time.Now()

		require.NoError(t, <-r.seen, "the poll started")

		manager.StopPolling()

		require.ErrorIs(t, <-r.seen, context.Canceled, "the retrieval was ended by the stop")
		require.NoError(t, manager.Shutdown(t.Context()))
	})
}
