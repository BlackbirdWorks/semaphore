package exporter_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/testhelpers"
)

// requireAccounted asserts the rule that holds after any interleaving: every event added to the store was either
// delivered to the consumer, counted dropped, or is still pending for it. No event is lost uncounted.
func requireAccounted(
	t *testing.T, store exporter.EventStore[*exporter.FeatureEvent], consumerID string, added, delivered int64,
) {
	t.Helper()

	counter, ok := store.(droppedCounter)
	require.True(t, ok)

	pending, err := store.GetPendingEventCount(consumerID)
	require.NoError(t, err)

	assert.Equal(t, added, delivered+counter.DroppedEvents()+pending,
		"added = delivered (%d) + dropped (%d) + pending (%d)", delivered, counter.DroppedEvents(), pending)
}

// TestEventStore_FailedBatchesNeverLoseAnEventUncounted: a consumer with a small limit exports batches that fail while
// producers keep adding. An Add may land right after a batch failed and before the store lets go of it; whatever the
// interleaving, the events given up are counted, so added = delivered + dropped + pending.
func TestEventStore_FailedBatchesNeverLoseAnEventUncounted(t *testing.T) {
	t.Parallel()

	const (
		producers = 4
		perProd   = 400
		limit     = 2
	)

	store := exporter.NewEventStoreWithLimit[*exporter.FeatureEvent](time.Hour, 0, nil)
	t.Cleanup(store.Stop)

	batches, ok := store.(batchProcessor)
	require.True(t, ok)

	limiter, ok := store.(interface {
		SetConsumerLimit(consumerID string, limit int64)
	})
	require.True(t, ok)

	store.AddConsumer("c")
	limiter.SetConsumerLimit("c", limit)

	var (
		delivered atomic.Int64
		calls     atomic.Int64
		producing sync.WaitGroup
		done      = make(chan struct{})
		flushed   = make(chan struct{})
	)

	flush := func(fail bool) {
		testhelpers.LogError(t, batches.ProcessPendingBatches(
			context.Background(), "c", 0, func(_ context.Context, batch []*exporter.FeatureEvent) error {
				if fail {
					return errBoom
				}

				delivered.Add(int64(len(batch)))

				return nil
			},
		))
	}

	go func() {
		defer close(flushed)

		for {
			select {
			case <-done:
				return
			default:
				flush(calls.Add(1)%3 != 0)
			}
		}
	}()

	for p := range producers {
		producing.Go(func() {
			for i := range perProd {
				store.Add(bytesEvent(fmt.Sprintf("p%d-%d", p, i)))
			}
		})
	}

	producing.Wait()
	close(done)
	<-flushed

	flush(false)

	requireAccounted(t, store, "c", producers*perProd, delivered.Load())
}
