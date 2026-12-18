package exporter_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
)

// TestEventStore_InFlightBatchIsAccountedOnce: whatever the limit does while a batch is exported, and whether the
// batch succeeds or fails, every event is delivered, counted as dropped or still pending, exactly once.
func TestEventStore_InFlightBatchIsAccountedOnce(t *testing.T) {
	t.Parallel()

	const eventSize = 10

	tests := []struct {
		name          string
		batched       bool
		fail          bool
		maxBytes      int64
		limit         int64
		initial       int
		during        int
		wantDelivered int
		wantDropped   int64
		wantPending   int64
	}{
		{
			name: "batches, failed batch passed by the limit", batched: true, fail: true, maxBytes: 2 * eventSize,
			limit: 4, initial: 4, during: 10, wantDelivered: 0, wantDropped: 2 + 8, wantPending: 4,
		},
		{
			name: "batches, failed batch kept for the retry", batched: true, fail: true, maxBytes: 2 * eventSize,
			limit: 4, initial: 4, during: 0, wantDelivered: 0, wantDropped: 0, wantPending: 4,
		},
		{
			name: "batches, delivered batch passed by the limit", batched: true, maxBytes: 2 * eventSize,
			limit: 4, initial: 4, during: 10, wantDelivered: 2, wantDropped: 8, wantPending: 4,
		},
		{
			name: "events, delivered while the limit is crossed", limit: 4, initial: 4, during: 4,
			wantDelivered: 4, wantDropped: 0, wantPending: 4,
		},
		{
			name: "events, delivered while far over the limit", limit: 4, initial: 4, during: 10,
			wantDelivered: 4, wantDropped: 6, wantPending: 4,
		},
		{
			name: "events, failed while the limit is crossed", fail: true, limit: 4, initial: 4, during: 10,
			wantDelivered: 0, wantDropped: 4 + 6, wantPending: 4,
		},
		{
			name: "events, failed and kept for the retry", fail: true, limit: 4, initial: 4, during: 0,
			wantDelivered: 0, wantDropped: 0, wantPending: 4,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := exporter.NewEventStoreWithLimit[*exporter.FeatureEvent](time.Hour, 0, nil)
			t.Cleanup(store.Stop)

			store.SetSizer(func(*exporter.FeatureEvent) int { return eventSize })
			store.AddConsumer("c")
			store.SetConsumerLimit("c", tt.limit)

			for i := range tt.initial {
				store.Add(bytesEvent(fmt.Sprintf("a%d", i)))
			}

			delivered, err := exportWithEventsDuring(store, tt.batched, tt.fail, tt.maxBytes, tt.during)
			if tt.fail {
				require.ErrorIs(t, err, errBoom)
			} else {
				require.NoError(t, err)
			}

			pending, pendingErr := store.GetPendingEventCount("c")
			require.NoError(t, pendingErr)

			dropped := store.DroppedEvents()

			assert.Equal(t, tt.wantDelivered, delivered)
			assert.Equal(t, tt.wantDropped, dropped)
			assert.Equal(t, tt.wantPending, pending)
			assert.Equal(t, int64(tt.initial+tt.during), int64(delivered)+dropped+pending,
				"every event is delivered, dropped or pending, once")
		})
	}
}

// exportWithEventsDuring exports the pending events of the consumer "c" (in batches of at most maxBytes when batched)
// and adds the events given while the first batch is out. The export fails when fail is set. It returns the number
// of events that the exporter took and the error of the export.
func exportWithEventsDuring(
	store exporter.EventStore[*exporter.FeatureEvent], batched, fail bool, maxBytes int64, during int,
) (int, error) {
	delivered, added := 0, false

	process := func(_ context.Context, batch []*exporter.FeatureEvent) error {
		if !added {
			added = true

			for i := range during {
				store.Add(bytesEvent(fmt.Sprintf("d%d", i)))
			}
		}

		if fail {
			return errBoom
		}

		delivered += len(batch)

		return nil
	}

	var err error
	if batched {
		err = store.ProcessPendingBatches(context.Background(), "c", maxBytes, process)
	} else {
		err = store.ProcessPendingEvents(context.Background(), "c", process)
	}

	if err != nil {
		return delivered, fmt.Errorf("process pending events: %w", err)
	}

	return delivered, nil
}
