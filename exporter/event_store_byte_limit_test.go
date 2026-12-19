package exporter_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
)

// TestNewEventStoreWithByteLimit: the store never keeps more than its byte limit; an event that does not fit is
// dropped and counted, the ones consumed make room again, and an event larger than the whole limit is dropped and
// counted even in an empty store.
func TestNewEventStoreWithByteLimit(t *testing.T) {
	t.Parallel()

	one := int64(exporter.EventSize(bytesEvent(firstFlagKey)))

	tests := []struct {
		name         string
		limit        int64
		added        int
		consumeFirst bool
		wantPending  int64
		wantDropped  int64
	}{
		{name: "all fit", limit: 10 * one, added: 10, wantPending: 10 * one},
		{name: "one over", limit: 10 * one, added: 11, wantPending: 10 * one, wantDropped: 1},
		{name: "far over", limit: 10 * one, added: 1000, wantPending: 10 * one, wantDropped: 990},
		{
			name:        "event larger than the limit in an empty store",
			limit:       one / 2,
			added:       3,
			wantPending: 0,
			wantDropped: 3,
		},
		{name: "consumed events make room", limit: 10 * one, added: 20, consumeFirst: true,
			wantPending: 10 * one, wantDropped: 0},
		{name: "no limit", limit: 0, added: 1000, wantPending: 1000 * one},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := exporter.NewEventStoreWithByteLimit[*exporter.FeatureEvent](time.Hour, 0, tt.limit, nil)
			t.Cleanup(store.Stop)
			store.SetSizer(func(event *exporter.FeatureEvent) int { return exporter.EventSize(event) })
			store.AddConsumer("c")

			add := tt.added
			if tt.consumeFirst {
				add = 10
			}

			for range add {
				store.Add(bytesEvent(firstFlagKey))
			}

			if tt.consumeFirst {
				require.NoError(t, store.ProcessPendingEvents(context.Background(), "c",
					func(context.Context, []*exporter.FeatureEvent) error { return nil }))
				store.CleanQueue()

				for range tt.added - add {
					store.Add(bytesEvent(firstFlagKey))
				}
			}

			assert.Equal(t, tt.wantPending, store.PendingBytes("c"))
			assert.Equal(t, tt.wantDropped, store.DroppedEvents())
		})
	}
}

// TestEventStoreWithByteLimit_LaggardGivesWay: a consumer that is behind gives up its oldest events under byte
// pressure, as under the limit of the count, so the healthy consumer keeps receiving; HeldBytes counts an event once.
func TestEventStoreWithByteLimit_LaggardGivesWay(t *testing.T) {
	t.Parallel()

	one := int64(exporter.EventSize(bytesEvent(firstFlagKey)))

	store := exporter.NewEventStoreWithByteLimit[*exporter.FeatureEvent](time.Hour, 0, 3*one, nil)
	t.Cleanup(store.Stop)
	store.SetSizer(func(event *exporter.FeatureEvent) int { return exporter.EventSize(event) })
	store.AddConsumer("healthy")
	store.AddConsumer("stuck")

	var delivered int

	for range 10 {
		store.Add(bytesEvent(firstFlagKey))
		require.NoError(t, store.ProcessPendingEvents(context.Background(), "healthy",
			func(_ context.Context, events []*exporter.FeatureEvent) error {
				delivered += len(events)

				return nil
			}))
		store.CleanQueue()
	}

	assert.Equal(t, 10, delivered, "the healthy consumer receives every event")
	assert.LessOrEqual(t, store.HeldBytes(), 3*one, "an event held for one consumer is counted once")
	assert.Equal(t, int64(7), store.DroppedEvents(), "the stuck consumer gave up the events that did not fit")
}
