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

// TestEventStoreWithByteLimit_RefusalLosesNothing: an event that is refused costs no consumer a delivery. An event
// larger than the whole limit is refused before any lagging consumer gives up its backlog, and an event that finds
// the oldest event held by a batch in flight is refused without moving a laggard past it (nothing would be freed).
func TestEventStoreWithByteLimit_RefusalLosesNothing(t *testing.T) {
	t.Parallel()

	const eventSize = 10

	newStore := func(t *testing.T) exporter.EventStore[*exporter.FeatureEvent] {
		t.Helper()

		store := exporter.NewEventStoreWithByteLimit[*exporter.FeatureEvent](time.Hour, 0, 3*eventSize, nil)
		t.Cleanup(store.Stop)
		store.SetSizer(func(event *exporter.FeatureEvent) int {
			if event.Key == "huge" {
				return 4 * eventSize
			}

			return eventSize
		})

		return store
	}

	consumeAll := func(t *testing.T, store exporter.EventStore[*exporter.FeatureEvent], id string) {
		t.Helper()

		require.NoError(t, store.ProcessPendingEvents(context.Background(), id,
			func(context.Context, []*exporter.FeatureEvent) error { return nil }))
		store.CleanQueue()
	}

	t.Run("event larger than the limit", func(t *testing.T) {
		t.Parallel()

		store := newStore(t)
		store.AddConsumer("healthy")
		store.AddConsumer("stuck")

		store.Add(bytesEvent("a"))
		store.Add(bytesEvent("b"))
		consumeAll(t, store, "healthy")

		store.Add(bytesEvent("huge"))

		pending, err := store.GetPendingEventCount("stuck")
		require.NoError(t, err)

		assert.Equal(t, int64(2), pending, "the backlog of the lagging consumer is intact")
		assert.Equal(t, int64(1), store.DroppedEvents(), "the event is counted once, as an overflow")
	})

	t.Run("oldest event held by a batch in flight", func(t *testing.T) {
		t.Parallel()

		store := newStore(t)
		store.AddConsumer("healthy")
		store.AddConsumer("exporting")
		store.AddConsumer("behind")

		for _, key := range []string{"a", "b", "c"} {
			store.Add(bytesEvent(key))
		}

		consumeAll(t, store, "healthy")

		added := false

		err := store.ProcessPendingBatches(context.Background(), "exporting", eventSize,
			func(context.Context, []*exporter.FeatureEvent) error {
				if !added {
					added = true

					store.Add(bytesEvent("d"))
				}

				return nil
			})
		require.NoError(t, err)

		pending, err := store.GetPendingEventCount("behind")
		require.NoError(t, err)

		assert.Equal(t, int64(3), pending, "the lagging consumer kept its three events")
		assert.Equal(t, int64(1), store.DroppedEvents(), "only the refused event is lost")
	})
}

func TestEventStore_PendingBytes_TracksOffsets(t *testing.T) {
	t.Parallel()

	sized := func(t *testing.T, maxEvents, maxBytes int64) exporter.EventStore[*exporter.FeatureEvent] {
		t.Helper()

		store := exporter.NewEventStoreWithByteLimit[*exporter.FeatureEvent](time.Hour, maxEvents, maxBytes, nil)
		t.Cleanup(store.Stop)
		store.SetSizer(func(event *exporter.FeatureEvent) int { return len(event.Key) })

		return store
	}

	t.Run("partial batch flush then full flush", func(t *testing.T) {
		t.Parallel()

		store := sized(t, 0, 0)
		store.AddConsumer("c")
		store.Add(bytesEvent("aa"))
		store.Add(bytesEvent("bbb"))
		store.Add(bytesEvent("cccc"))

		assert.Equal(t, int64(9), store.PendingBytes("c"))

		stopAfterFirst := false

		err := store.ProcessPendingBatches(context.Background(), "c", 2,
			func(context.Context, []*exporter.FeatureEvent) error {
				if stopAfterFirst {
					return assert.AnError
				}

				stopAfterFirst = true

				return nil
			})
		require.ErrorIs(t, err, assert.AnError)
		assert.Equal(t, int64(7), store.PendingBytes("c"))

		require.NoError(t, store.ProcessPendingEvents(context.Background(), "c",
			func(context.Context, []*exporter.FeatureEvent) error { return nil }))
		assert.Equal(t, int64(0), store.PendingBytes("c"))

		store.CleanQueue()
		assert.Equal(t, int64(0), store.PendingBytes("c"))
	})

	t.Run("laggard eviction and consumer limit skip", func(t *testing.T) {
		t.Parallel()

		store := sized(t, 3, 0)
		store.AddConsumer("fast")
		store.AddConsumer("slow")
		store.AddConsumer("capped")
		store.SetConsumerLimit("capped", 2)

		store.Add(bytesEvent("1"))
		store.Add(bytesEvent("22"))
		store.Add(bytesEvent("333"))

		assert.Equal(t, int64(6), store.PendingBytes("slow"))
		assert.Equal(t, int64(5), store.PendingBytes("capped"), "oldest event skipped by consumer limit")

		require.NoError(t, store.ProcessPendingEvents(context.Background(), "fast",
			func(context.Context, []*exporter.FeatureEvent) error { return nil }))
		assert.Equal(t, int64(0), store.PendingBytes("fast"))

		store.Add(bytesEvent("4444"))
		assert.Equal(t, int64(9), store.PendingBytes("slow"), "oldest event evicted from slow laggard")
		assert.Equal(t, int64(7), store.PendingBytes("capped"), "capped keeps newest two events")
		assert.Equal(t, int64(4), store.PendingBytes("fast"))
	})

	t.Run("duplicate consumer resets pending bytes", func(t *testing.T) {
		t.Parallel()

		store := sized(t, 0, 0)
		store.AddConsumer("c")
		store.Add(bytesEvent("12345"))
		assert.Equal(t, int64(5), store.PendingBytes("c"))

		store.AddConsumer("c")
		assert.Equal(t, int64(0), store.PendingBytes("c"))
	})
}
