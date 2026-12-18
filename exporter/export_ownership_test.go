package exporter_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/testhelpers/mock"
)

var errReverseOnce = errors.New("fails once")

// reversingExporter reverses the slice it is given in place and fails on its first call, as an exporter that sorts
// its batch may; it records the keys of every batch as they arrived.
type reversingExporter struct {
	seen  [][]string
	calls int
	mu    sync.Mutex
}

func (*reversingExporter) IsBulk() bool { return true }

func (r *reversingExporter) Export(_ context.Context, events []exporter.ExportableEvent) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	keys := make([]string, 0, len(events))
	for _, event := range events {
		keys = append(keys, event.GetKey())
	}

	r.seen = append(r.seen, keys)
	r.calls++

	slices.Reverse(events)

	if r.calls == 1 {
		return errReverseOnce
	}

	return nil
}

// TestExportedSliceIsTheExporters: whatever the store, an exporter that reorders its batch and fails once gets the
// same events in the same order on the retry.
func TestExportedSliceIsTheExporters(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		store    func() exporter.EventStore[exporter.ExportableEvent]
		maxBytes int64
	}{
		{"mock store", mock.NewEventStore[exporter.ExportableEvent], 0},
		{"mock store in batches", mock.NewEventStore[exporter.ExportableEvent], 1 << 20},
		{
			"memory store",
			func() exporter.EventStore[exporter.ExportableEvent] {
				return exporter.NewEventStore[exporter.ExportableEvent](time.Hour)
			},
			0,
		},
		{
			"memory store in batches",
			func() exporter.EventStore[exporter.ExportableEvent] {
				return exporter.NewEventStore[exporter.ExportableEvent](time.Hour)
			},
			1 << 20,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := tt.store()
			t.Cleanup(store.Stop)

			rev := &reversingExporter{}
			de := exporter.NewDataExporter[exporter.ExportableEvent](exporter.Config{
				Exporter:         rev,
				MaxBytes:         tt.maxBytes,
				Now:              nil,
				FlushInterval:    0,
				MaxEventInMemory: 0,
				MaxQueuedEvents:  0,
				MaxFlushBackoff:  0,
				RetryMaxElapsed:  0,
			}, "reverse", store, nil)

			store.AddConsumer("reverse")

			for _, key := range []string{"a", "b", "c"} {
				store.Add(&exporter.FeatureEvent{Key: key})
			}

			require.Error(t, de.FlushQueue(t.Context()))
			require.NoError(t, de.FlushQueue(t.Context()))

			rev.mu.Lock()
			defer rev.mu.Unlock()

			require.Len(t, rev.seen, 2)
			assert.Equal(t, []string{"a", "b", "c"}, rev.seen[0])
			assert.Equal(t, []string{"a", "b", "c"}, rev.seen[1])
		})
	}
}
