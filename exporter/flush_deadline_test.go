package exporter_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// blockingExporter blocks in Export until its context ends while hang is set, and counts the events it was handed
// otherwise.
type blockingExporter struct {
	hang      atomic.Bool
	delivered atomic.Int64
	calls     atomic.Int64
}

func (*blockingExporter) IsBulk() bool { return true }

func (b *blockingExporter) Export(ctx context.Context, events []exporter.ExportableEvent) error {
	b.calls.Add(1)

	if b.hang.Load() {
		<-ctx.Done()

		return fmt.Errorf("blocked until the context ended: %w", ctx.Err())
	}

	b.delivered.Add(int64(len(events)))

	return nil
}

// TestDataExporter_FlushQueue_Deadline: a flush whose exporter hangs ends when the flush interval has passed, in
// the time of the clock of the test; the events stay queued, the next flush delivers them once, and the log follows
// the state: one WARN when flushes start to time out, one INFO when one ends clean.
func TestDataExporter_FlushQueue_Deadline(t *testing.T) {
	t.Parallel()

	const interval = 10 * time.Second

	synctest.Test(t, func(t *testing.T) {
		exp := &blockingExporter{}
		store := exporter.NewEventStore[*exporter.FeatureEvent](time.Hour)
		store.AddConsumer("c")

		defer store.Stop()

		logger, logs := slogutil.NewObserver(-8)
		consumer := exporter.NewDataExporter[*exporter.FeatureEvent](
			exporter.Config{
				Exporter: exp, FlushInterval: interval, Now: nil, MaxEventInMemory: 0, MaxQueuedEvents: 0, MaxBytes: 0,
				MaxFlushBackoff: 0,
			}, "c", store, logger)

		for range 5 {
			store.Add(probeEvent())
		}

		exp.hang.Store(true)

		for round := range 2 {
			began := time.Now()
			err := consumer.FlushQueue(t.Context())

			require.ErrorIs(t, err, context.DeadlineExceeded, "flush %d", round)
			assert.Equal(t, interval, time.Since(began), "the flush ends at its deadline, not before and not after")

			pending, countErr := store.GetPendingEventCount("c")
			require.NoError(t, countErr)
			assert.EqualValues(t, 5, pending, "the events stay queued")
		}

		assert.Equal(t, 1, logs.FilterMessageSnippet("flush attempts of the exporter time out").Len(),
			"one WARN for the run of timeouts")

		exp.hang.Store(false)

		require.NoError(t, consumer.FlushQueue(t.Context()))
		assert.EqualValues(t, 5, exp.delivered.Load(), "delivered once")

		pending, err := store.GetPendingEventCount("c")
		require.NoError(t, err)
		assert.Zero(t, pending)

		assert.Equal(t, 1, logs.FilterMessageSnippet("within their deadline again").Len(), "one INFO on recovery")
		assert.Equal(t, 1, logs.FilterMessageSnippet("flush attempts of the exporter time out").Len())
	})
}

// TestDataExporter_FlushQueue_CallerContext: a flush that the caller's context ends is no timeout: nothing is logged
// about deadlines.
func TestDataExporter_FlushQueue_CallerContext(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		exp := &blockingExporter{}
		store := exporter.NewEventStore[*exporter.FeatureEvent](time.Hour)
		store.AddConsumer("c")

		defer store.Stop()

		logger, logs := slogutil.NewObserver(-8)
		consumer := exporter.NewDataExporter[*exporter.FeatureEvent](
			exporter.Config{
				Exporter: exp, FlushInterval: time.Hour, Now: nil, MaxEventInMemory: 0, MaxQueuedEvents: 0, MaxBytes: 0,
				MaxFlushBackoff: 0,
			}, "c", store, logger)

		store.Add(probeEvent())
		exp.hang.Store(true)

		ctx, cancel := context.WithTimeout(logctx.With(t.Context(), logger), time.Second)
		defer cancel()

		err := consumer.FlushQueue(ctx)
		require.Error(t, err)

		assert.Zero(t, logs.FilterMessageSnippet("time out").Len())
	})
}
