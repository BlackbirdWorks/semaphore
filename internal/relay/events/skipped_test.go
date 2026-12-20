package events_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
)

// skipper is an exporter that skips the first event of every batch it gets (as an exporter does with an event that is
// too large) and fails its first failFirst calls after it reported the skip.
type skipper struct {
	failFirst int
	calls     atomic.Int64
	delivered atomic.Int64
}

func (*skipper) IsBulk() bool { return true }

func (s *skipper) Export(ctx context.Context, batch []exporter.ExportableEvent) error {
	call := int(s.calls.Add(1))

	exporter.ReportSkipped(ctx, 1)

	if call <= s.failFirst {
		return assert.AnError
	}

	s.delivered.Add(int64(len(batch) - 1))

	return nil
}

// An event that an exporter skipped is counted as skipped, once, however often the batch is tried again, and it is
// not counted as exported.
func TestDispatcher_SkippedEventsAreCounted(t *testing.T) {
	t.Parallel()

	retry := events.RetryPolicy{
		MaxAttempts: 4, InitialBackoff: 100 * time.Millisecond, MaxBackoff: 150 * time.Millisecond,
	}

	tests := []struct {
		name          string
		failFirst     int
		wantExported  uint64
		wantSkipped   uint64
		wantDelivered int64
	}{
		{name: "no failure", wantExported: 4, wantSkipped: 1, wantDelivered: 4},
		{name: "two failed attempts first", failFirst: 2, wantExported: 4, wantSkipped: 1, wantDelivered: 4},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sink := &skipper{failFirst: tt.failFirst}
			disp := newDispatcher(t, &events.DispatcherConfig{
				After: newTimers(
					true,
				).after,
				Wait:       newTimers(true).wait,
				Now:        newTimers(true).now,
				Rand:       halfRand,
				NewManager: storeManagers(),
			})
			require.NoError(t, disp.Start(context.Background()))

			expDef := events.NewExporterDef(&events.ExporterDefParams{
				Name: "a", Kind: kindFile, Identity: "v1", Exporter: sink,
				Config: exporter.Config{
					FlushInterval: time.Hour, MaxEventInMemory: 1000, Exporter: nil, Now: nil, MaxQueuedEvents: 0,
					MaxBytes: 0, MaxFlushBackoff: 0, RetryMaxElapsed: 0,
				},
			})
			expDef.Pipeline = events.Pipeline{Retry: retry}

			_, err := disp.Apply(context.Background(), []events.ExporterDef{expDef})
			require.NoError(t, err)

			for i := range 5 {
				require.True(t, disp.Collect(ev(i)))
			}

			_, err = disp.Shutdown(bounded(t))
			require.NoError(t, err)

			got := statusOf(t, new(disp.Status()), "a")
			assert.Equal(t, tt.wantExported, got.Exported)
			assert.Equal(t, tt.wantSkipped, got.Dropped.Skipped)
			assert.Equal(t, tt.wantDelivered, sink.delivered.Load())
			assert.Equal(t, got.Handed, got.Exported+got.Dropped.Total(), "every event is exported or counted once")
			assert.Zero(t, got.Queued)
		})
	}
}
