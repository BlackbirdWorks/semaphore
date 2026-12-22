package events_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
)

// An InitialBackoff above the MaxBackoff is not refused by the pipeline (the bootstrap does that): the wait is capped
// by the maximum from the first retry on, so every wait is the same jittered share of MaxBackoff, as for an initial
// backoff that equals it.
func TestDispatcher_InitialBackoffAboveTheMaximumIsCapped(t *testing.T) {
	t.Parallel()

	const capped = 75 * time.Millisecond // half to all of 100 ms, with the fixed half of the test

	tests := []struct {
		name    string
		initial time.Duration
	}{
		{name: "equal to the maximum", initial: 100 * time.Millisecond},
		{name: "above the maximum", initial: 500 * time.Millisecond},
		{name: "far above the maximum", initial: time.Hour},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tim := newTimers(true)
			sink := &flaky{failFirst: 3}
			disp := newDispatcher(t, &events.DispatcherConfig{
				After: tim.after, Wait: tim.wait, Now: tim.now, Rand: halfRand, NewManager: storeManagers(),
			})
			require.NoError(t, disp.Start(context.Background()))

			expDef := events.NewExporterDef(&events.ExporterDefParams{
				Name:     "a",
				Kind:     kindFile,
				Identity: "v1",
				Exporter: sink,
				Closer:   nil,
				Config: exporter.Config{
					MaxBytes: 0, FlushInterval: time.Hour, MaxEventInMemory: 1000,
					Exporter:        nil,
					Now:             nil,
					MaxQueuedEvents: 0,
					MaxFlushBackoff: 0,
					RetryMaxElapsed: 0,
				},
			})
			expDef.Pipeline = events.Pipeline{Retry: events.RetryPolicy{
				MaxAttempts: 4, InitialBackoff: tt.initial, MaxBackoff: 100 * time.Millisecond,
			}}

			_, err := disp.Apply(context.Background(), []events.ExporterDef{expDef})
			require.NoError(t, err)

			for i := range 5 {
				require.True(t, disp.Collect(ev(i)))
			}

			_, err = disp.Shutdown(bounded(t))
			require.NoError(t, err)

			got := statusOf(t, new(disp.Status()), "a")
			assert.Equal(t, []time.Duration{capped, capped, capped}, tim.recorded())
			assert.Equal(t, int64(4), sink.calls.Load(), "the batch is exported by the last attempt")
			assert.Equal(t, uint64(5), got.Exported)
		})
	}
}
