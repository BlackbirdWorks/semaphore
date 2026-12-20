package valkeyexporter_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
)

// recovering is an exporter that takes the flag set c up again after its Nth export call: the outage of a failover.
type recovering struct {
	inner exporter.Exporter
	down  *atomic.Bool
	calls atomic.Int64
	until int64
}

func (r *recovering) IsBulk() bool { return r.inner.IsBulk() }

func (r *recovering) Export(ctx context.Context, batch []exporter.ExportableEvent) error {
	err := r.inner.Export(ctx, batch)

	if r.calls.Add(1) >= r.until {
		r.down.Store(false)
	}

	if err != nil {
		return fmt.Errorf("recovering: %w", err)
	}

	return nil
}

// TestExporter_Export_ShortOutageThroughTheManager: the retry of the manager (the defaults of a relay: 5 attempts,
// 200 ms first wait) calls Export for each attempt, so three failed attempts are less than a second. A flag set that
// is down for three attempts and then healthy, over the cap of the memory, must not lose its counts.
func TestExporter_Export_ShortOutageThroughTheManager(t *testing.T) {
	t.Parallel()

	out := newOutageEnv(t, 3, "c")
	out.sets["c"].Store(true)

	wrapped := &recovering{inner: out.exp, down: out.sets["c"], until: 3}

	// the clock of the exporter stays where it is: the attempts are all within the same instant, as in a real retry
	def := events.NewExporterDef(&events.ExporterDefParams{
		Name:     "usage",
		Kind:     bootstrap.ExporterValkey,
		Identity: "id",
		Exporter: wrapped,
		Closer:   nil,
		Config: exporter.Config{
			Exporter: nil, Now: nil, FlushInterval: time.Hour, MaxEventInMemory: 1 << 20, MaxQueuedEvents: 1 << 20,
			MaxBytes: 0, MaxFlushBackoff: 0, RetryMaxElapsed: 0,
		},
	})
	def.EventType = events.EventTypeUsage
	def.Pipeline = events.Pipeline{Retry: events.RetryPolicy{
		MaxAttempts: bootstrap.DefaultRetryAttempts, InitialBackoff: bootstrap.DefaultRetryInitialBackoff,
		MaxBackoff: bootstrap.DefaultRetryMaxBackoff, MaxElapsed: bootstrap.DefaultRetryMaxElapsed,
	}}

	immediate := make(chan time.Time)
	close(immediate)

	disp := events.NewDispatcher(&events.DispatcherConfig{
		After: func(time.Duration) (<-chan time.Time, func()) { return immediate, func() {} },
		Now:   now,
		Rand:  func() float64 { return 0.5 },
	})
	require.NoError(t, disp.Start(t.Context()))

	_, err := disp.Apply(t.Context(), []events.ExporterDef{def})
	require.NoError(t, err)

	for _, event := range tenOf("a", "b", "c") {
		require.True(t, disp.Collect(event))
	}

	_, err = disp.Shutdown(t.Context())
	require.NoError(t, err)

	assert.GreaterOrEqual(t, wrapped.calls.Load(), int64(4), "three failed attempts, then the one that passes")
	assert.Zero(t, out.exp.Dropped(), "a failover of three attempts loses nothing")
	assert.EqualValues(t, 10, out.read("a"))
	assert.EqualValues(t, 10, out.read("b"))
	assert.EqualValues(t, 10, out.read("c"))
}
