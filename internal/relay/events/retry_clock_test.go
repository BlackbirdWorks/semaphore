package events_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

var errDown = errors.New("the destination is down")

// failingExporter fails every export, and at each one the system clock is set back an hour while an hour passes.
type failingExporter struct {
	control *clocktest.Control
	calls   atomic.Int64
}

func (*failingExporter) IsBulk() bool { return true }

func (f *failingExporter) Export(context.Context, []exporter.ExportableEvent) error {
	f.calls.Add(1)
	f.control.StepWall(-time.Hour)
	f.control.StepElapsed(time.Hour)

	return errDown
}

// The time budget of a retry (MaxElapsed) is elapsed time: with no clock injected, an hour that passes ends it, and
// the system clock that is set back an hour does not give it more time.
func TestDispatcher_DefaultClockRetryBudgetFollowsElapsedTime(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		sink := &failingExporter{control: control}
		disp := newDispatcher(t, &events.DispatcherConfig{})
		require.NoError(t, disp.Start(context.Background()))

		def := events.NewExporterDef(&events.ExporterDefParams{
			Name:     "a",
			Kind:     kindFile,
			Identity: "v1",
			Exporter: sink,
			Closer:   nil,
			Config: exporter.Config{
				FlushInterval: time.Hour, MaxEventInMemory: 1000, Exporter: nil, Now: nil,
				MaxQueuedEvents: 0, MaxBytes: 0, MaxFlushBackoff: 0,
				RetryMaxElapsed: 0,
			},
		})
		def.Pipeline = events.Pipeline{Retry: events.RetryPolicy{
			Drop: true, MaxAttempts: 5, InitialBackoff: time.Millisecond, MaxBackoff: time.Millisecond,
			MaxElapsed: 10 * time.Minute,
		}}

		_, err := disp.Apply(context.Background(), []events.ExporterDef{def})
		require.NoError(t, err)
		require.True(t, disp.Collect(ev(1)))

		_, err = disp.Shutdown(bounded(t))
		require.NoError(t, err)

		assert.Equal(t, int64(1), sink.calls.Load(), "an hour of elapsed time is over the budget of ten minutes")
	})
}
