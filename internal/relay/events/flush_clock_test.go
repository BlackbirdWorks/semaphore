package events_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// slowExporter lets time pass during the export: five seconds, while the system clock is set back an hour.
type slowExporter struct {
	control *clocktest.Control
}

func (*slowExporter) IsBulk() bool { return true }

func (s *slowExporter) Export(context.Context, []exporter.ExportableEvent) error {
	s.control.StepWall(-time.Hour)
	s.control.StepElapsed(5 * time.Second)

	return nil
}

// The duration of a flush is elapsed time: a step of the system clock during the call does not change it.
func TestFlushDuration_IgnoresASteppedSystemClock(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		disp := newDispatcher(t, &events.DispatcherConfig{})
		require.NoError(t, disp.Start(context.Background()))

		_, err := disp.Apply(context.Background(), []events.ExporterDef{
			events.NewExporterDef(&events.ExporterDefParams{
				Name:     "a",
				Kind:     kindFile,
				Identity: "v1",
				Exporter: &slowExporter{control: control},
				Closer:   nil,
				Config: exporter.Config{
					FlushInterval: time.Hour, MaxEventInMemory: 1000, Exporter: nil, Now: nil,
					MaxQueuedEvents: 0, MaxBytes: 0, MaxFlushBackoff: 0,
					RetryMaxElapsed: 0,
				},
			}),
		})
		require.NoError(t, err)
		require.True(t, disp.Collect(ev(1)))

		_, err = disp.Shutdown(bounded(t))
		require.NoError(t, err)

		status := disp.Status()
		got := statusOf(t, &status, "a")
		require.Equal(t, uint64(1), got.Flushes)
		assert.InDelta(t, 5.0, got.FlushSeconds, 1e-9)
	})
}
