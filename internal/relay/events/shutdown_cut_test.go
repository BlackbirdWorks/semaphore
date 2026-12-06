package events_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
)

var errBackendDown = errors.New("backend down")

// answerExporter answers every Export call at once, with the error it holds.
type answerExporter struct {
	err error
}

func (*answerExporter) IsBulk() bool { return true }

func (a *answerExporter) Export(context.Context, []exporter.ExportableEvent) error { return a.err }

// drainOf collects ten events into one exporter that flushes at flushAt events, and shuts the dispatcher down under the
// context that shutdownCtx makes, once the flush of flushing (when set) is in flight. It returns the result
// of the drain.
func drainOf(
	t *testing.T, backend exporter.Exporter, drainTimeout time.Duration, flushAt int,
	shutdownCtx func(t *testing.T) context.Context, flushing <-chan struct{},
) events.DrainResult {
	t.Helper()

	newManager, tap := tapped()
	disp := newDispatcher(t, &events.DispatcherConfig{NewManager: newManager, DrainTimeout: drainTimeout})
	require.NoError(t, disp.Start(t.Context()))

	_, err := disp.Apply(t.Context(), []events.ExporterDef{
		events.NewExporterDef("a", "file", "v1", backend, nil, exporter.Config{
			FlushInterval:    time.Hour,
			MaxEventInMemory: int64(flushAt),
			Exporter:         nil,
			Now:              nil,
			MaxQueuedEvents:  0,
			MaxBytes:         0,
			MaxFlushBackoff:  0,
		}),
	})
	require.NoError(t, err)

	for i := range 10 {
		require.True(t, disp.Collect(ev(i)))
	}

	for range 10 {
		await(t, tap, "the events to reach the engine manager")
	}

	if flushing != nil {
		await(t, flushing, "the flush to be in flight")
	}

	report, err := disp.Shutdown(shutdownCtx(t))
	require.NoError(t, err)
	require.Len(t, report.Drained, 1)

	return report.Drained[0]
}

func openWindow(t *testing.T) context.Context {
	t.Helper()

	return bounded(t)
}

// The shutdown says that an exporter was cut whenever the drain deadline of that exporter passed with events left,
// whichever of the end of the deadline and the end of the cancelled flush the wait for the exporter sees first.
func TestDispatcher_ShutdownReportsCutFromTheExportersOwnDeadline(t *testing.T) {
	t.Parallel()

	t.Run("the window of the shutdown ends while the flush hangs", func(t *testing.T) {
		t.Parallel()

		hung := &ctxExporter{entered: make(chan struct{}), returned: make(chan struct{})}
		res := drainOf(t, hung, time.Hour, 10,
			func(*testing.T) context.Context { return canceled() }, hung.entered)

		assert.True(t, res.Cut)
		assert.Equal(t, int64(10), res.Undelivered)
	})

	// the drain timeout of the exporter is over before the wait looks, and the context of the wait never ends: the
	// instance has finished by the time the result is made, in every run
	t.Run("the exporter unwinds at its own drain deadline while the window stays open", func(t *testing.T) {
		t.Parallel()

		hung := &ctxExporter{entered: make(chan struct{}), returned: make(chan struct{})}
		res := drainOf(t, hung, time.Nanosecond, 10, openWindow, hung.entered)

		assert.True(t, res.Cut, "the flush was cancelled, its events are not confirmed delivered")
		assert.Equal(t, int64(10), res.Undelivered)
	})

	t.Run("a healthy exporter drains", func(t *testing.T) {
		t.Parallel()

		res := drainOf(t, &answerExporter{err: nil}, time.Hour, 100, openWindow, nil)

		assert.False(t, res.Cut)
		assert.Zero(t, res.Undelivered)
	})

	t.Run("an exporter that fails at once keeps its events and is not cut", func(t *testing.T) {
		t.Parallel()

		res := drainOf(t, &answerExporter{err: errBackendDown}, time.Hour, 100, openWindow, nil)

		assert.False(t, res.Cut, "the deadline did not pass")
		assert.Equal(t, int64(10), res.Undelivered)
	})
}
