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
		events.NewExporterDef(&events.ExporterDefParams{
			Name:     "a",
			Kind:     kindFile,
			Identity: "v1",
			Exporter: backend,
			Closer:   nil,
			Config: exporter.Config{
				FlushInterval:    time.Hour,
				MaxEventInMemory: int64(flushAt),
				Exporter:         nil,
				Now:              nil,
				MaxQueuedEvents:  0,
				MaxBytes:         0,
				MaxFlushBackoff:  0,
				RetryMaxElapsed:  0,
			},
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

// removeFinished removes the exporter "a" with the window of the reload open, waits for the exporter to finish closing
// and returns what WaitDrains reports for it, and the dispatcher. The wait looks after the instance finished, in every
// run, so only the fact of the instance can tell cut from not cut.
func removeFinished(
	t *testing.T, backend exporter.Exporter, drainTimeout time.Duration, flushAt int, flushing <-chan struct{},
) (events.DrainResult, *events.Dispatcher) {
	t.Helper()

	newManager, tap := tapped()
	disp := newDispatcher(t, &events.DispatcherConfig{NewManager: newManager, DrainTimeout: drainTimeout})
	require.NoError(t, disp.Start(t.Context()))

	_, err := disp.Apply(t.Context(), []events.ExporterDef{
		events.NewExporterDef(&events.ExporterDefParams{
			Name:     "a",
			Kind:     kindFile,
			Identity: "v1",
			Exporter: backend,
			Closer:   nil,
			Config: exporter.Config{
				FlushInterval:    time.Hour,
				MaxEventInMemory: int64(flushAt),
				Exporter:         nil,
				Now:              nil,
				MaxQueuedEvents:  0,
				MaxBytes:         0,
				MaxFlushBackoff:  0,
				RetryMaxElapsed:  0,
			},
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

	_, err = disp.Apply(t.Context(), nil)
	require.NoError(t, err)

	results := waitDrains(t, disp)
	require.Len(t, results, 1)

	return results[0], disp
}

// An exporter that finished closing before the wait for it looked is reported from what it did itself: cut when its
// drain deadline passed and cancelled its flush, not cut when it failed on its own, whatever the window of the wait.
func TestDispatcher_WaitDrainsReportsAnInstanceThatFinishedBeforeTheWait(t *testing.T) {
	t.Parallel()

	t.Run("its own drain deadline cancelled the flush", func(t *testing.T) {
		t.Parallel()

		hung := &ctxExporter{entered: make(chan struct{}), returned: make(chan struct{})}
		res, disp := removeFinished(t, hung, time.Nanosecond, 10, hung.entered)

		assert.Equal(t, "a", res.Name)
		assert.True(t, res.Cut)
		assert.Equal(t, int64(10), res.Undelivered)
		assert.Equal(t, uint64(10), disp.Status().Exporters[0].Dropped.Drain)
	})

	t.Run("it failed on its own and kept its events", func(t *testing.T) {
		t.Parallel()

		res, disp := removeFinished(t, &answerExporter{err: errBackendDown}, time.Hour, 100, nil)

		assert.False(t, res.Cut, "no deadline passed")
		assert.Equal(t, int64(10), res.Undelivered)
		assert.Equal(t, uint64(10), disp.Status().Exporters[0].Dropped.Drain, "the events are counted as undelivered")
	})
}
