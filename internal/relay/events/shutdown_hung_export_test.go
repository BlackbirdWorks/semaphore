package events_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
)

// ctxExporter is an exporter whose backend does not answer: Export returns when its context ends, and not before.
type ctxExporter struct {
	entered chan struct{}
	// returned is closed when the call returned, which only the end of its context makes it do.
	returned  chan struct{}
	once      sync.Once
	cancelled atomic.Bool
}

func (*ctxExporter) IsBulk() bool { return true }

func (c *ctxExporter) Export(ctx context.Context, _ []exporter.ExportableEvent) error {
	c.once.Do(func() { close(c.entered) })

	<-ctx.Done()
	c.cancelled.Store(true)

	defer close(c.returned)

	return fmt.Errorf("context: %w", context.Cause(ctx))
}

// A shutdown whose deadline passes while an exporter hangs does not leave the exporter hanging: the Export call is
// cancelled, the manager stops, the instance finishes closing and the events it could not send are counted as drained.
func TestDispatcher_ShutdownDeadlineCancelsAHungExport(t *testing.T) {
	t.Parallel()

	hung := &ctxExporter{entered: make(chan struct{}), returned: make(chan struct{})}

	newManager, tap := tapped()
	disp := newDispatcher(t, &events.DispatcherConfig{NewManager: newManager})
	require.NoError(t, disp.Start(context.Background()))

	_, err := disp.Apply(context.Background(), []events.ExporterDef{
		events.NewExporterDef(&events.ExporterDefParams{
			Name:     "a",
			Kind:     kindFile,
			Identity: "v1",
			Exporter: hung,
			Closer:   nil,
			Config: exporter.Config{
				FlushInterval:    time.Hour,
				MaxEventInMemory: 10,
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

	await(t, hung.entered, "the flush to be in flight")

	// the deadline of the shutdown: ended by the test, as the timeout of the relay is
	ctx, end := context.WithCancel(context.Background())
	reports := make(chan events.ShutdownReport, 1)

	go func() {
		//nolint:errcheck // shutdown error is secondary to the report under test
		report, _ := disp.Shutdown(ctx)
		reports <- report
	}()

	end()

	var report events.ShutdownReport

	select {
	case report = <-reports:
	case <-bounded(t).Done():
		require.FailNow(t, "the shutdown did not return at its deadline")
	}

	require.Len(t, report.Drained, 1)
	// the flush was cancelled at the deadline: the exporter is cut whichever of the end of the context and the end of
	// the cancelled call the shutdown sees first
	assert.True(t, report.Drained[0].Cut, "the flush was cancelled at the deadline")
	assert.Equal(t, int64(10), report.Undelivered, "the events that were not sent are counted")

	// nothing is released by the test: the cancelled Export returns by itself and the instance finishes
	waitDrains(t, disp)
	await(t, hung.returned, "the cancelled Export call to return")
	assert.True(t, hung.cancelled.Load(), "the Export call was cancelled")

	late := disp.Status()
	assert.Equal(t, events.StateStopped, late.Exporters[0].State)
	assert.Zero(t, late.Exporters[0].Exported)
	assert.Equal(t, uint64(10), late.Exporters[0].Dropped.Drain, "counted once, as drained")
	assertExporterAccounting(t, &late, "after the cancelled export")
}
