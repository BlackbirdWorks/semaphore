package events_test

import (
	"context"
	"fmt"
	"log/slog"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
)

// discardManager takes the events and keeps nothing: the cost measured is the one of the dispatcher.
type discardManager struct{ exporter.NoDrops }

// flushSink is an exporter that discards its batches. The benchmark does not wait for a call of it: the batch is
// finished when the dispatcher counts its events as exported, which is after the flush returned.
type flushSink struct{}

func (discardManager) AddEvent(events.Event) {}

func (discardManager) QueueEvents([]events.Event) {}

func (discardManager) Start() {}

func (discardManager) Stop(context.Context) error { return nil }

func benchDispatcher(b *testing.B, exporters int, gate chan struct{}) *events.Dispatcher {
	b.Helper()

	newManager := func(string, exporter.Config, *slog.Logger) events.EventManager {
		if gate != nil {
			return &fakeManager{gate: gate}
		}

		return discardManager{}
	}

	disp := events.NewDispatcher(&events.DispatcherConfig{NewManager: newManager, QueueSize: 1 << 16})
	require.NoError(b, disp.Start(context.Background()))

	names := []string{"a", "b", "c", "d"}
	_, err := disp.Apply(context.Background(), defs(names[:exporters]...))
	require.NoError(b, err)

	b.Cleanup(func() {
		if gate != nil {
			close(gate)
		}

		//nolint:errcheck // best-effort cleanup in test teardown
		_, _ = disp.Shutdown(canceled())
	})

	return disp
}

func BenchmarkCollect(b *testing.B) {
	event := ev(1)

	b.Run("no exporter", func(b *testing.B) {
		disp := benchDispatcher(b, 0, nil)

		b.ReportAllocs()
		b.ResetTimer()

		for b.Loop() {
			disp.Collect(event)
		}
	})

	b.Run("one exporter", func(b *testing.B) {
		disp := benchDispatcher(b, 1, nil)

		b.ReportAllocs()
		b.ResetTimer()

		for b.Loop() {
			disp.Collect(event)
		}
	})

	b.Run("one exporter parallel", func(b *testing.B) {
		disp := benchDispatcher(b, 1, nil)

		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				disp.Collect(event)
			}
		})
	})

	b.Run("full queue", func(b *testing.B) {
		const queueSize = 16

		// No worker runs: nothing drains the queue, so the fill below is exact and the queue stays full while the
		// timer runs. (With workers, they empty the shared queue as fast as one producer fills it.)
		disp := events.NewDispatcher(&events.DispatcherConfig{
			NewManager: func(string, exporter.Config, *slog.Logger) events.EventManager { return discardManager{} },
			QueueSize:  queueSize,
		})
		_, err := disp.Apply(context.Background(), defs("a"))
		require.NoError(b, err)

		//nolint:errcheck // benchmark measures steady-state call
		b.Cleanup(func() { _, _ = disp.Shutdown(canceled()) })

		for range queueSize {
			require.True(b, disp.Collect(event))
		}

		before := disp.Status().Queue.Dropped.QueueFull

		b.ReportAllocs()
		b.ResetTimer()

		iterations := 0

		for b.Loop() {
			disp.Collect(event)

			iterations++
		}

		b.StopTimer()

		// every measured call took the full-queue path, and only those were counted
		require.Equal(b, before+uint64(iterations), disp.Status().Queue.Dropped.QueueFull)
	})
}

func (flushSink) IsBulk() bool { return true }

func (flushSink) Export(context.Context, []exporter.ExportableEvent) error { return nil }

// BenchmarkExportBatch measures the flush of one batch of 10,000 events through the pipeline of an exporter: the hand
// of the events to the exporter and its flush, without a retry (attempts 0) and with the default of the relay (5
// attempts), whose wrapper copies the batch before the first attempt. The difference between the two rows is the cost
// of that copy. It reports only.
func BenchmarkExportBatch(b *testing.B) {
	const batch = 10_000

	for _, attempts := range []int{0, 5} {
		b.Run(fmt.Sprintf("attempts=%d", attempts), func(b *testing.B) {
			sink := flushSink{}
			disp := events.NewDispatcher(&events.DispatcherConfig{QueueSize: 2 * batch})
			require.NoError(b, disp.Start(context.Background()))

			expDef := events.NewExporterDef(&events.ExporterDefParams{
				Name: "a", Kind: kindFile, Identity: "v1", Exporter: sink,
				Config: hourlyConfig(batch),
			})
			expDef.Pipeline = events.Pipeline{Retry: events.RetryPolicy{MaxAttempts: attempts}}

			_, err := disp.Apply(context.Background(), []events.ExporterDef{expDef})
			require.NoError(b, err)

			//nolint:errcheck // benchmark measures steady-state call
			b.Cleanup(func() { _, _ = disp.Shutdown(canceled()) })

			batchEvents := make([]*exporter.FeatureEvent, batch)
			for i := range batchEvents {
				batchEvents[i] = ev(i)
			}

			b.ReportAllocs()
			b.ResetTimer()

			exported := uint64(0)

			for b.Loop() {
				for _, event := range batchEvents {
					// the queue holds two batches and the worker drains it: a refusal would leave the flush waiting
					for !disp.Collect(event) {
						runtime.Gosched()
					}
				}

				// the batch is finished when its events are counted as exported, after the flush returned
				exported += batch
				for disp.Status().Exporters[0].Exported < exported {
					runtime.Gosched()
				}
			}
		})
	}
}
