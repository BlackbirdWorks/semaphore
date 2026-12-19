package events_test

import (
	"context"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
)

// discardManager takes the events and keeps nothing: the cost measured is the one of the dispatcher.
type discardManager struct{ exporter.NoDrops }

func (discardManager) AddEvent(events.Event)      {}
func (discardManager) QueueEvents([]events.Event) {}
func (discardManager) Start()                     {}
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
