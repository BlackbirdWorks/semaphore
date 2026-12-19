package exporter_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/loadtest"
)

// addRound is the number of events one manager takes in BenchmarkManagerAddEventQueued before the benchmark starts
// another: it keeps the memory of the benchmark bounded whatever b.N is.
const addRound = 100_000

// benchMaxBytes is the byte threshold of the managers of these benchmarks: far above what a round holds, so the byte
// threshold (8 MiB by default, which 100,000 events pass) never starts a flush and only the event count does.
const benchMaxBytes int64 = 1 << 40

// managerOf is a manager of one exporter that discards its events, flushing at the threshold and queueing up to queued
// (the threshold of a manager is capped by its queue limit, so the queue must be larger than the threshold for the
// threshold to be the one that counts). The manager is stopped when the benchmark ends.
func managerOf(
	b *testing.B, threshold, queued int64,
) (exporter.Manager[exporter.ExportableEvent], *loadtest.Exporter) {
	b.Helper()

	sink := loadtest.NewExporter(loadtest.ExporterDiscard)
	mgr := exporter.NewManager[exporter.ExportableEvent](
		[]exporter.Config{{
			Exporter:         sink,
			FlushInterval:    time.Hour,
			MaxEventInMemory: threshold,
			Now:              nil,
			MaxQueuedEvents:  queued,
			MaxBytes:         benchMaxBytes,
			MaxFlushBackoff:  0,
			RetryMaxElapsed:  0,
		}},
		time.Hour, nil)

	b.Cleanup(func() { require.NoError(b, mgr.Stop(context.Background())) })

	return mgr, sink
}

// BenchmarkManagerAddEventQueued measures AddEvent alone: the threshold of the exporter is above what a round adds and
// the queue holds a round, so no flush runs inside a round (the benchmark fails when the exporter saw a batch before
// the round ends) and the figure is the cost of one add. A round ends outside the timer: its manager is stopped and a
// new one starts.
func BenchmarkManagerAddEventQueued(b *testing.B) {
	mgr, sink := managerOf(b, 1<<40, 2*addRound)
	event := exporter.ExportableEvent(benchEvent())
	added := 0

	b.ReportAllocs()

	for b.Loop() {
		if added == addRound {
			b.StopTimer()
			require.Zero(b, sink.Batches.Load(), "a flush ran inside the round")
			require.NoError(b, mgr.Stop(context.Background()))

			mgr, sink = managerOf(b, 1<<40, 2*addRound)
			added = 0

			b.StartTimer()
		}

		mgr.AddEvent(event)

		added++
	}

	require.Zero(b, sink.Batches.Load(), "a flush ran inside the round")
}

// BenchmarkManagerFlushExportable measures AddEvent with a flush every 100 events: the cost of one event, with the
// share of the hand-over of the batch to the exporter. It reports the batches the exporter took per 100 events added.
func BenchmarkManagerFlushExportable(b *testing.B) {
	mgr, sink := managerOf(b, 100, 0)
	event := exporter.ExportableEvent(benchEvent())

	b.ReportAllocs()

	for b.Loop() {
		mgr.AddEvent(event)
	}

	b.StopTimer()
	require.NoError(b, mgr.Stop(context.Background()))
	b.ReportMetric(float64(sink.Batches.Load()), "batches")
}
