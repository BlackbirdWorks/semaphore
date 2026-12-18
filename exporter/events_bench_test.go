package exporter_test

import (
	"testing"
	"time"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/loadtest"
)

// managerOf is a manager of one exporter that discards its events, flushing at the threshold and queueing up to queued.
func managerOf(threshold, queued int64) exporter.Manager[exporter.ExportableEvent] {
	return exporter.NewManager[exporter.ExportableEvent](
		[]exporter.Config{{
			Exporter:         loadtest.NewExporter(loadtest.ExporterDiscard),
			FlushInterval:    time.Hour,
			MaxEventInMemory: threshold,
			Now:              nil,
			MaxQueuedEvents:  queued,
			MaxBytes:         0,
			MaxFlushBackoff:  0,
			RetryMaxElapsed:  0,
		}},
		time.Hour, nil)
}

// BenchmarkManagerAddEventQueued measures AddEvent alone: the threshold of the exporter is never reached and the
// store is bounded, so no flush runs and the figure is the cost of one add.
func BenchmarkManagerAddEventQueued(b *testing.B) {
	mgr := managerOf(1<<40, 1000)
	event := exporter.ExportableEvent(benchEvent())

	b.ReportAllocs()

	for b.Loop() {
		mgr.AddEvent(event)
	}
}

// BenchmarkManagerFlushExportable measures AddEvent with a flush every 100 events: the cost of one event, with the
// share of the hand-over of the batch to the exporter.
func BenchmarkManagerFlushExportable(b *testing.B) {
	mgr := managerOf(100, 0)
	event := exporter.ExportableEvent(benchEvent())

	b.ReportAllocs()

	for b.Loop() {
		mgr.AddEvent(event)
	}
}
