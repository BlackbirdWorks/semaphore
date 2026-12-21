package docstest_test

import (
	"context"
	"log/slog"
	"sync/atomic"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

var _ exporter.Exporter = (*countExporter)(nil)

// docs:begin exporter

// countExporter counts the events that it receives.
type countExporter struct {
	count atomic.Int64
}

// IsBulk is false: each event is sent as soon as it is produced.
func (*countExporter) IsBulk() bool { return false }

// Export receives the events. The logger of the exporter is in the context.
func (e *countExporter) Export(ctx context.Context, events []exporter.ExportableEvent) error {
	logctx.From(ctx).InfoContext(ctx, "events received", slog.Int("events", len(events)))
	e.count.Add(int64(len(events)))

	return nil
}

// docs:end exporter
