package exporter

import (
	"context"
	"log/slog"
)

// Exporter sends evaluation events to a destination. It is the one interface of the exporter port: every exporter
// of the module implements it, and so does a custom exporter.
type Exporter interface {
	// IsBulk return false if we should directly send the data as soon as it is produce
	// and true if we collect the data to send them in bulk.
	IsBulk() bool
	// Export sends the events to the destination. It logs through logger.
	Export(ctx context.Context, logger *slog.Logger, events []ExportableEvent) error
}
