package exporter

import (
	"context"
)

// Exporter sends evaluation events to a destination. It is the one interface of the exporter port: every exporter
// of the module implements it, and so does a custom exporter.
type Exporter interface {
	// IsBulk return false if we should directly send the data as soon as it is produce
	// and true if we collect the data to send them in bulk.
	IsBulk() bool
	// Export sends the events to the destination. The logger of the exporter is in ctx: logctx.From(ctx).
	Export(ctx context.Context, events []ExportableEvent) error
}
