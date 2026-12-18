package exporter

import (
	"context"
	"errors"
)

// ErrReadOnly is wrapped by the error of an exporter whose destination refuses writes because it is read-only (a
// replica, a secondary region of a global datastore). The relay gives such a flush its own error class, readOnly.
var ErrReadOnly = errors.New("the store is read-only")

// Exporter sends evaluation events to a destination. It is the one interface of the exporter port: every exporter
// of the module implements it, and so does a custom exporter.
type Exporter interface {
	// IsBulk return false if we should directly send the data as soon as it is produce
	// and true if we collect the data to send them in bulk.
	IsBulk() bool
	// Export sends the events to the destination. The logger of the exporter is in ctx: logctx.From(ctx).
	// The slice belongs to the exporter after the call: it may keep it and reorder it. The caller builds a fresh slice
	// for every call and for every retry, and does not read it again.
	Export(ctx context.Context, events []ExportableEvent) error
}
