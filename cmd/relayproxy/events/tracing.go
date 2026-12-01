package events

import (
	"context"
	"net/http"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	// tracingScope is the instrumentation scope of the spans of this package.
	tracingScope = "github.com/blackbirdworks/semaphore/cmd/relayproxy/events"
	// flushSpanName is the span of one flush of an exporter: the parent of the client spans of its calls.
	flushSpanName = "exporter.flush"

	attrExporterName   = "semaphore.exporter.name"
	attrExporterKind   = "semaphore.exporter.kind"
	attrExporterEvents = "semaphore.exporter.events"
)

// flushSpan is the span of one flush of the exporter, with its retries: its calls to the clients (AWS, Google Cloud,
// Azure, Kafka) are its children, so that they are not roots of traces of their own. It does nothing when tracing is
// off.
type flushSpan struct {
	span tracing.Span
}

func (c *countingExporter) startFlush(
	ctx context.Context, events []exporter.ExportableEvent,
) (context.Context, flushSpan) {
	ctx, span := c.tracing.Start(ctx, tracingScope, flushSpanName, trace.SpanKindInternal)
	if span.IsRecording() {
		span.SetAttributes(
			attribute.String(attrExporterName, c.exporterName),
			attribute.String(attrExporterKind, c.kind),
			attribute.Int(attrExporterEvents, len(events)))
	}

	return ctx, flushSpan{span: span}
}

// end ends the span; a failed flush is an error status without the message (it can carry a secret).
func (s flushSpan) end(err error) {
	if err != nil {
		s.span.SetStatus(codes.Error, "flush failed")
	}

	s.span.End()
}

// tracing is the providers of the relay, the ones of the connection factory: the zero value (tracing off) without one.
func (b Builder) tracing() tracing.Providers {
	if b.Factory == nil {
		return tracing.Providers{}
	}

	return b.Factory.Tracing()
}

// azureOptions are the options of an Azure blob client with the HTTP transport of the relay instrumented: every
// request has a client span and carries the trace context. The Azure SDK has no tracing for its blob client (azblob
// starts no span), and nil when tracing is off, so that the client is built as it was.
func (b Builder) azureOptions() *azblob.ClientOptions {
	providers := b.tracing()
	if !providers.Enabled() {
		return nil
	}

	return &azblob.ClientOptions{ClientOptions: azcore.ClientOptions{
		Transport: &http.Client{Transport: providers.Transport(nil)},
	}}
}
