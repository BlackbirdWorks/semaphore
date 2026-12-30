package events

import (
	"context"
	"net/http"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/httpclient"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	// flushOperation is the operation of the root span of one flush of an exporter ("exporter flush"): the parent of
	// the client spans of its calls.
	flushOperation = "flush"

	attrExporterName   = "semaphore.exporter.name"
	attrExporterKind   = "semaphore.exporter.kind"
	attrExporterEvents = "semaphore.exporter.events"
)

// flushSpan is the span of one flush of the exporter, with its retries: its calls to the clients that have client spans
// (AWS, Google Cloud, Azure over HTTP, Kafka) are its children, so that they are not roots of traces of their own. The
// Kafka exporter starts a producer span for each send from the providers it is given ([Builder.kafkaSettings]) and
// injects the trace context into the headers of the messages. MongoDB calls have no client span: only the flush span
// covers them. It does nothing when tracing is off.
type flushSpan struct {
	span trace.Span
}

func (c *countingExporter) startFlush(
	ctx context.Context, events []exporter.ExportableEvent,
) (context.Context, flushSpan) {
	spanName, spanOpts := tracing.Background(tracing.ComponentExporter, flushOperation)

	ctx, span := c.tracing.Tracer().Start(ctx, spanName, spanOpts...)
	if span.IsRecording() {
		span.SetAttributes(
			attribute.String(attrExporterName, c.exporterName),
			attribute.String(attrExporterKind, c.kind),
			attribute.Int(attrExporterEvents, len(events)))
	}

	return ctx, flushSpan{span: span}
}

// end ends the span; a failed flush is an error status without the message (it can carry a secret).
func (s flushSpan) end(ctx context.Context, err error) {
	// a flush cut because the relay stops (the end of the shutdown window) is not an error; one that ran past its
	// deadline is
	if err != nil && !tracing.CutByShutdown(ctx) {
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
// The client has no timeout of its own, as before: the flush
// deadline of the caller bounds an upload.
func (b Builder) azureOptions() *azblob.ClientOptions {
	providers := b.tracing()
	if !providers.Enabled() && b.seams().RoundTripper == nil {
		return nil
	}

	return &azblob.ClientOptions{
		Transport: httpclient.NewHTTPClient(
			0,
			providers.Transport(b.seams().RoundTripper),
			httpclient.WithoutTimeout(),
		),
	}
}

// webhookClient is the HTTP client of the kinds whose URL path is a secret (the chat notifiers, the webhook notifier
// and the webhook exporter): with tracing on, every request has a client span that records the scheme and the host of
// the URL only, and with tracing off it is nil, the default client of the kind (unless a RoundTripper is set). A caller
// sets a field of an interface type only when it is not nil (a nil pointer in an interface is not a nil interface).
func (b Builder) webhookClient() *http.Client {
	providers := b.tracing()
	if !providers.Enabled() && b.seams().RoundTripper == nil {
		return nil
	}

	client := providers.HTTPClient(0, b.seams().RoundTripper, tracing.WithSecretPath())
	client.CheckRedirect = httpclient.NoRedirect

	return client
}
