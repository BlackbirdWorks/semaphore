package tracing

import (
	"context"
	"log/slog"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// The attributes that tell the work of the relay apart in any tracing backend.
const (
	// AttrWork is on the root span of every kind of work: [WorkRequest] on the server span of a request, [WorkBackground]
	// on the root span of a background pass.
	AttrWork = "semaphore.work"
	// AttrComponent names the part of the relay that does the background work. It has the same words as the "component"
	// attribute of the log lines of that part (see the constants below).
	AttrComponent = "semaphore.component"

	// WorkRequest is the value of [AttrWork] on the server span of a request.
	WorkRequest = "request"
	// WorkBackground is the value of [AttrWork] on the root span of a background pass.
	WorkBackground = "background"
)

// The values of [AttrComponent].
const (
	ComponentFlagSource = "flagsource"
	ComponentExporter   = "exporter"
	ComponentSegments   = "segments"
	ComponentEventQueue = "eventqueue"
)

// backgroundOptions is the number of start options that [Providers.Background] adds to those of the caller.
const backgroundOptions = 3

// RequestSpanOptions are the start options of the server span of a request: they mark it as [WorkRequest].
func RequestSpanOptions() []trace.SpanStartOption {
	return []trace.SpanStartOption{trace.WithAttributes(attribute.String(AttrWork, WorkRequest))}
}

// Background starts the root span of one pass of background work (one poll, one flush, one refresh): a new trace, kind
// internal, named "<component> <operation>", with [AttrWork] and [AttrComponent]. It never has a parent, not even when
// ctx carries the span of a request: the work that a request causes is linked to it (trace.WithLinks), never a child of
// it. The client spans of the calls the pass makes are children of the returned context. The name holds no key, URL or
// identifier: those go to attributes (trace.WithAttributes), and never carry a secret or flag content.
//
// When tracing is off it returns ctx and a span that does nothing, without allocating.
func (p Providers) Background(
	ctx context.Context, component, operation string, opts ...trace.SpanStartOption,
) (context.Context, Span) {
	if p.TracerProvider == nil {
		return ctx, Span{}
	}

	options := make([]trace.SpanStartOption, 0, len(opts)+backgroundOptions)
	options = append(options,
		trace.WithNewRoot(),
		trace.WithSpanKind(trace.SpanKindInternal),
		trace.WithAttributes(attribute.String(AttrWork, WorkBackground), attribute.String(AttrComponent, component)))
	options = append(options, opts...)

	start := p.TracerProvider.Tracer(ScopeName).Start

	return started(start(ctx, component+" "+operation, options...))
}

// LoggerOf returns logger with the trace and span IDs of the span that ctx carries, as the lines of a request have them
// (use it for the lines of a background pass, whose context carries the span that [Providers.Background] started). It
// returns logger itself when ctx carries no span (tracing is off).
func LoggerOf(ctx context.Context, logger *slog.Logger) *slog.Logger {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return logger
	}

	return logger.With(slog.String("trace_id", sc.TraceID().String()), slog.String("span_id", sc.SpanID().String()))
}
