package tracing

import (
	"context"
	"errors"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// Providers are the tracer provider, the meter provider and the propagator of the relay, given as values to whoever
// builds a client. The zero value means OpenTelemetry is not configured: [Providers.Enabled] is false, and a client
// is built without instrumentation. The fields are read by the code that hands them to a client library; when tracing
// is off they are nil and nothing reads them.
type Providers struct {
	// TracerProvider is the tracer provider of the relay; nil when tracing is off.
	TracerProvider trace.TracerProvider
	// MeterProvider is the meter provider of the relay; nil when there is none (no metric is recorded then).
	MeterProvider metric.MeterProvider
	// Propagator is the propagator of the relay (W3C trace context and baggage unless the operator chose others); it is
	// never nil when tracing is on.
	Propagator propagation.TextMapPropagator
}

// New returns the providers of the relay. A nil tracer provider means that tracing is off, whatever the other
// arguments are. A nil propagator is W3C trace context and baggage.
func New(tracer trace.TracerProvider, meter metric.MeterProvider, propagator propagation.TextMapPropagator) Providers {
	if tracer == nil {
		return Providers{}
	}

	if propagator == nil {
		propagator = propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{})
	}

	return Providers{TracerProvider: tracer, MeterProvider: meter, Propagator: propagator}
}

// Enabled reports whether tracing is configured: the clients are instrumented only then.
func (p Providers) Enabled() bool { return p.TracerProvider != nil }

// StartSpan starts a span named name, kind internal, scope [ScopeName], a child of the span of ctx: the span of a
// handler below the server span of its request. It reads the providers that were injected, never the global one. When
// tracing is off it returns ctx and a span that does nothing, without allocating.
func (p Providers) StartSpan(ctx context.Context, name string) (context.Context, Span) {
	return p.Start(ctx, ScopeName, name, trace.SpanKindInternal)
}

// Span is a span that does nothing when tracing is off: the zero value is such a span, and calling it costs nothing
// and allocates nothing. It is the plain tracer API of OpenTelemetry for the spans that the relay starts itself (the
// parents of its background work), and nothing else.
type Span struct {
	span trace.Span
}

// End ends the span.
func (s Span) End() {
	if s.span != nil {
		s.span.End()
	}
}

// IsRecording reports whether the span records: callers build attributes only then.
func (s Span) IsRecording() bool { return s.span != nil && s.span.IsRecording() }

// SetAttributes sets attributes on the span.
func (s Span) SetAttributes(attrs ...attribute.KeyValue) {
	if s.span != nil {
		s.span.SetAttributes(attrs...)
	}
}

// RecordError records err as an event of the span.
func (s Span) RecordError(err error) {
	if s.span != nil {
		s.span.RecordError(err)
	}
}

// SetStatus sets the status of the span.
func (s Span) SetStatus(code codes.Code, description string) {
	if s.span != nil {
		s.span.SetStatus(code, description)
	}
}

// SpanContext returns the span context of the span, the empty one when tracing is off.
func (s Span) SpanContext() trace.SpanContext {
	if s.span == nil {
		return trace.SpanContext{}
	}

	return s.span.SpanContext()
}

// Start starts a span of the given kind and name, a child of the span of ctx; scope names the instrumentation.
// When tracing is off, or ctx is [Suppress]ed, it returns ctx and a span that does nothing, without allocating: the
// arguments are plain values for that reason.
func (p Providers) Start(ctx context.Context, scope, name string, kind trace.SpanKind) (context.Context, Span) {
	if p.TracerProvider == nil || Suppressed(ctx) {
		return ctx, Span{}
	}

	return started(p.TracerProvider.Tracer(scope).Start(ctx, name, trace.WithSpanKind(kind))) //nolint:spancheck // the caller ends the span: this function is the wrapper that hands it back
}

// started wraps the span that a tracer started.
func started(ctx context.Context, span trace.Span) (context.Context, Span) {
	return ctx, Span{span: span}
}

// CutByShutdown reports whether ctx ended because the relay stops (its context was cancelled) and not because a
// deadline passed. A call cut by a deadline failed for the operator, whoever set the deadline, and the context that the
// flush gives its exporter is cancelled with the deadline as its cause (see [context.Cause]), so its Err alone does not
// tell the two apart. Client spans end without an error status when this is true, and with one when a call failed
// otherwise.
func CutByShutdown(ctx context.Context) bool {
	return ctx.Err() != nil && !errors.Is(context.Cause(ctx), context.DeadlineExceeded)
}
