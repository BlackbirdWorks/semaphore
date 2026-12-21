package tracing

import (
	"context"
	"errors"

	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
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

// Tracer is the standard [trace.Tracer] of the relay: it embeds the tracer of the provider, or the no-op tracer of
// OpenTelemetry when tracing is off, so it is never nil and its Start is the plain OpenTelemetry one. It is a struct
// and not the interface so that [Providers.Tracer] returns a concrete type.
type Tracer struct {
	trace.Tracer
}

// offTracer is the tracer when tracing is off. It embeds the no-op tracer of OpenTelemetry for the interface, and its
// Start puts nothing in the context (the no-op one allocates a span for it) and returns the span the context already
// holds when that span does not record, or the shared non-recording span of OpenTelemetry otherwise: a start with
// tracing off allocates nothing, and it never hands back a recording span of the caller, so the End, SetStatus,
// RecordError or SetAttributes of the site cannot end or change the span of the caller.
type offTracer struct {
	noop.Tracer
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

// Start returns ctx unchanged and a span that does not record; nothing new is started.
//
//nolint:ireturn // implements trace.Tracer
func (offTracer) Start(ctx context.Context, _ string, _ ...trace.SpanStartOption) (context.Context, trace.Span) {
	if span := trace.SpanFromContext(ctx); !span.IsRecording() {
		return ctx, span
	}

	return ctx, trace.SpanFromContext(context.Background())
}

// Tracer returns the tracer of the relay, scope [ScopeName]. The caller starts its span the plain way,
//
//	ctx, span := providers.Tracer().Start(ctx, "name")
//	defer span.End()
//
// A span of a suppressed request (see [Suppress]) needs no check: the [SuppressFilter] of the provider drops it.
func (p Providers) Tracer() Tracer { return p.TracerFor(ScopeName) }

// TracerFor is [Providers.Tracer] with the instrumentation scope scope, for a component that has a scope of its own.
func (p Providers) TracerFor(scope string) Tracer {
	if p.TracerProvider == nil {
		return Tracer{Tracer: offTracer{}}
	}

	return Tracer{Tracer: p.TracerProvider.Tracer(scope)}
}

// CutByShutdown reports whether ctx ended because the relay stops (its context was cancelled) and not because a
// deadline passed. A call cut by a deadline failed for the operator, whoever set the deadline, and the context that the
// flush gives its exporter is cancelled with the deadline as its cause (see [context.Cause]), so its Err alone does not
// tell the two apart. Client spans end without an error status when this is true, and with one when a call failed
// otherwise.
func CutByShutdown(ctx context.Context) bool {
	return ctx.Err() != nil && !errors.Is(context.Cause(ctx), context.DeadlineExceeded)
}
