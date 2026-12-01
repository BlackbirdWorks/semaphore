package connection

import (
	"github.com/aws/smithy-go/middleware"
	"go.opentelemetry.io/contrib/instrumentation/github.com/aws/aws-sdk-go-v2/otelaws"

	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// WithTracing makes the AWS clients of the factory (and the STS clients that fetch their credentials) record one client
// span for each SDK operation, a child of the span of the context of the call, and send the trace context and the
// baggage of that context as headers. The instrumentation is the stock one ([otelaws.AppendMiddlewares]) with the
// providers and the propagator of the relay: the span names and the attributes are what it emits. With providers that
// are not enabled the factory adds nothing to the clients.
//
// A request that a connection limit refuses never reaches the SDK, so it has no span.
func WithTracing(providers tracing.Providers) Option {
	return func(f *Factory) { f.tracing = providers }
}

// appendTracing adds the middleware of otelaws to the API options of a configuration.
func appendTracing(apiOptions *[]func(*middleware.Stack) error, providers tracing.Providers) {
	otelaws.AppendMiddlewares(apiOptions,
		otelaws.WithTracerProvider(providers.TracerProvider),
		otelaws.WithTextMapPropagator(providers.Propagator))
}
