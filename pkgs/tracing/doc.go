// Package tracing is the seam through which every outgoing client of the relay gets its OpenTelemetry providers.
//
// The providers are values ([Providers]): the one who builds a client is handed them and passes them on, nothing is
// registered process-wide. The zero value is "not configured": a client built with it is built without any
// instrumentation wrapper, so tracing that is off costs nothing on the request path and in a poll pass.
//
// The package holds what every family of clients shares: the start of a span that is a no-op when tracing is off
// ([Providers.Tracer]), and the instrumented HTTP transport ([Providers.Transport]) that redacts the URL it records.
// The families that have their own hook (the AWS SDK, go-redis, valkey-go) take the providers where they are built.
package tracing
