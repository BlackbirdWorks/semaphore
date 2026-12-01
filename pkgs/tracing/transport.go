package tracing

import (
	"net/http"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/blackbirdworks/semaphore/pkgs/httpclient"
)

// Transport returns base wrapped with the stock OpenTelemetry HTTP client instrumentation ([otelhttp.NewTransport]), with
// the providers and the propagator of the relay: every request has a client span (name, kind and attributes are what
// otelhttp emits, following the HTTP semantic conventions) and carries the trace context and the baggage of its context
// as headers. The client metrics of otelhttp go to the meter provider when there is one, with the defaults of the
// library. When tracing is off it returns base itself. A nil base means [http.DefaultTransport].
func (p Providers) Transport(base http.RoundTripper) http.RoundTripper {
	if p.TracerProvider == nil {
		return base
	}

	opts := []otelhttp.Option{
		otelhttp.WithTracerProvider(p.TracerProvider),
		otelhttp.WithPropagators(p.Propagator),
	}

	if p.MeterProvider != nil {
		opts = append(opts, otelhttp.WithMeterProvider(p.MeterProvider))
	}

	return otelhttp.NewTransport(base, opts...)
}

// HTTPClient returns the HTTP client of the seam of the relay ([httpclient.NewHTTPClient]) with the instrumented
// transport of [Providers.Transport]: with tracing off it is the client of the seam as it is, with the transport
// unchanged. It lives here and not in the package of the seam, which stays free of the instrumentation packages (the
// WebAssembly build of the engine imports it).
func (p Providers) HTTPClient(timeout time.Duration, base http.RoundTripper) *http.Client {
	return httpclient.NewHTTPClient(timeout, p.Transport(base))
}
