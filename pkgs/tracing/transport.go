package tracing

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/propagation"

	"github.com/blackbirdworks/semaphore/pkgs/httpclient"
	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
)

// Transport returns base wrapped with the stock OpenTelemetry HTTP client instrumentation ([otelhttp.NewTransport]),
// with the providers and the propagator of the relay: every request has a client span (name, kind and attributes are
// what otelhttp emits, following the HTTP semantic conventions) and carries the trace context and the baggage of its
// context as headers. The client metrics of otelhttp go to the meter provider when there is one, with the defaults of
// the library. When tracing is off it returns base itself. A nil base means [http.DefaultTransport].
//
// The instrumentation never sees a secret of the URL: it records the URL of the request as the span attribute
// url.full, query included, and the text of a transport error in the status of the span, and a signed URL (S3
// pre-signed, Azure SAS, a token in the query) carries its secret there. The request that the instrumentation gets
// has the user info, the query and the fragment of the URL dropped ([urlredact.WithoutSecrets]: scheme, host and
// path stay), and the error that reaches it is the error of the transport with its URL removed
// ([urlredact.RedactURLError]).
// The request that base receives keeps its real URL, with the trace headers the instrumentation injected, and the
// caller gets the response of base (its Request is the real request) and the error of base (its type and its chain),
// unchanged.
//
// A client whose URL path is a secret (a Slack, Discord, Microsoft Teams or webhook URL) passes [WithSecretPath]: the
// span then records the scheme and the host only, and the error that reaches it has the same reduction
// ([urlredact.RedactSecretPathError]).
func (p Providers) Transport(base http.RoundTripper, opts ...TransportOption) http.RoundTripper {
	if p.TracerProvider == nil {
		return base
	}

	if base == nil {
		// A caller that passes no base gets the stock transport, which this wrapper only wraps and never mutates;
		// pkgs/httpclient builds clients, not a bare transport.
		base = http.DefaultTransport //nolint:forbidigo // reason in the comment above
	}

	var cfg transportConfig
	for _, opt := range opts {
		opt(&cfg)
	}

	propagator := p.Propagator
	if cfg.secretPath {
		// a third party gets no trace context and no baggage: the span is recorded here only
		propagator = propagation.NewCompositeTextMapPropagator()
	}

	otelOpts := []otelhttp.Option{
		otelhttp.WithTracerProvider(p.TracerProvider),
		otelhttp.WithPropagators(propagator),
		// a request that starts no trace makes no client span either: it would be a root
		otelhttp.WithFilter(func(r *http.Request) bool { return !Suppressed(r.Context()) }),
	}

	if p.MeterProvider != nil {
		otelOpts = append(otelOpts, otelhttp.WithMeterProvider(p.MeterProvider))
	}

	return &redactedTransport{
		traced:    otelhttp.NewTransport(&realTransport{base: base, secretPath: cfg.secretPath}, otelOpts...),
		closeIdle: httpclient.IdleCloserOf(base), secretPath: cfg.secretPath,
	}
}

// TransportOption changes the instrumented transport of [Providers.Transport].
type TransportOption func(*transportConfig)

type transportConfig struct {
	secretPath bool
}

// WithSecretPath is for a client whose URL path is a secret (a webhook, a third party): the span records the scheme and
// the host of the URL, not its path, and the status of a failed call is reduced the same way. The request carries no
// trace context and no baggage header ('traceparent', 'tracestate', 'baggage'): the span stays on this side.
func WithSecretPath() TransportOption {
	return func(c *transportConfig) { c.secretPath = true }
}

// callKey is the context key of the realCall of one round trip.
type callKey struct{}

// realCall is what the outer transport keeps for the inner one during one round trip: the real URL of the request and
// the error of the base transport, as the caller must get it.
type realCall struct {
	url   *url.URL
	err   error
	shown error
}

// redactedTransport is the outer transport: it hands the instrumentation a request with a URL free of secrets.
type redactedTransport struct {
	traced http.RoundTripper
	// closeIdle is the idle closer of the transport the caller gave, to forward CloseIdleConnections to it.
	closeIdle func()
	// secretPath records scheme and host only, see [WithSecretPath].
	secretPath bool
}

func (t *redactedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	call := &realCall{url: req.URL}

	shown := req.Clone(context.WithValue(req.Context(), callKey{}, call))
	shown.URL = urlredact.WithoutSecrets(req.URL)

	if t.secretPath && shown.URL != nil {
		shown.URL.Path, shown.URL.RawPath, shown.URL.Opaque = "", "", ""
	}

	resp, err := t.traced.RoundTrip(shown)
	if call.err != nil {
		return resp, call.err
	}

	if err != nil {
		return resp, fmt.Errorf("round trip: %w", err)
	}

	return resp, nil
}

// CloseIdleConnections closes the idle connections of the wrapped transport: [http.Client.CloseIdleConnections] looks
// for this method on its transport, and the wrapper must not hide it. It forwards to the base, which was looked up
// once when the wrapper was built ([httpclient.IdleCloserOf]); a base without the method has nothing to close.
func (t *redactedTransport) CloseIdleConnections() {
	t.closeIdle()
}

// realTransport is the inner transport, below the instrumentation: it sends the real request and gives the
// instrumentation the error without the URL.
type realTransport struct {
	base       http.RoundTripper
	secretPath bool
}

func (t *realTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	call, _ := req.Context().Value(callKey{}).(*realCall)

	// a shallow copy: the headers (the injected trace context) and the body are those of the request of the
	// instrumentation, and the response refers to this copy, which has the real URL.
	sent := *req
	sent.URL = call.url

	resp, err := t.base.RoundTrip(&sent)
	if err != nil {
		call.err = err
		if t.secretPath {
			call.shown = urlredact.RedactSecretPathError(err)
		} else {
			call.shown = urlredact.RedactURLError(err)
		}

		return resp, call.shown
	}

	return resp, nil
}

// HTTPClient returns the HTTP client of the seam of the relay ([httpclient.NewHTTPClient]) with the instrumented
// transport of [Providers.Transport]: with tracing off it is the client of the seam as it is, with the transport
// unchanged. It lives here and not in the package of the seam, which stays free of the instrumentation packages (the
// WebAssembly build of the engine imports it).
func (p Providers) HTTPClient(timeout time.Duration, base http.RoundTripper, opts ...TransportOption) *http.Client {
	return httpclient.NewHTTPClient(timeout, p.Transport(base, opts...))
}
