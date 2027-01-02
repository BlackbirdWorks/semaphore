package api

import (
	"context"
	"log/slog"
	"net/http"
	"net/url"
	"strings"

	"github.com/blackbirdworks/huma-middleware/middleware/accesslog"
	"github.com/blackbirdworks/huma-middleware/middleware/cleanpath"
	"github.com/blackbirdworks/huma-middleware/middleware/cors"
	"github.com/blackbirdworks/huma-middleware/middleware/logging"
	"github.com/blackbirdworks/huma-middleware/middleware/metrics"
	"github.com/blackbirdworks/huma-middleware/middleware/nosniff"
	"github.com/blackbirdworks/huma-middleware/middleware/tracing"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/blackbirdworks/semaphore/internal/relay/api/middleware"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/requestlog"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	reltracing "github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
)

// origURLKey carries the URL of a request around the tracing middleware. The server span records the query of
// the URL (url.query), and the API key of a stream request is in its query: the middleware sees the URL without
// secrets, the handlers the real one (Test_TracingAndLogsDoNotRecordTheAPIKey).
type origURLKey struct{}

// origURL is what the tracing middleware sees instead of the URL and the host of a request, and what the handlers get
// back.
type origURL struct {
	url  *url.URL
	host string
}

// This file is the one place where the middleware that wrap a whole listener are assembled. They are plain
// http.Handler wrappers around the mux, the first one is the outermost:
//
//  1. tracing (OpenTelemetry server span, started by the library's tracing middleware), only when OpenTelemetry is
//     configured: without an exporter there is nothing to send and the middleware is not installed. It is outside
//     the logging, so the request logger and the access log know the trace and span IDs;
//  2. the request logger: the logger of the request, in the context of every request, with the request ID;
//  3. the access log, with the status that was sent (a recovered panic is a 500 record, at the error level). It is
//     outside cleanpath: it logs the request as the client sent it, an unclean path included;
//  4. cleanpath: the path is cleaned (double slash, dot segments) before the mux routes it;
//  5. the version header and X-Content-Type-Options: nosniff (the library's nosniff middleware), so that every answer
//     carries them, the 500 of a recovered panic included; then Vary and, for a request with a credential or when
//     keys are required, Cache-Control ([middleware.ProtectedResponses]), on the main listener for every answer and on
//     the ops listener for the admin API and the manifest;
//  6. the HTTP metrics (API listener only);
//  7. CORS (the library's, see [browserPolicy]; it answers the preflight requests, so these are logged, traced and
//     counted too, and it is outside the recovery, so the 500 of a panic carries the grant). The main listener only:
//     the ops listener has no CORS layer at all;
//  8. the panic recovery, innermost: it logs the panic with the error level and answers 500, which the middleware
//     above (access log, spans, metrics) then see like any other 500. A panic after the response started cannot be
//     answered: the recovery logs it and raises http.ErrAbortHandler, so the connection is aborted and the client
//     sees the cut. The access log and the metrics write their record for that request while the panic goes by.
//
// A panic inside a middleware above the recovery (CORS, metrics, access log, request logger) is not recovered here:
// net/http recovers it per connection, closes that connection and logs through the ErrorLog of the server, which goes
// to slog.
// A guard around the whole chain would cost one allocation per request on the evaluation handlers, which the rule
// of AGENTS.md ("Performance") forbids.
//
// The order matters: the mux sets the route of the request ([http.Request.Pattern]) on the request it receives.
// The middleware that copy the request (tracing, request logger, cleanpath) give the pattern back to the request they
// received, so the ones that read the route after the request was served (the span name, the access log) see it. The
// metrics label reads it as well and sits next to the mux.
//
// The health and probe endpoints of the main listener are not traced; the access log and
// the HTTP metrics see them like any request (the access log skips /health unless the debug level is on).
//
// The ops listener has the same chain without the CORS layer and with the refusal of cross-site requests, with the
// tracing of the admin API only (the other endpoints are not traced).
// The authentication and the ETag are per route: they are middleware of the operations.

// browserPolicy is the CORS policy of the main listener. The ops listener has none: no web page has a reason to call
// it, and a grant would let a page on any website read /metrics, /info and the profiler of a relay that the
// visitor's browser can reach. Any origin may read the answers (no credentials are granted, so that is safe). A
// script may read the headers ETag (the validator of a bulk evaluation, sent back as If-None-Match) and Retry-After
// (the delay of a refused stream) besides the safelisted ones: an explicit list, never `*`. A preflight is answered
// for the methods the API uses and for the headers the browser asks for (names that are not valid tokens, more than
// 64 of them or more than 4 KiB are refused), and the answer carries no Access-Control-Max-Age. The policy is a
// constant; [New] builds the middleware of it once and returns the refusal of the library, if there ever is one.
func browserPolicy() []cors.Option {
	return []cors.Option{
		cors.WithAnyOrigin(),
		cors.WithMethods(
			http.MethodGet, http.MethodHead, http.MethodPut, http.MethodPatch, http.MethodPost, http.MethodDelete,
		),
		cors.WithAnyHeader(),
		cors.WithExposeHeaders("ETag", "Retry-After"),
		cors.WithMaxAge(0),
	}
}

// tracingProviders are the providers of the work that the server starts for itself (the checks that requests ask for):
// the ones the server was given, else the ones of the OpenTelemetry service.
func (s *Server) tracingProviders() reltracing.Providers {
	if s.tracerProvider != nil {
		return reltracing.New(s.tracerProvider, s.meterProvider, s.propagator)
	}

	if s.otelService == nil {
		return reltracing.Providers{}
	}

	return s.otelService.Providers()
}

func (s *Server) tracingOptions() []tracing.Option {
	// the meter provider is the one of the service: the HTTP server metrics of the requests go where the runtime
	// metrics go. Nothing is process-wide: the provider is given where it is used.
	// every server span is marked as the work of a request: the root spans of the background passes carry the other value
	opts := []tracing.Option{tracing.WithSpanOptions(reltracing.RequestSpanOptions()...)}
	if s.settings.Telemetry.TrustedCaller {
		// the default is the library's: every caller is untrusted (its traceparent is a span link of a new trace)
		opts = append(opts, tracing.WithTrustedCaller())
	}

	if meter := s.meterProvider; meter != nil {
		opts = append(opts, tracing.WithMeterProvider(meter))
	} else if provider := s.otelService.MeterProvider(); provider != nil {
		opts = append(opts, tracing.WithMeterProvider(provider))
	}

	if s.tracerProvider != nil {
		opts = append(opts, tracing.WithTracerProvider(s.tracerProvider))
	} else if provider := s.otelService.TracerProvider(); provider != nil {
		opts = append(opts, tracing.WithTracerProvider(provider))
	}

	if s.propagator != nil {
		opts = append(opts, tracing.WithPropagators(s.propagator))
	} else if propagator := s.otelService.Providers().Propagator; propagator != nil {
		opts = append(opts, tracing.WithPropagators(propagator))
	}

	return opts
}

// requestLogger installs the logging middleware: the request carries a state with the request ID, the route and the
// trace IDs, and the logger of the request is built the first time something asks for it (requestlog.From, the
// access log line that is written, an error path). A request that logs nothing builds none. The attributes that come
// later (the flag set, the error) are added to it through the logging middleware.
func (s *Server) requestLogger() middleware.Func {
	return func(next http.Handler) http.Handler {
		return logging.Handler(next,
			logging.WithLogger(s.logger),
			logging.WithStats(s.services.Metrics.RequestLoggerStats()),
		)
	}
}

func (s *Server) accessLog(opts ...requestlog.AccessLogOption) middleware.Func {
	return accesslog.Handler(
		accesslog.WithLogger(s.logger),
		accesslog.WithRecordFunc(requestlog.AccessLog(opts...)),
		accesslog.WithRequestSkip(requestlog.Skip(s.settings.Debug, IsQuietPath)),
	)
}

// tracingEnabled reports whether the requests are traced: there is an exporter configured (or a tracer provider was
// given to the server). Otherwise the tracing middleware is not installed, it would cost on every request for
// spans nobody receives.
func (s *Server) tracingEnabled() bool {
	return s.tracerProvider != nil || s.otelService.Enabled(&s.settings.Telemetry)
}

// tracedTooLong says that the path or the host of a request is longer than a span should carry: the caller of a
// request chooses them, up to 1 MiB.
func tracedTooLong(r *http.Request) bool {
	return len(r.URL.Path) > requestlog.MaxFieldBytes || len(r.Host) > requestlog.MaxFieldBytes
}

func (s *Server) tracing(extra ...tracing.Option) middleware.Func {
	opts := append(s.tracingOptions(), extra...)

	return func(next http.Handler) http.Handler {
		return redactTracingURL(tracing.Handler(restoreTracingURL(next), opts...))
	}
}

// notSuppressed is the filter of the server spans: a request that [skipTracing] marked starts no span (the stock
// filter of the instrumentation passes it through untouched, an incoming traceparent is not read either).
func notSuppressed(r *http.Request) bool { return !reltracing.Suppressed(r.Context()) }

// skipTracing marks the requests for the paths of observability.tracing.skipPaths: no server span is started for them
// (see [notSuppressed]) and none below them (see [reltracing.Suppress]: a span started without a recording parent
// would be the root of a trace of its own). The match is a map lookup and a short prefix list on the cleaned path, as
// the router sees it; a request that does not match builds nothing. Without entries it is the handler itself.
func (s *Server) skipTracing(next http.Handler) http.Handler {
	skip := reltracing.NewPathSet(s.settings.Telemetry.SkipPaths)
	if skip.Empty() {
		return next
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !skip.Match(cleanedPath(r.URL.EscapedPath())) {
			next.ServeHTTP(w, r)

			return
		}

		marked := r.WithContext(reltracing.Suppress(r.Context()))

		// the access log reads the route that the mux set on the copy
		defer func() { copyRequestState(r, marked) }()

		next.ServeHTTP(w, marked)
	})
}

func restoreTracingURL(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		orig, ok := r.Context().Value(origURLKey{}).(origURL)
		if !ok {
			next.ServeHTTP(w, r)

			return
		}

		restored := *r
		restored.URL = orig.url
		restored.Host = orig.host

		defer func() {
			copyRequestState(r, &restored)
		}()

		next.ServeHTTP(w, &restored)
	})
}

func redactTracingURL(traced http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL == nil || (r.URL.RawQuery == "" && r.URL.User == nil && r.URL.Fragment == "" && !tracedTooLong(r)) {
			traced.ServeHTTP(w, r)

			return
		}

		shown := r.WithContext(context.WithValue(r.Context(), origURLKey{}, origURL{url: r.URL, host: r.Host}))
		shown.URL = urlredact.WithoutSecrets(r.URL)

		if len(shown.URL.Path) > requestlog.MaxFieldBytes {
			shown.URL.Path, shown.URL.RawPath = requestlog.Bound(shown.URL.Path), ""
		}

		shown.Host = requestlog.Bound(r.Host)

		defer func() {
			copyRequestState(r, shown)
		}()

		traced.ServeHTTP(w, shown)
	})
}

// copyRequestState hands back what a handler set on the copy of a request that the tracing chain made: the route
// pattern. A traced route that starts reading multipart forms must copy MultipartForm back too, so net/http can remove
// its temporary files.
func copyRequestState(dst, src *http.Request) {
	if src.Pattern != "" {
		dst.Pattern = src.Pattern
	}
}

// cleanedPath is the path that the router sees for the escaped path of a request ([url.URL.EscapedPath]): it is
// cleaned like the listener does before the router ([cleanpath.Clean]), then every escape of a segment is decoded
// ("/%68ealth" is the route "/health"). An encoded dot ("%2e") is a dot segment and an encoded slash ("%2f") is data in
// its segment, so it is not decoded to a separator that the cleaning would have used. A path that is clean already,
// which is every path a client SDK calls, builds nothing.
func cleanedPath(escapedPath string) string {
	cleaned := cleanpath.Clean(escapedPath, cleanpath.KeepSlash)
	if !strings.Contains(cleaned, "%") {
		return cleaned
	}

	segments := strings.Split(cleaned, "/")

	for i, segment := range segments {
		decoded, err := url.PathUnescape(segment)
		if err != nil {
			return cleaned
		}

		// the mux decodes a segment and keeps an encoded slash as data of it: "/internal%2Fx" is one segment, not
		// "/internal/x", so the slash stays escaped
		segments[i] = strings.ReplaceAll(decoded, "/", "%2F")
	}

	return strings.Join(segments, "/")
}

// isCleanHealthPath reports whether an already-cleaned path matches one of the health or probe endpoints.
func isCleanHealthPath(cleaned string) bool {
	switch cleaned {
	case "/health", "/livez", "/readyz", "/startupz":
		return true
	default:
		return false
	}
}

// isSimplePath reports whether path contains no percent-escape, double slash, or dot segment prefix, so cleanpath
// would return it unchanged.
func isSimplePath(path string) bool {
	if path == "" || path[0] != '/' {
		return false
	}

	for i := range len(path) {
		c := path[i]
		if c == '%' {
			return false
		}

		if c == '/' && i+1 < len(path) && (path[i+1] == '/' || path[i+1] == '.') {
			return false
		}
	}

	return true
}

// IsHealthPath reports whether the escaped path of a request is one of the health and probe endpoints, as the router
// sees it ([cleanedPath]); a trailing slash is kept, so "/health/" is not the health endpoint (the router answers 404).
// The router, the tracing filter and the access log skip ([IsQuietPath]) all decide with it.
func IsHealthPath(escapedPath string) bool {
	return isCleanHealthPath(cleanedPath(escapedPath))
}

// IsQuietPath reports whether the access log skips a request for that escaped path: the health and probe endpoints
// ([IsHealthPath]) and the monitoring endpoints /info and /metrics of the ops listener.
func IsQuietPath(escapedPath string) bool {
	cleaned := cleanedPath(escapedPath)

	return isCleanHealthPath(cleaned) || cleaned == "/info" || cleaned == "/metrics"
}

// IsAdminPath reports whether the escaped path of a request is under /admin/, once cleaned like the listener does
// before the router (see [IsHealthPath]). The first segment is decoded ("/%61dmin/v1" is the admin route for the
// router); an encoded slash stays data in its segment, so "/admin%2fv1" is not an admin path.
func IsAdminPath(escapedPath string) bool {
	rest := strings.TrimPrefix(cleanpath.Clean(escapedPath, cleanpath.KeepSlash), "/")

	first, _, found := strings.Cut(rest, "/")
	if !found {
		return false
	}

	decoded, err := url.PathUnescape(first)

	return err == nil && decoded == "admin"
}

// keyedOpsPath reports whether a request of the ops listener is for a route that a key protects: the admin API and the
// manifest of the OpenFeature tooling.
func keyedOpsPath(r *http.Request) bool {
	return IsAdminPath(r.URL.EscapedPath()) || strings.HasPrefix(r.URL.Path, "/openfeature/")
}

// keyedMainPath reports whether a request of the main listener is for a route that a key may protect: every route but
// the health and the probes, which stay plain.
func keyedMainPath(r *http.Request) bool {
	if r.URL.RawPath == "" && isSimplePath(r.URL.Path) {
		return !isCleanHealthPath(r.URL.Path)
	}

	return !IsHealthPath(r.URL.EscapedPath())
}

// adminTracing traces the requests of the admin API of the ops listener, and no other: the probes, the scrapes and the
// other ops endpoints are noise that would flood the traces. The span is the one of the main chain (same middleware,
// outermost), so the calls that the handler makes are its children.
func (s *Server) adminTracing() middleware.Func {
	return func(next http.Handler) http.Handler {
		traced := s.tracing(tracing.WithRequestFilter(notSuppressed))(next)

		return s.skipTracing(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if IsAdminPath(r.URL.EscapedPath()) {
				traced.ServeHTTP(w, r)

				return
			}

			// a span that a handler starts below a request that has no server span would be the root of a trace of its
			// own (the manifest handler does)
			marked := r.WithContext(reltracing.Suppress(r.Context()))

			// the access log reads the route that the mux set on the copy
			defer func() { copyRequestState(r, marked) }()

			next.ServeHTTP(w, marked)
		}))
	}
}

// apiChain wraps the mux of the API listener.
func (s *Server) apiChain(mux http.Handler, httpMetrics middleware.Func) http.Handler {
	// the first middleware is the outermost: it sees the response writer of the server
	var chain []middleware.Func

	if s.tracingEnabled() {
		// the probes are polled all day: a span each is noise.
		traced := s.tracing(tracing.WithRequestFilter(func(r *http.Request) bool {
			return notSuppressed(r) && !IsHealthPath(r.URL.EscapedPath())
		}))

		chain = append(chain, func(next http.Handler) http.Handler { return s.skipTracing(traced(next)) })
	}

	chain = append(chain,
		s.requestLogger(),
		// the CORS policy of this listener refuses a preflight before any key is checked
		s.accessLog(requestlog.WithDebugRefusedPreflights()),
		cleanpath.Handler(),
		middleware.VersionHeader(s.settings.Version, s.settings.DisableVersionHeader),
		nosniff.Handler(),
		// every answer of the main listener is the answer of a route that a key may protect, but the health and the probes:
		// no key protects them, and their answers stay as they were
		middleware.ProtectedResponses(s.keys.AuthenticationEnabled, keyedMainPath, protocol.HeaderOrigin),
	)
	if httpMetrics != nil {
		chain = append(chain, httpMetrics)
	}

	return middleware.Chain(mux, append(chain, s.browser, s.recovery(metric.ListenerAPI))...)
}

// httpMetrics is the middleware of the HTTP metrics, shared by the listeners (the collectors register once), nil
// when the metrics are off or the registration failed.
func (s *Server) httpMetrics() middleware.Func {
	if !s.services.Metrics.Enabled() {
		return nil
	}

	prom, err := metrics.Handler(s.services.Metrics.Registry,
		metrics.WithSubsystem(metric.SubSystem),
		metrics.WithHistogramOpts(func(opts prometheus.HistogramOpts) prometheus.HistogramOpts {
			// Enable native histograms for all middleware histograms
			// This provides higher-fidelity latency distributions while preserving
			// classic histogram buckets for backward compatibility.
			opts.NativeHistogramBucketFactor = 1.1
			opts.NativeHistogramMaxBucketNumber = 160

			return opts
		}),
	)
	if err != nil {
		s.logger.LogAttrs(context.Background(), slog.LevelError, "impossible to register the HTTP metrics",
			slogkit.Err(err))

		return nil
	}

	return prom
}

// monitoringChain wraps the mux of the ops listener: the request log, the access log, the HTTP metrics (the admin
// API is measured there), the refusal of cross-site requests ([middleware.RefuseCrossSite]; it is logged and counted
// like any answer) and the recovery of a panic. No CORS: a browser has no reason to call this listener, and
// the Swagger UI it serves calls it from its own origin.
func (s *Server) monitoringChain(mux http.Handler, httpMetrics middleware.Func) http.Handler {
	var chain []middleware.Func
	if s.tracingEnabled() {
		chain = append(chain, s.adminTracing())
	}

	chain = append(chain,
		s.requestLogger(),
		s.accessLog(),
		cleanpath.Handler(),
		middleware.VersionHeader(s.settings.Version, s.settings.DisableVersionHeader),
		nosniff.Handler(),
		// the admin API and the manifest are behind a key
		middleware.ProtectedResponses(func() bool { return true }, keyedOpsPath),
	)
	if httpMetrics != nil {
		chain = append(chain, httpMetrics)
	}

	return middleware.Chain(mux, append(chain, middleware.RefuseCrossSite(), s.recovery(metric.ListenerOps))...)
}
