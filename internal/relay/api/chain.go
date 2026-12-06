package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"path"
	"strings"

	"github.com/blackbirdworks/huma-middleware/middleware/accesslog"
	"github.com/blackbirdworks/huma-middleware/middleware/cleanpath"
	"github.com/blackbirdworks/huma-middleware/middleware/logging"
	"github.com/blackbirdworks/huma-middleware/middleware/recovery"
	"github.com/blackbirdworks/huma-middleware/middleware/tracing"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/blackbirdworks/semaphore/internal/relay/api/middleware"
	"github.com/blackbirdworks/semaphore/internal/relay/api/opentelemetry"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/requestlog"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	reltracing "github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// This file is the one place where the middleware that wrap a whole listener are assembled. They are plain
// http.Handler wrappers around the mux, the first one is the outermost:
//
//  1. tracing (OpenTelemetry server span, the library does it with otelhttp), only when OpenTelemetry is
//     configured: without an exporter there is nothing to send and the middleware is not installed. It is outside
//     the logging, so the request logger and the access log know the trace and span IDs;
//  2. the request logger: the logger of the request, in the context of every request, with the request ID;
//  3. the access log, with the status that was sent (a recovered panic is a 500 record, at the error level). It is
//     outside cleanpath: it logs the request as the client sent it, an unclean path included;
//  4. cleanpath: the path is cleaned (double slash, dot segments) before the mux routes it;
//  5. the version header and X-Content-Type-Options: nosniff, so that every answer carries them, the 500 of a
//     recovered panic included;
//  6. the request body dump (debug level) and the HTTP metrics (API listener only);
//  7. CORS (answers the preflight requests, so these are logged, traced and counted too);
//  0. the outer guard, outermost: it acts only when a panic escapes the whole chain (a panic of one of the middleware
//     below, which the recovery of 8 does not cover);
//  8. the panic recovery, innermost: it logs the panic with the error level and answers 500, which the middleware
//     above (access log, spans, metrics) then see like any other 500.
//
// The order matters: the mux sets the route of the request ([http.Request.Pattern]) on the request it receives.
// The middleware that copy the request (tracing, request logger, cleanpath) give the pattern back to the request they
// received, so the ones that read the route after the request was served (the span name, the access log) see it. The
// metrics label reads it as well and sits next to the mux.
//
// The health and probe endpoints of the main listener are not traced and their body is not dumped; the access log and
// the HTTP metrics see them like any request (the access log skips /health unless the debug level is on).
//
// The ops listener has the same chain, with the tracing of the admin API only (the other endpoints are not traced)
// and without the body dump. The authentication and the ETag are per route: they are middleware of the operations.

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
	if meter := s.meterProvider; meter != nil {
		opts = append(opts, tracing.WithMeterProvider(meter))
	} else if provider := s.otelService.MeterProvider(); provider != nil {
		opts = append(opts, tracing.WithMeterProvider(provider))
	}

	if s.tracerProvider != nil {
		opts = append(opts, tracing.WithTracerProvider(s.tracerProvider))
	}

	if s.propagator != nil {
		opts = append(opts, tracing.WithPropagators(s.propagator))
	}

	return opts
}

// requestLogger installs the logging middleware: the request carries a state with the request ID, the route and the
// trace IDs, and the logger of the request is built the first time something asks for it (requestlog.From, the
// access log line that is written, an error path). A request that logs nothing builds none. The attributes that come
// later (the flag set, the error) are added to it through the logging middleware.
func (s *Server) requestLogger() middleware.Func {
	return func(next http.Handler) http.Handler {
		return logging.Handler(next, logging.WithLogger(s.logger))
	}
}

func (s *Server) accessLog() middleware.Func {
	return accesslog.Handler(
		accesslog.WithLogger(s.logger),
		accesslog.WithRecordFunc(requestlog.AccessLog()),
		accesslog.WithRequestSkip(requestlog.Skip(s.settings.Debug)),
	)
}

// tracingEnabled reports whether the requests are traced: there is an exporter configured (or a tracer provider was
// given to the server). Otherwise the tracing middleware is not installed, it would cost on every request for
// spans nobody receives.
func (s *Server) tracingEnabled() bool {
	return s.tracerProvider != nil || opentelemetry.Enabled(&s.settings.Telemetry)
}

func (s *Server) tracing(extra ...tracing.Option) middleware.Func {
	return func(next http.Handler) http.Handler {
		return tracing.Handler(next, append(s.tracingOptions(), extra...)...)
	}
}

// IsHealthPath reports whether the path of a request is one of the health and probe endpoints, once cleaned like the
// listener does before the router. It builds nothing for a path that is clean already, which is every path a client
// SDK calls: the answer is the one of [path.Clean]("/"+requestPath) in every case.
func IsHealthPath(requestPath string) bool {
	rel := cleanedPath(requestPath)

	for _, health := range healthPaths() {
		if len(health) == len(rel)+1 && health[1:] == rel {
			return true
		}
	}

	return false
}

// IsAdminPath reports whether the path of a request is under /admin/, once cleaned like the listener does before the
// router (see [IsHealthPath]).
func IsAdminPath(requestPath string) bool {
	return strings.HasPrefix(cleanedPath(requestPath), "admin/")
}

// cleanedPath returns [path.Clean]("/"+requestPath) without its leading slash. A path that has no empty segment, no
// segment that starts with a dot and no trailing slash is its own clean form, and it is returned as it is (the
// answer for a slash is the empty string); any other path is cleaned.
func cleanedPath(requestPath string) string {
	rel := strings.TrimLeft(requestPath, "/")
	if rel == "" || (!strings.HasPrefix(rel, ".") && !strings.HasSuffix(rel, "/") &&
		!strings.Contains(rel, "//") && !strings.Contains(rel, "/.")) {
		return rel
	}

	return strings.TrimPrefix(path.Clean("/"+requestPath), "/")
}

// adminTracing traces the requests of the admin API of the ops listener, and no other: the probes, the scrapes and the
// other ops endpoints are noise that would flood the traces. The span is the one of the main chain (same middleware,
// outermost), so the calls that the handler makes are its children.
func (s *Server) adminTracing() middleware.Func {
	return func(next http.Handler) http.Handler {
		traced := s.tracing()(next)

		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if IsAdminPath(r.URL.Path) {
				traced.ServeHTTP(w, r)

				return
			}

			next.ServeHTTP(w, r)
		})
	}
}

// apiChain wraps the mux of the API listener.
func (s *Server) apiChain(mux http.Handler, httpMetrics middleware.Func) http.Handler {
	var chain []middleware.Func
	if s.tracingEnabled() {
		// the probes are polled all day: a span each is noise.
		chain = append(chain, s.tracing(tracing.WithRequestFilter(func(r *http.Request) bool {
			return !IsHealthPath(r.URL.Path)
		})))
	}

	chain = append(chain,
		s.requestLogger(),
		s.accessLog(),
		cleanpath.Handler(),
		middleware.VersionHeader(s.settings.Version, s.settings.DisableVersionHeader),
		middleware.NoSniff(),
		middleware.BodyDump(bodyDumpSkipper(s.logger), bodyDumpHandler()),
	)
	if httpMetrics != nil {
		chain = append(chain, httpMetrics)
	}

	return middleware.Chain(mux, s.withGuards(metric.ListenerAPI, chain)...)
}

// withGuards puts the outer guard in front of the middleware of a listener, and CORS and the recovery of a handler
// behind them.
func (s *Server) withGuards(listener string, chain []middleware.Func) []middleware.Func {
	out := make([]middleware.Func, 0, len(chain)+extraGuards)
	out = append(out, s.outerGuard(listener))
	out = append(out, chain...)

	return append(out, middleware.CORS(), s.recovery(listener))
}

// httpMetrics is the middleware of the HTTP metrics, shared by the listeners (the collectors register once), nil
// when the metrics are off or the registration failed.
func (s *Server) httpMetrics() middleware.Func {
	if !s.services.Metrics.Enabled() {
		return nil
	}

	prom, err := middleware.Prometheus(middleware.PrometheusConfig{
		Subsystem:  metric.SubSystem,
		Registerer: s.services.Metrics.Registry,
		HistogramOptsFunc: func(opts prometheus.HistogramOpts) prometheus.HistogramOpts {
			// Enable native histograms for all middleware histograms
			// This provides higher-fidelity latency distributions while preserving
			// classic histogram buckets for backward compatibility.
			opts.NativeHistogramBucketFactor = 1.1
			opts.NativeHistogramMaxBucketNumber = 160

			return opts
		},
	})
	if err != nil {
		s.logger.LogAttrs(context.Background(), slog.LevelError, "impossible to register the HTTP metrics",
			slogkit.Err(err))

		return nil
	}

	return prom
}

// monitoringChain wraps the mux of the ops listener: the request log, the access log, the HTTP metrics (the admin
// API is measured there), the CORS rules and the recovery of a panic.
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
		middleware.NoSniff(),
	)
	if httpMetrics != nil {
		chain = append(chain, httpMetrics)
	}

	return middleware.Chain(mux, s.withGuards(metric.ListenerOps, chain)...)
}

// extraGuards is the number of guards that withGuards adds to the chain: the outer guard, CORS and the recovery.
const extraGuards = 3

// recovery turns a panic of a handler into a 500 with the error body of the relay proxy; the library logs it with
// the error level through the request logger and marks the span, and the panic is counted for the listener, also when
// the response had started (then nothing more is written). The recovery is inside the access log, the span and the
// HTTP metrics, which see the 500 like any other. A panic of a middleware outside it (CORS, the metrics, the access
// log, the request logger) is the business of [Server.outerGuard].
func (s *Server) recovery(listener string) middleware.Func {
	debug := s.settings.Debug
	counter := s.services.Metrics.HTTPPanic(listener, metric.PanicLayerHandler)

	return recovery.Handler(
		recovery.WithLogger(slog.New(&panicLog{counter: counter, logger: logging.FromContext})),
		recovery.WithRequestHandler(func(w http.ResponseWriter, r *http.Request, recovered any) {
			err := &recovery.PanicError{Value: recovered}
			requestlog.RecordError(r.Context(), err)

			helper.WriteError(w, r, err, debug)
		}),
	)
}

// outerGuard is the outermost middleware of a listener. It does nothing for a request that is served without a panic
// (one deferred call, no allocation). A panic that escapes every other middleware (CORS, the metrics, the access log,
// the request logger, cleanpath: a panic of a handler is recovered inside, see [Server.recovery]) is logged once at the
// error level through the logger of the server (the logger of the request may not exist yet), counted under the
// listener and the middleware layer, and answered with a 500 in the error body of the relay. The panic that net/http
// uses to abort a response ([http.ErrAbortHandler]) is passed on, as it is the way to end a connection. The guard
// cannot see whether the response had started (the writer is the one of net/http; a wrapper costs one allocation per
// request, measured): after the response started the 500 body is appended to it.
func (s *Server) outerGuard(listener string) middleware.Func {
	debug := s.settings.Debug
	counter := s.services.Metrics.HTTPPanic(listener, metric.PanicLayerMiddleware)
	ctx := logctx.With(context.Background(), s.logger)

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer func() {
				recovered := recover()
				if recovered == nil {
					return
				}

				if isAbort(recovered) {
					panic(recovered)
				}

				panicguard.ReportOutside(ctx, listener, recovered)

				if counter != nil {
					counter.Inc()
				}

				helper.WriteError(w, r, &recovery.PanicError{Value: recovered}, debug)
			}()

			next.ServeHTTP(w, r)
		})
	}
}

// isAbort reports whether a recovered value is the panic that net/http uses to abort a response.
func isAbort(recovered any) bool {
	err, ok := recovered.(error)

	return ok && errors.Is(err, http.ErrAbortHandler)
}

// panicLog is the log handler that the recovery instances log through: it counts each record the library writes for
// a recovered panic (the library writes one for every panic, whether the response had started or not) and passes the
// record to the logger that the instance stands for: the one of the request, or the one of the server.
type panicLog struct {
	counter prometheus.Counter
	logger  func(context.Context) *slog.Logger
}

var _ slog.Handler = (*panicLog)(nil)

// Enabled implements [slog.Handler]: the library logs a panic at the error level, and the count must not depend on
// the level of the logger.
func (*panicLog) Enabled(context.Context, slog.Level) bool { return true }

// Handle implements [slog.Handler].
func (h *panicLog) Handle(ctx context.Context, record slog.Record) error {
	if h.counter != nil {
		h.counter.Inc()
	}

	next := h.logger(ctx).Handler()
	if !next.Enabled(ctx, record.Level) {
		return nil
	}

	err := next.Handle(ctx, record)
	if err != nil {
		return fmt.Errorf("log the recovered panic: %w", err)
	}

	return nil
}

// WithAttrs implements [slog.Handler].
func (h *panicLog) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &panicLog{counter: h.counter, logger: func(ctx context.Context) *slog.Logger {
		return slog.New(h.logger(ctx).Handler().WithAttrs(attrs))
	}}
}

// WithGroup implements [slog.Handler].
func (h *panicLog) WithGroup(name string) slog.Handler {
	return &panicLog{counter: h.counter, logger: func(ctx context.Context) *slog.Logger {
		return slog.New(h.logger(ctx).Handler().WithGroup(name))
	}}
}
