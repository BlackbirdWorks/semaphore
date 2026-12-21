package api

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/blackbirdworks/huma-middleware/middleware/cors"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/api/middleware"
	"github.com/blackbirdworks/semaphore/internal/relay/api/opentelemetry"
	"github.com/blackbirdworks/semaphore/internal/relay/configsync"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
)

const (
	// UserAuth is the authentication middleware that checks user API keys.
	UserAuth AuthMiddlewareType = "USER"
	// AdminAuth is the authentication middleware that checks the admin API key.
	AdminAuth AuthMiddlewareType = "ADMIN"
)

// AuthMiddlewareType is the kind of authentication middleware of the API.
type AuthMiddlewareType = string

// Option customizes the Server that New creates.
type Option func(*Server)

// ListenFunc binds an address; the default binds with [net.ListenConfig].
type ListenFunc func(ctx context.Context, network, address string) (net.Listener, error)

// usageSource is what the usage endpoints read from.
type usageSource struct {
	readers service.UsageReaders
	flags   service.FlagKeyLister
	now     func() time.Time
}

// Server is the struct that represents the API server.
type Server struct {
	usage    usageSource
	resolver service.FlagSetResolver
	services service.Services
	// otelService is shared by every copy of the server (New returns it by value): the routes read its state after Init.
	otelService        *opentelemetry.OtelService
	tracerProvider     trace.TracerProvider
	meterProvider      metric.MeterProvider
	listen             ListenFunc
	listener           net.Listener
	monitoringListener net.Listener
	propagator         propagation.TextMapPropagator
	apiHandler         http.Handler
	monitoringHandler  http.Handler
	listenerRoutes     ListenerRoutes
	logger             *slog.Logger
	stop               context.CancelFunc
	stopped            chan struct{}
	exit               func()
	// stopCtx ends when Stop or Shutdown ran, stop ends it.
	stopCtx     context.Context //nolint:containedctx // the stop request, read by the start and the servers
	shutdown    *shutdownState
	certs       *certRegistry
	startupStep func(ctx context.Context)
	// httpMetricsMw caches the registered Prometheus HTTP middleware so initTelemetry route rebuilds do not
	// attempt to re-register the same collectors on the registry.
	httpMetricsMw middleware.Func
	// browser is the CORS middleware of the main listener, built once by [New].
	browser middleware.Func
	// configGate starts the flag source checks that requests ask for; StartWithContext runs it.
	configGate             *configsync.Gate
	keys                   service.APIKeys
	settings               Settings
	readTimeout            time.Duration
	readHeaderTimeout      time.Duration
	writeTimeout           time.Duration
	idleTimeout            time.Duration
	installGlobalTelemetry bool
	// otelHandedIn is true when the caller gave the service (WithOtelService): it starts and stops it.
	otelHandedIn   bool
	httpMetricsSet bool
}

// ListenerRoutes are the routes each listener serves, as registered on its router: method and path, sorted, with the
// route that answers 404 to every other request.
type ListenerRoutes struct {
	// Main are the routes of the main listener: the client SDK APIs.
	Main []string
	// Ops are the routes of the ops listener, empty when no ops port is defined.
	Ops []string
}

// WithListener makes the HTTP server serve on an already bound listener instead of binding the configured
// address. A caller that needs a free port keeps it bound until the server uses it, instead of closing it
// and hoping that nothing else takes the port before the server binds it. The server owns the listener: it
// closes it when it stops, or when it is stopped before it started.
func WithListener(l net.Listener) Option {
	return func(s *Server) { s.listener = l }
}

// WithListenFunc replaces the binding of the configured addresses. A test that checks the address the server binds
// gives it a function that records the address and returns a listener that is already bound.
func WithListenFunc(listen ListenFunc) Option {
	return func(s *Server) { s.listen = listen }
}

// WithMonitoringListener is WithListener for the monitoring server: it serves on the given bound listener
// instead of binding the configured monitoring port. The monitoring port must still be configured (it
// decides whether a monitoring server exists). The server owns the listener.
func WithMonitoringListener(l net.Listener) Option {
	return func(s *Server) { s.monitoringListener = l }
}

// WithExit sets what the server does after it logged a fatal error (a failed bind, ...). The default does nothing
// more: the server stops serving and the caller decides. The relay proxy exits the process with the status 1, a
// test ends the goroutine of the server only.
func WithExit(exit func()) Option {
	return func(s *Server) { s.exit = exit }
}

// WithGlobalTelemetry makes the server install its OpenTelemetry tracer provider, error handler and
// propagator as the process-wide ones when it starts. Only the startup wiring (main) asks for it: the
// OpenTelemetry API has no other way to give a provider to the instrumented libraries.
func WithGlobalTelemetry() Option {
	return func(s *Server) { s.installGlobalTelemetry = true }
}

// WithOtelService gives the server the OpenTelemetry service that the startup wiring already started, so that the
// clients of the core are built with its providers before the server exists. The caller owns the service: the server
// does not initialise it again (a failed start was logged once, by the caller) and does not stop it. The caller stops
// it last, after the core, so that the spans of the core's own stop are exported.
func WithOtelService(telemetry *opentelemetry.OtelService) Option {
	return func(s *Server) {
		s.otelService = telemetry
		s.otelHandedIn = true
	}
}

// WithStartupStep adds a step that [Server.StartWithContext] runs after the tracing initialisation and before the
// servers serve; ctx ends when a stop is requested. A test uses it to hold the start.
func WithStartupStep(step func(ctx context.Context)) Option {
	return func(s *Server) { s.startupStep = step }
}

// WithReadTimeout sets how long a request may take to be read, its body included: the servers close the connection
// of a client that is slower. The default is 30 seconds, the uploads (data collector, flag configuration) are bound
// by the same duration. A duration of zero or less means no bound at all, for the servers and for the uploads: it is
// for an embedder that bounds the reads elsewhere (a proxy in front, a test), the relay proxy itself never sets it.
func WithReadTimeout(d time.Duration) Option {
	return func(s *Server) { s.readTimeout = d }
}

// WithReadHeaderTimeout sets how long a client has to send the request line and the headers. The default is 10 seconds.
// Zero leaves it to ReadTimeout (net/http's rule). A negative duration is not a way to switch it off (net/http would
// take it as no bound at all): it keeps the default.
func WithReadHeaderTimeout(d time.Duration) Option {
	return func(s *Server) {
		if d >= 0 {
			s.readHeaderTimeout = d
		}
	}
}

// WithIdleTimeout sets how long a kept-alive connection may stay silent between two requests. The default is 120
// seconds: above the idle timeout of the usual load balancers (60 seconds) and the polling interval of the providers,
// so a poller keeps its connection. Zero falls back to ReadTimeout (net/http's rule). A negative duration is not a way
// to switch it off (net/http would take it as no bound at all): it keeps the default.
func WithIdleTimeout(d time.Duration) Option {
	return func(s *Server) {
		if d >= 0 {
			s.idleTimeout = d
		}
	}
}

// WithWriteTimeout sets the WriteTimeout of the API listener (the ops listener has none): how long a response that is
// not a change stream has, counted from the end of the request headers by net/http, so a slow request body and the
// handler use part of it. The default is 60 seconds. Zero sets no deadline, for an embedder that bounds the writes
// elsewhere. A negative duration keeps the default (net/http would take it as no deadline too). The change streams
// (SSE and WebSocket) are not cut by it.
func WithWriteTimeout(d time.Duration) Option {
	return func(s *Server) {
		if d >= 0 {
			s.writeTimeout = d
		}
	}
}

// WithMeterProvider sets the meter provider of the HTTP server metrics of the requests (the metrics that the tracing
// middleware reports). Without it the server uses the one of its OpenTelemetry service.
func WithMeterProvider(provider metric.MeterProvider) Option {
	return func(s *Server) { s.meterProvider = provider }
}

// WithTracing sets the tracer provider and the propagator of the spans of the requests. Without it the server
// uses the global ones of OpenTelemetry (the ones the telemetry installed at startup).
func WithTracing(provider trace.TracerProvider, propagator propagation.TextMapPropagator) Option {
	return func(s *Server) {
		s.tracerProvider = provider
		s.propagator = propagator
	}
}

// WithFlagSetResolver makes the server find the flag set of an API key with the resolver: this is how the evaluation
// API is served from the config v2 core. The monitoring service and the metrics come from the services.
func WithFlagSetResolver(resolver service.FlagSetResolver) Option {
	return func(s *Server) { s.resolver = resolver }
}

// WithUsage makes the admin API read the usage counters: readers gives the reader of the store of each exporter that
// writes them, flags lists the flags of a flag set, now is the clock of the end of a period that has none (nil is the
// wall clock). Without it the usage endpoints answer that no exporter writes usage to a store.
func WithUsage(readers service.UsageReaders, flags service.FlagKeyLister, now func() time.Time) Option {
	return func(s *Server) { s.usage = usageSource{readers: readers, flags: flags, now: now} }
}

// New is used to create a new instance of the API server.
func New(settings *Settings,
	keys service.APIKeys,
	services *service.Services,
	logger *slog.Logger,
	opts ...Option,
) (Server, error) {
	browser, err := cors.Handler(browserPolicy()...)
	if err != nil {
		return Server{}, fmt.Errorf("the CORS policy of the listeners: %w", err)
	}

	stopCtx, stop := context.WithCancel(context.Background())

	otelService := opentelemetry.NewOtelService()

	srv := Server{
		settings:    *settings,
		browser:     browser,
		keys:        keys,
		services:    *services,
		logger:      logger,
		exit:        func() {},
		otelService: &otelService,
		stopCtx:     stopCtx,
		stop:        stop,
		stopped:     make(chan struct{}),
		shutdown:    &shutdownState{},
		certs:       &certRegistry{},
		readTimeout: defaultReadTimeout,

		readHeaderTimeout: defaultReadHeaderTimeout,
		idleTimeout:       defaultIdleTimeout,
		writeTimeout:      defaultWriteTimeout,
	}
	for _, opt := range opts {
		opt(&srv)
	}
	// the metrics (Go runtime and HTTP server) are set up before the routes: the middleware gets the meter provider
	// of the service when it is built.
	// a service that was handed in was initialised by its owner, which logged a failure: it is not tried again
	if !srv.otelHandedIn {
		err = srv.otelService.InitMetrics(context.Background(), &srv.settings.Telemetry)
		if err != nil {
			logger.LogAttrs(context.Background(), slog.LevelError,
				"error while initializing OTel metrics, continuing without OTel metrics", slogkit.Err(err))
		}
	}

	err = srv.initRoutes()
	if err != nil {
		return Server{}, err
	}

	return srv, nil
}

// Handler returns the handler that serves the main listener: the endpoints a client SDK calls, nothing else.
func (s *Server) Handler() http.Handler { return s.apiHandler }

// OpsHandler returns the handler that serves the ops listener (admin, health, probes, info, metrics, profiler and API
// documents), nil when no ops port is defined: the relay then serves none of them.
func (s *Server) OpsHandler() http.Handler { return s.monitoringHandler }

// Routes returns the routes of both listeners. Every route is recorded when it is registered, so the list is what the
// listeners serve.
func (s *Server) Routes() ListenerRoutes { return s.listenerRoutes }

// flagSets returns what finds the flag set of an API key: the resolver of the option. It returns a nil interface when
// there is none, the handlers answer 500 then.
//
//nolint:ireturn // the seam of the HTTP layer: the core adapter and the engine clients of the tests are implementations
func (s *Server) flagSets() service.FlagSetResolver { return s.resolver }
