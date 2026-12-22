package opentelemetry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"go.opentelemetry.io/contrib/exporters/autoexport"
	"go.opentelemetry.io/contrib/instrumentation/runtime"
	"go.opentelemetry.io/contrib/propagators/autoprop"
	"go.opentelemetry.io/contrib/samplers/jaegerremote"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.40.0"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// Environment variables that turn a signal on or off. The SDK and the contrib packages read the values; the relay only
// decides whether to start at all, because its default is off (the SDK default would export to localhost).
const (
	envSDKDisabled     = "OTEL_SDK_DISABLED"
	envEndpoint        = "OTEL_EXPORTER_OTLP_ENDPOINT"
	envTracesEndpoint  = "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"
	envMetricsEndpoint = "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"
	envTracesExporter  = "OTEL_TRACES_EXPORTER"
	envMetricsExporter = "OTEL_METRICS_EXPORTER"
	exporterNone       = "none"
)

const (
	defaultSamplerURL              = "http://localhost:5778/sampling"
	defaultSamplingRefreshInterval = 1 * time.Minute
	defaultSamplingMaxOperations   = 256
)

// OtelService owns the OpenTelemetry providers of the relay proxy: the tracer provider and, with the same
// configuration, the meter provider (Go runtime metrics, and the HTTP server metrics of the requests).
type OtelService struct {
	otelTraceProvider *sdktrace.TracerProvider
	otelExporter      sdktrace.SpanExporter
	closeSampler      func()
	meterProvider     *sdkmetric.MeterProvider
	// metricReader replaces the reader built from the OTEL_* environment, see WithMetricReader.
	metricReader sdkmetric.Reader
	// spanExporter replaces the exporter built from the OTEL_* environment, see WithSpanExporter.
	spanExporter sdktrace.SpanExporter
	// propagation is the propagator of the relay, built once (see [OtelService.Propagator]); a pointer, so that the
	// copies of the service share it.
	propagation *propagationOnce
	// getenv reads the environment; nil is the variables of the process, see [WithGetenv].
	getenv func(string) string
}

// propagationOnce is the propagator of the relay and the sorted names of the fields it handles, built on first use.
type propagationOnce struct {
	propagator textMapPropagator
	fields     []string
	once       sync.Once
}

// Option customizes an OtelService.
type Option func(*OtelService)

// textMapPropagator wraps [propagation.TextMapPropagator] so newPropagator returns a concrete type.
type textMapPropagator struct {
	propagation.TextMapPropagator
}

// traceSampler holds an optional [sdktrace.Sampler] selected at startup.
type traceSampler struct {
	sampler sdktrace.Sampler
	close   func()
}

// jaegerSamplerOptions are the settings of the Jaeger remote sampler.
type jaegerSamplerOptions struct {
	url             string
	refreshInterval time.Duration
	maxOperations   int
}

// WithMetricReader makes the metrics go to the reader instead of the exporter that the OTEL_* environment
// variables select. It is for the tests, which read the metrics themselves.
func WithMetricReader(reader sdkmetric.Reader) Option {
	return func(s *OtelService) { s.metricReader = reader }
}

// WithSpanExporter makes the spans go to the exporter instead of the one that the OTEL_* environment variables
// select. It is for the tests, which read the spans themselves.
func WithSpanExporter(exporter sdktrace.SpanExporter) Option {
	return func(s *OtelService) { s.spanExporter = exporter }
}

// NewOtelService returns an OtelService, with no provider: Init creates them.
func NewOtelService(opts ...Option) OtelService {
	s := OtelService{propagation: &propagationOnce{}}
	for _, opt := range opts {
		opt(&s)
	}

	return s
}

// MeterProvider returns the meter provider of the service, nil when OpenTelemetry is not configured or InitMetrics
// was not called.
func (s *OtelService) MeterProvider() *sdkmetric.MeterProvider { return s.meterProvider }

// TracerProvider returns the tracer provider of the service, nil when tracing is off.
func (s *OtelService) TracerProvider() *sdktrace.TracerProvider { return s.otelTraceProvider }

// Providers returns the tracer provider, the meter provider and the propagator of the service as the values that the
// clients of the relay are built with. The tracer provider is the one that decides: with tracing off the result is
// the zero value, and no client is instrumented.
func (s *OtelService) Providers() tracing.Providers {
	if s.otelTraceProvider == nil {
		return tracing.Providers{}
	}

	var meter metric.MeterProvider
	if s.meterProvider != nil {
		meter = s.meterProvider
	}

	return tracing.New(s.otelTraceProvider, meter, s.built().propagator)
}

// Enabled reports whether tracing is on: an endpoint of the bootstrap file or of the standard variables (the general
// one or the one of the traces), or an exporter chosen with OTEL_TRACES_EXPORTER, and neither OTEL_SDK_DISABLED=true
// nor OTEL_TRACES_EXPORTER=none. With none of these OpenTelemetry stays off: the relay does not export to localhost by
// default.
//
// getenv reads the environment (the variable of the process when nil, see [WithGetenv]).
func Enabled(getenv func(string) string, cfg *Settings) bool {
	return signalOn(envReader(getenv), cfg, envTracesEndpoint, envTracesExporter)
}

// Enabled is [Enabled] with the environment of the service; it is safe on a nil service (the variables of the
// process).
func (s *OtelService) Enabled(cfg *Settings) bool { return Enabled(s.env(), cfg) }

// envReader is getenv, or the variable of the process when it is nil: the one place where the package reads it.
func envReader(getenv func(string) string) func(string) string {
	if getenv == nil {
		return os.Getenv
	}

	return getenv
}

// WithGetenv makes the service read the environment through getenv instead of the variables of the process. The
// tests give a map-backed function, so they need no t.Setenv. It does not change what the SDK reads when it builds
// its exporters: that is always the variables of the process.
func WithGetenv(getenv func(string) string) Option {
	return func(s *OtelService) { s.getenv = getenv }
}

// metricsEnabled is [Enabled] for the metrics.
func metricsEnabled(getenv func(string) string, cfg *Settings) bool {
	return signalOn(getenv, cfg, envMetricsEndpoint, envMetricsExporter)
}

func signalOn(getenv func(string) string, cfg *Settings, signalEndpoint, signalExporter string) bool {
	if cfg.SDKDisabled || strings.EqualFold(getenv(envSDKDisabled), "true") {
		return false
	}

	exporter := getenv(signalExporter)
	if exporter == exporterNone {
		return false
	}

	return cfg.OTLPEndpoint != "" || cfg.ExporterOTLPEndpoint != "" || getenv(envEndpoint) != "" ||
		getenv(signalEndpoint) != "" || exporter != ""
}

// ExportEnvironment gives the OTLP endpoint and the sampler of the bootstrap file to the OpenTelemetry SDK, which
// reads them from OTEL_EXPORTER_OTLP_ENDPOINT and OTEL_TRACES_SAMPLER. The bootstrap file wins: a value it sets
// replaces the variable (and the endpoints of one signal, which would take precedence over the general one); a value it
// leaves out is not touched, and the SDK reads the variable. It changes the environment of the process, so it belongs
// to the startup wiring (main): call it once, before Init.
func ExportEnvironment(getenv func(string) string, cfg *Settings) {
	getenv = envReader(getenv)

	if !Enabled(getenv, cfg) && !metricsEnabled(getenv, cfg) {
		return
	}
	// jaeger_remote is built here, any other sampler is the one the SDK builds from the variable
	if cfg.Sampler != "" && cfg.Sampler != samplerJaegerRemote {
		//nolint:errcheck // process env key is constant; bootstrap validates value
		_ = os.Setenv(envSampler, cfg.Sampler)
	}

	if endpoint := bootstrapEndpoint(cfg); endpoint != "" {
		//nolint:errcheck // process env key is constant; bootstrap validates value
		_ = os.Setenv(envEndpoint, endpoint)
		//nolint:errcheck // process env key is constant; bootstrap validates value
		_ = os.Unsetenv(envTracesEndpoint)
		//nolint:errcheck // process env key is constant; bootstrap validates value
		_ = os.Unsetenv(envMetricsEndpoint)
	}
}

// bootstrapEndpoint is the endpoint that the bootstrap file sets, empty when it sets none.
func bootstrapEndpoint(cfg *Settings) string {
	return firstNonEmpty(cfg.OTLPEndpoint, cfg.ExporterOTLPEndpoint)
}

// resolveServiceName is the service name of the resource and where it comes from: the bootstrap file, then
// OTEL_SERVICE_NAME, then service.name of OTEL_RESOURCE_ATTRIBUTES (the SDK reads both), then semaphore.
func resolveServiceName(cfg *Settings) (string, string) {
	if cfg.ServiceName != "" {
		return cfg.ServiceName, sourceBootstrap
	}

	value, ok := resource.Environment().Set().Value(semconv.ServiceNameKey)
	if ok && value.AsString() != "" {
		return value.AsString(), sourceEnvironment
	}

	return defaultServiceLabel, sourceDefault
}

// Init creates the OpenTelemetry tracer provider of the service. It does not change any process-wide
// state: Install does, and is called by the startup wiring only.
func (s *OtelService) Init(ctx context.Context, cfg *Settings) error {
	// the startup wiring initialises the service before the clients are built, and the server calls Init again
	if !s.Enabled(cfg) || s.otelTraceProvider != nil {
		return nil
	}

	exporter := s.spanExporter

	if exporter == nil {
		var err error

		exporter, err = autoexport.NewSpanExporter(ctx)
		if err != nil {
			return fmt.Errorf("initializing OTel exporter: %w", err)
		}
	}

	serviceName, _ := resolveServiceName(cfg)

	sampler, err := initSampler(s.env(), serviceName, cfg)
	if err != nil {
		if s.spanExporter == nil {
			//nolint:errcheck // best-effort rollback after init failure
			_ = exporter.Shutdown(ctx)
		}

		return fmt.Errorf("initializing OTel sampler: %w", err)
	}

	res, err := initResource(ctx, cfg)
	if err != nil {
		if sampler.close != nil {
			sampler.close()
		}

		if s.spanExporter == nil {
			//nolint:errcheck // best-effort rollback after init failure
			_ = exporter.Shutdown(ctx)
		}

		return fmt.Errorf("initializing OTel resources: %w", err)
	}

	exporter = withExportState(logctx.From(ctx), exporter)
	s.otelExporter = exporter
	s.closeSampler = sampler.close

	tpOpts := []sdktrace.TracerProviderOption{
		sdktrace.WithSpanProcessor(tracing.NewSuppressFilter(sdktrace.NewBatchSpanProcessor(exporter))),
		sdktrace.WithResource(res),
	}
	if sampler.sampler != nil {
		tpOpts = append(tpOpts, sdktrace.WithSampler(sampler.sampler))
	}

	s.otelTraceProvider = sdktrace.NewTracerProvider(tpOpts...)

	return nil
}

// InitMetrics creates the OpenTelemetry meter provider of the service and starts the Go runtime metrics on it, when
// OpenTelemetry is configured (same condition as the tracer provider). The metrics are exported like the traces:
// the protocol, the endpoint and the headers follow the OTEL_EXPORTER_OTLP_* variables, and OTEL_METRICS_EXPORTER
// selects the exporter (none disables the export). The export interval is the one of the SDK.
// It changes no process-wide state: the meter provider is given where it is used (MeterProvider).
func (s *OtelService) InitMetrics(ctx context.Context, cfg *Settings) error {
	if !metricsEnabled(s.env(), cfg) || s.meterProvider != nil {
		return nil
	}

	res, err := initResource(ctx, cfg)
	if err != nil {
		return fmt.Errorf("initializing OTel resources: %w", err)
	}

	reader := s.metricReader
	if reader == nil {
		reader, err = autoexport.NewMetricReader(ctx)
		if err != nil {
			return fmt.Errorf("initializing OTel metric exporter: %w", err)
		}
	}

	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader), sdkmetric.WithResource(res))

	err = runtime.Start(runtime.WithMeterProvider(provider))
	if err != nil {
		shutdownErr := provider.Shutdown(ctx)
		if shutdownErr != nil {
			logctx.From(ctx).LogAttrs(ctx, slog.LevelWarn, "the meter provider did not shut down cleanly",
				slogkit.Err(shutdownErr))
		}

		return fmt.Errorf("starting the Go runtime metrics: %w", err)
	}

	s.meterProvider = provider

	return nil
}

// Install makes the tracer provider of the service (or a no-op one when Init found OpenTelemetry disabled)
// the global OpenTelemetry provider, with the error handler and the propagator of the relay proxy.
// The OpenTelemetry API only offers process-wide registration, so it is the startup wiring (main) that
// asks for it. The logger of the relay is the one ctx carries ([logctx.From]).
func (s *OtelService) Install(ctx context.Context) {
	logger := logctx.From(ctx)

	// the SDK logs through logr: its messages go to the logger of the relay (the debug level shows them), for the
	// metrics as well as for the traces
	otel.SetLogger(logr.FromSlogHandler(logger.Handler()))

	// the errors of the exporters go to the relay log, for the metrics as well as for the traces
	if s.otelTraceProvider != nil || s.meterProvider != nil {
		otel.SetErrorHandler(newErrorHandler(ctx))
	}

	if s.otelTraceProvider == nil {
		otel.SetTracerProvider(noop.NewTracerProvider())

		return
	}

	otel.SetTracerProvider(s.otelTraceProvider)
	otel.SetTextMapPropagator(s.built().propagator)
}

// newErrorHandler logs the OTel errors rather than the default log package. The handler has no context of its
// own: it logs with the values of ctx (the logger among them), and keeps logging once ctx is cancelled (the errors of
// the shutdown). A failed export is left to the state lines of [stateExporter], which tell it once; any other error is
// logged the first time of its class and then at most once every [exportRemindEvery], with the number of the errors
// that were left out, so that a failing SDK neither goes unseen nor fills the log.
func newErrorHandler(ctx context.Context) otel.ErrorHandlerFunc {
	logCtx := context.WithoutCancel(ctx)
	logger := logctx.From(ctx)

	var (
		mu     sync.Mutex
		last   = make(map[connectcheck.Class]time.Time)
		missed = make(map[connectcheck.Class]int)
	)

	return otel.ErrorHandlerFunc(func(err error) {
		if _, ok := errors.AsType[*toldError](err); ok {
			return
		}

		class := connectcheck.ClassOf(err)

		mu.Lock()

		if when, seen := last[class]; seen && clock.Mono().Sub(when) < exportRemindEvery {
			missed[class]++
			mu.Unlock()

			return
		}

		skipped := missed[class]
		last[class], missed[class] = clock.Mono(), 0
		mu.Unlock()

		logger.LogAttrs(logCtx, slog.LevelError, "OTel error", slogkit.Err(err),
			slog.String("class", string(class)), slog.Int("similarErrorsLeftOut", skipped))
	})
}

// newPropagator is the propagator of the relay proxy: the one OTEL_PROPAGATORS names (the official autoprop package
// reads it), W3C trace context and baggage by default.
func newPropagator() textMapPropagator {
	return textMapPropagator{TextMapPropagator: autoprop.NewTextMapPropagator()}
}

// initResource builds the resource, the later options winning over the earlier: the detected values, then the defaults
// of the relay (service name, version), then OTEL_SERVICE_NAME and OTEL_RESOURCE_ATTRIBUTES, then what the bootstrap
// file sets (attribute by attribute).
func initResource(ctx context.Context, cfg *Settings) (*resource.Resource, error) {
	attrs := make([]attribute.KeyValue, 0, len(cfg.ResourceAttributes)+1)
	for k, v := range cfg.ResourceAttributes {
		attrs = append(attrs, attribute.String(k, v))
	}

	if cfg.ServiceName != "" {
		attrs = append(attrs, semconv.ServiceNameKey.String(cfg.ServiceName))
	}

	res, err := resource.New(ctx,
		resource.WithProcessPID(),
		resource.WithProcessExecutableName(),
		resource.WithProcessExecutablePath(),
		resource.WithProcessOwner(),
		resource.WithProcessRuntimeName(),
		resource.WithProcessRuntimeVersion(),
		resource.WithProcessRuntimeDescription(),
		resource.WithHost(),
		resource.WithTelemetrySDK(),
		resource.WithOS(),
		resource.WithContainer(),
		resource.WithAttributes(
			semconv.ServiceNameKey.String(defaultServiceLabel),
			semconv.ServiceVersionKey.String(cfg.Version),
		),
		resource.WithFromEnv(),
		resource.WithAttributes(attrs...),
	)
	if err != nil {
		return nil, fmt.Errorf("create OpenTelemetry resource: %w", err)
	}

	return res, nil
}

// initSampler determines which sampling strategy to use. The sampler of the bootstrap file wins over
// OTEL_TRACES_SAMPLER.
// If neither is set, no sampler is passed and the SDK uses its default, parentbased_always_on.
// If it's set to jaeger_remote, we'll use the Jaeger sampling server (supports
// JAEGER_SAMPLER_MANAGER_HOST_PORT, JAEGER_SAMPLER_REFRESH_INTERVAL, and
// JAEGER_SAMPLER_MAX_OPERATIONS).
// If it's set to any other value, we return an empty traceSampler and sdktrace.NewTracerProvider
// will set up the sampler from the environment.
func initSampler(getenv func(string) string, serviceName string, conf *Settings) (traceSampler, error) {
	// the bootstrap file wins over the variable; with neither, no sampler is passed and the SDK takes its default
	// (parentbased_always_on) and reads OTEL_TRACES_SAMPLER_ARG
	sampler := conf.Sampler
	if sampler == "" {
		sampler = getenv(envSampler)
	}

	if sampler != samplerJaegerRemote {
		return traceSampler{}, nil
	}

	samplerOpts, err := jaegerRemoteSamplerOpts(conf)
	if err != nil {
		return traceSampler{}, err
	}

	remoteSampler := jaegerremote.New(
		serviceName,
		jaegerremote.WithSamplingServerURL(samplerOpts.url),
		jaegerremote.WithSamplingRefreshInterval(samplerOpts.refreshInterval),
		jaegerremote.WithMaxOperations(samplerOpts.maxOperations),
		jaegerremote.WithInitialSampler(sdktrace.AlwaysSample()),
	)

	return traceSampler{
		sampler: remoteSampler,
		close:   remoteSampler.Close,
	}, nil
}

func jaegerRemoteSamplerOpts(conf *Settings) (jaegerSamplerOptions, error) {
	samplerURL := defaultSamplerURL
	if host := conf.JaegerSamplerManagerHostPort; host != "" {
		samplerURL = host
	}

	samplerRefreshInterval := defaultSamplingRefreshInterval

	if v := conf.JaegerSamplerRefreshInterval; v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return jaegerSamplerOptions{}, fmt.Errorf("parsing JAEGER_SAMPLER_REFRESH_INTERVAL: %w", err)
		}

		samplerRefreshInterval = d
	}

	maxOperations := defaultSamplingMaxOperations
	if v := conf.JaegerSamplerMaxOperations; v != 0 {
		maxOperations = v
	}

	return jaegerSamplerOptions{
		url:             samplerURL,
		refreshInterval: samplerRefreshInterval,
		maxOperations:   maxOperations,
	}, nil
}

// Stop the OpenTelemetry service. The exporter, the tracer provider and the meter provider are all shut down, whatever
// the failure of one of them (the metrics are flushed within the deadline of ctx even when the traces fail to stop);
// the errors are joined.
func (s *OtelService) Stop(ctx context.Context) error {
	var errs []error

	// the provider first: it flushes the spans that are waiting to the exporter, and shuts it down
	if s.otelTraceProvider != nil {
		errs = append(errs, s.otelTraceProvider.Shutdown(ctx))
	}

	if s.otelExporter != nil {
		errs = append(errs, s.otelExporter.Shutdown(ctx))
	}

	if s.closeSampler != nil {
		s.closeSampler()
		s.closeSampler = nil
	}

	// Shutdown flushes the metrics that were not exported yet.
	if s.meterProvider != nil {
		err := s.meterProvider.Shutdown(ctx)
		if err != nil {
			errs = append(errs, fmt.Errorf("stopping the OTel meter provider: %w", err))
		}
	}

	return errors.Join(errs...)
}

// propagatorFields are the sorted names of the headers of the propagator of the relay.
func (s *OtelService) propagatorFields() []string {
	return s.built().fields
}

// built is the propagator of the relay and its fields: built on the first call, the same afterwards, so that the
// names of OTEL_PROPAGATORS that it does not know are reported once. It is the one OTEL_PROPAGATORS names, W3C trace
// context and baggage by default.
func (s *OtelService) built() *propagationOnce {
	built := s.propagation
	if built == nil {
		// a service that [NewOtelService] did not make builds its own each time
		built = &propagationOnce{}
	}

	built.once.Do(func() {
		built.propagator = newPropagator()
		built.fields = slices.Sorted(slices.Values(built.propagator.Fields()))
	})

	return built
}

// env is the function that reads the environment of the service.
func (s *OtelService) env() func(string) string {
	if s == nil {
		return envReader(nil)
	}

	return envReader(s.getenv)
}
