package opentelemetry

import (
	"context"
	"log/slog"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

// The values that describe a signal when the operator set nothing.
const (
	exporterOTLP        = "otlp"
	protocolDefault     = "http/protobuf"
	endpointDefault     = "localhost:4318"
	endpointDefaultGRPC = "localhost:4317"
	protocolGRPC        = "grpc"
	samplerDefault      = "parentbased_always_on"
	sourceEnvironment   = "environment"
	sourceBootstrap     = "bootstrap"
	sourceDefault       = "default"
	reasonNothing       = "no endpoint or exporter configured"
	reasonSDKDisabled   = "OTEL_SDK_DISABLED=true"
	reasonBothNone      = "the exporters of the traces and of the metrics are none"
	reasonNotStarted    = "OpenTelemetry could not be started"
	envProtocol         = "OTEL_EXPORTER_OTLP_PROTOCOL"
	envTracesProtocol   = "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL"
	envMetricsProtocol  = "OTEL_EXPORTER_OTLP_METRICS_PROTOCOL"
	envSampler          = "OTEL_TRACES_SAMPLER"
	envSamplerArg       = "OTEL_TRACES_SAMPLER_ARG"
	defaultServiceLabel = "semaphore"
	samplerJaegerRemote = "jaeger_remote"
)

const (
	envHeaders       = "OTEL_EXPORTER_OTLP_HEADERS"
	envTracesHeaders = "OTEL_EXPORTER_OTLP_TRACES_HEADERS"
)

// signalOfInfo is a signal of the info with its name.
type signalOfInfo struct {
	got  *model.OpenTelemetrySignal
	name string
}

// Describe says what the service does: whether OpenTelemetry is on, and per signal the exporter, the protocol and the
// host of the endpoint. It reads the same variables as the SDK, to say what the SDK read; it holds no path, query,
// header or credential. Call it after Init and InitMetrics.
func (s *OtelService) Describe(cfg *Settings) model.OpenTelemetryInfo {
	info := model.OpenTelemetryInfo{Enabled: s.otelTraceProvider != nil || s.meterProvider != nil}

	if !info.Enabled {
		info.Reason = offReason(s.env(), cfg)

		return info
	}

	info.ServiceName, info.ServiceNameSource = resolveServiceName(cfg)
	info.Propagators = slices.Clone(s.propagatorFields())

	if s.otelTraceProvider != nil {
		info.Traces = signalOf(s.env(), cfg, envTracesEndpoint, envTracesExporter, envTracesProtocol)
		info.Traces.Sampler, info.Traces.SamplerSource, info.Traces.SamplerConfigured = samplerOf(s.env(), cfg)
	}

	if s.meterProvider != nil {
		info.Metrics = signalOf(s.env(), cfg, envMetricsEndpoint, envMetricsExporter, envMetricsProtocol)
	}

	return info
}

func offReason(getenv func(string) string, cfg *Settings) string {
	switch {
	case cfg.SDKDisabled || strings.EqualFold(getenv(envSDKDisabled), "true"):
		return reasonSDKDisabled
	case getenv(envTracesExporter) == exporterNone && getenv(envMetricsExporter) == exporterNone:
		return reasonBothNone
	case !Enabled(getenv, cfg) && !metricsEnabled(getenv, cfg):
		return reasonNothing
	}

	return reasonNotStarted
}

func firstEnv(getenv func(string) string, names ...string) string {
	for _, name := range names {
		if value := getenv(name); value != "" {
			return value
		}
	}

	return ""
}

// signalOf describes one signal that is on.
func signalOf(
	getenv func(string) string,
	cfg *Settings,
	endpointVar, exporterVar, protocolVar string,
) *model.OpenTelemetrySignal {
	out := &model.OpenTelemetrySignal{Exporter: getenv(exporterVar), Source: sourceDefault}
	if out.Exporter == "" {
		out.Exporter = exporterOTLP
	} else {
		out.Source = sourceEnvironment
	}

	if out.Exporter != exporterOTLP {
		return out
	}

	out.Protocol = protocolDefault
	if value := firstEnv(getenv, protocolVar, envProtocol); value != "" {
		out.Protocol = value
	}

	raw := firstEnv(getenv, endpointVar, envEndpoint)

	switch {
	case bootstrapEndpoint(cfg) != "":
		raw, out.Source = bootstrapEndpoint(cfg), sourceBootstrap
	case raw != "":
		out.Source = sourceEnvironment
	default:
		raw = endpointDefault
		if out.Protocol == protocolGRPC {
			raw = endpointDefaultGRPC
		}
	}

	out.Endpoint = hostOf(raw)

	return out
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}

	return ""
}

// hostOf is the host and port of an endpoint, which is a URL or a host and port: nothing else of it is shown.
func hostOf(endpoint string) string {
	if !strings.Contains(endpoint, "://") {
		endpoint = "//" + endpoint
	}

	parsed, err := url.Parse(endpoint)
	if err != nil {
		return ""
	}

	return parsed.Host
}

// samplerOf is the sampler of the traces as it runs, with where it comes from and, when the SDK did not take the
// setting as it is (an unknown name, a ratio that is not a number between 0 and 1), the setting as it was written.
// The SDK reads the name without case and spaces, an unknown name gives its default and a bad ratio gives 1.
func samplerOf(getenv func(string) string, cfg *Settings) (string, string, string) {
	var written, source string

	switch {
	case cfg.Sampler != "":
		written, source = cfg.Sampler, sourceBootstrap
	case getenv(envSampler) != "":
		written, source = getenv(envSampler), sourceEnvironment
	default:
		return samplerDefault, sourceDefault, ""
	}

	name := strings.ToLower(strings.TrimSpace(written))
	arg := strings.TrimSpace(getenv(envSamplerArg))
	effective, configured := name, ""

	switch name {
	case samplerJaegerRemote, "always_on", "always_off", "parentbased_always_on", "parentbased_always_off":
	case "traceidratio", "parentbased_traceidratio":
		ratio, ok := ratioOf(arg)
		effective = name + "(" + ratio + ")"

		if !ok {
			configured = written + "(" + arg + ")"
		}
	default:
		effective, configured = samplerDefault, written
	}

	return effective, source, configured
}

// ratioOf is the ratio the SDK takes of the argument of a ratio sampler, and whether it took the argument as it is:
// 1 without an argument, and 1 for a bad one.
func ratioOf(arg string) (string, bool) {
	if arg == "" {
		return "1", true
	}

	value, err := strconv.ParseFloat(arg, 64)
	if err != nil || value < 0 || value > 1 {
		return "1", false
	}

	return strconv.FormatFloat(value, 'g', -1, 64), true
}

// LogAttrs are the attributes of the line that says at the start whether OpenTelemetry is on, and how.
func LogAttrs(info *model.OpenTelemetryInfo) []slog.Attr {
	attrs := []slog.Attr{slog.Bool("enabled", info.Enabled)}

	if !info.Enabled {
		return append(attrs, slog.String("reason", info.Reason))
	}

	attrs = append(attrs, slog.String("service_name", info.ServiceName),
		slog.String("service_name_source", info.ServiceNameSource), slog.Any("propagators", info.Propagators))

	for _, signal := range []signalOfInfo{{info.Traces, "traces"}, {info.Metrics, "metrics"}} {
		if signal.got == nil {
			attrs = append(attrs, slog.String(signal.name, "off"))

			continue
		}

		group := []any{
			slog.String("exporter", signal.got.Exporter), slog.String("protocol", signal.got.Protocol),
			slog.String("endpoint", signal.got.Endpoint), slog.String("source", signal.got.Source),
		}
		if signal.got.Sampler != "" {
			group = append(group, slog.String("sampler", signal.got.Sampler),
				slog.String("sampler_source", signal.got.SamplerSource))
			if signal.got.SamplerConfigured != "" {
				group = append(group, slog.String("sampler_configured", signal.got.SamplerConfigured))
			}
		}

		attrs = append(attrs, slog.Group(signal.name, group...))
	}

	return attrs
}

// headerNames are the names of the OTLP headers the operator set, sorted. The values carry API keys and are never read
// into the log.
func headerNames(getenv func(string) string) []string {
	var names []string

	for pair := range strings.SplitSeq(firstEnv(getenv, envTracesHeaders, envHeaders), ",") {
		name, _, found := strings.Cut(pair, "=")
		if name = strings.TrimSpace(name); found && name != "" {
			names = append(names, name)
		}
	}

	slices.Sort(names)

	return slices.Compact(names)
}

// nothingLeaves says why no span can leave the relay although tracing was asked for; empty when spans can leave.
func nothingLeaves(getenv func(string) string, cfg *Settings, info *model.OpenTelemetryInfo) string {
	if !info.Enabled {
		return offButAsked(getenv, cfg, info)
	}

	if info.Traces == nil {
		return ""
	}

	if sampler := info.Traces.Sampler; keepsNothing(sampler) {
		return "the sampler " + sampler + " keeps no trace"
	}

	return ""
}

func keepsNothing(sampler string) bool {
	switch sampler {
	case "always_off", "traceidratio(0)": // the parent-based ones still keep the trace of a sampled parent
		return true
	}

	return false
}

// offButAsked is the reason of an endpoint that is set while the SDK is off.
func offButAsked(getenv func(string) string, cfg *Settings, info *model.OpenTelemetryInfo) string {
	asked := cfg.OTLPEndpoint != "" || cfg.ExporterOTLPEndpoint != "" ||
		firstEnv(getenv, envEndpoint, envTracesEndpoint) != ""
	if asked && (info.Reason == reasonSDKDisabled || info.Reason == reasonBothNone) {
		return "an endpoint is set but " + info.Reason + ": no span is exported"
	}

	return ""
}

// LogStart logs the one line at the start that says whether OpenTelemetry is on and how (the host and port of the
// endpoint, the protocol, the sampler, the names of the headers and trustedCaller; never a header value), and a warning
// when tracing was asked for but no span can leave.
func (s *OtelService) LogStart(ctx context.Context, cfg *Settings) {
	log := logctx.From(ctx)

	described := s.Describe(cfg)
	attrs := append(LogAttrs(&described), slog.Bool("trusted_caller", cfg.TrustedCaller))

	if names := headerNames(s.env()); described.Enabled && len(names) > 0 {
		attrs = append(attrs, slog.Any("otlp_header_names", names))
	}

	log.LogAttrs(ctx, slog.LevelInfo, "OpenTelemetry", attrs...)

	if why := nothingLeaves(s.env(), cfg, &described); why != "" {
		log.LogAttrs(ctx, slog.LevelWarn, "tracing is configured but no span can leave the relay",
			slog.String("reason", why))
	}
}
