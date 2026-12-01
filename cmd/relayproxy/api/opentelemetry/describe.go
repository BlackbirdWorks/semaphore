package opentelemetry

import (
	"log/slog"
	"net/url"
	"os"
	"slices"
	"strings"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/model"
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

// Describe says what the service does: whether OpenTelemetry is on, and per signal the exporter, the protocol and the
// host of the endpoint. It reads the same variables as the SDK, to say what the SDK read; it holds no path, query,
// header or credential. Call it after Init and InitMetrics.
func (s *OtelService) Describe(cfg *Settings) model.OpenTelemetryInfo {
	info := model.OpenTelemetryInfo{Enabled: s.otelTraceProvider != nil || s.meterProvider != nil}

	if !info.Enabled {
		info.Reason = offReason(cfg)

		return info
	}

	info.ServiceName, info.ServiceNameSource = resolveServiceName(cfg)
	info.Propagators = slices.Sorted(slices.Values(newPropagator().Fields()))

	if s.otelTraceProvider != nil {
		info.Traces = signalOf(cfg, envTracesEndpoint, envTracesExporter, envTracesProtocol)
		info.Traces.Sampler, info.Traces.SamplerSource = samplerOf(cfg)
	}

	if s.meterProvider != nil {
		info.Metrics = signalOf(cfg, envMetricsEndpoint, envMetricsExporter, envMetricsProtocol)
	}

	return info
}

func offReason(cfg *Settings) string {
	switch {
	case cfg.SDKDisabled || strings.EqualFold(os.Getenv(envSDKDisabled), "true"):
		return reasonSDKDisabled
	case os.Getenv(envTracesExporter) == exporterNone && os.Getenv(envMetricsExporter) == exporterNone:
		return reasonBothNone
	case !Enabled(cfg) && !metricsEnabled(cfg):
		return reasonNothing
	}

	return reasonNotStarted
}

func firstEnv(names ...string) string {
	for _, name := range names {
		if value := os.Getenv(name); value != "" {
			return value
		}
	}

	return ""
}

// signalOf describes one signal that is on.
func signalOf(cfg *Settings, endpointVar, exporterVar, protocolVar string) *model.OpenTelemetrySignal {
	out := &model.OpenTelemetrySignal{Exporter: os.Getenv(exporterVar), Source: sourceDefault}
	if out.Exporter == "" {
		out.Exporter = exporterOTLP
	} else {
		out.Source = sourceEnvironment
	}

	if out.Exporter != exporterOTLP {
		return out
	}

	out.Protocol = protocolDefault
	if value := firstEnv(protocolVar, envProtocol); value != "" {
		out.Protocol = value
	}

	raw := firstEnv(endpointVar, envEndpoint)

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

// samplerOf is the sampler of the traces: the name that selects it, as the SDK reads it, and where it comes from.
func samplerOf(cfg *Settings) (string, string) {
	var name, source string

	switch {
	case cfg.Sampler != "":
		name, source = cfg.Sampler, sourceBootstrap
	case os.Getenv(envSampler) != "":
		name, source = os.Getenv(envSampler), sourceEnvironment
	default:
		name, source = samplerDefault, sourceDefault
	}

	if arg := os.Getenv(envSamplerArg); arg != "" && name != samplerJaegerRemote {
		return name + "(" + arg + ")", source
	}

	return name, source
}

// signalOfInfo is a signal of the info with its name.
type signalOfInfo struct {
	got  *model.OpenTelemetrySignal
	name string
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
		}

		attrs = append(attrs, slog.Group(signal.name, group...))
	}

	return attrs
}
