package opentelemetry

import (
	"log/slog"
	"net/url"
	"os"
	"slices"
	"strconv"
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
		info.Traces.Sampler, info.Traces.SamplerSource, info.Traces.SamplerConfigured = samplerOf(cfg)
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

// samplerOf is the sampler of the traces as it runs, with where it comes from and, when the SDK did not take the
// setting as it is (an unknown name, a ratio that is not a number between 0 and 1), the setting as it was written.
// The SDK reads the name without case and spaces, an unknown name gives its default and a bad ratio gives 1.
func samplerOf(cfg *Settings) (string, string, string) {
	var written, source string

	switch {
	case cfg.Sampler != "":
		written, source = cfg.Sampler, sourceBootstrap
	case os.Getenv(envSampler) != "":
		written, source = os.Getenv(envSampler), sourceEnvironment
	default:
		return samplerDefault, sourceDefault, ""
	}

	name := strings.ToLower(strings.TrimSpace(written))
	arg := strings.TrimSpace(os.Getenv(envSamplerArg))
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
			if signal.got.SamplerConfigured != "" {
				group = append(group, slog.String("sampler_configured", signal.got.SamplerConfigured))
			}
		}

		attrs = append(attrs, slog.Group(signal.name, group...))
	}

	return attrs
}
