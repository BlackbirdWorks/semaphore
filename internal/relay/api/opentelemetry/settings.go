package opentelemetry

// Settings is what the OpenTelemetry service reads of the configuration of the relay proxy. It is built once at
// startup and not changed afterwards.
type Settings struct {
	// ResourceAttributes are the attributes of the OpenTelemetry resource; they win over OTEL_RESOURCE_ATTRIBUTES key by
	// key, and the keys only the variable has are kept.
	ResourceAttributes map[string]string
	// Version is the version of the relay proxy, reported as the service version.
	Version string
	// OTLPEndpoint is the endpoint set by observability.tracing.otlpEndpoint; empty when the bootstrap file sets none
	// and OTEL_EXPORTER_OTLP_ENDPOINT applies. A value of the bootstrap file wins over the variable.
	OTLPEndpoint string
	// ExporterOTLPEndpoint is the endpoint set by otel.exporter.otlp.endpoint.
	ExporterOTLPEndpoint string
	// ServiceName is the name of the service, empty when the bootstrap file sets none: then OTEL_SERVICE_NAME applies,
	// then service.name of OTEL_RESOURCE_ATTRIBUTES, then semaphore.
	ServiceName string
	// Sampler is the trace sampler of the bootstrap file, empty when it sets none: then OTEL_TRACES_SAMPLER applies, then
	// the SDK default parentbased_always_on.
	Sampler string
	// JaegerSamplerManagerHostPort is the sampling server of the jaeger_remote sampler, empty for the default.
	JaegerSamplerManagerHostPort string
	// JaegerSamplerRefreshInterval is the refresh interval of the jaeger_remote sampler as a duration string.
	JaegerSamplerRefreshInterval string
	// SkipPaths is observability.tracing.skipPaths: the request paths that start no trace (an exact path, or a prefix
	// when the entry ends in *). Empty: every request is traced.
	SkipPaths []string
	// JaegerSamplerMaxOperations is the maximum of operations of the jaeger_remote sampler, 0 for the default.
	JaegerSamplerMaxOperations int
	// TrustedCaller is observability.tracing.trustedCaller: the server spans join the trace of the caller (traceparent,
	// tracestate, baggage and the right-most X-Forwarded-For entry are believed). Off: the caller is untrusted.
	TrustedCaller bool
	// SDKDisabled disables OpenTelemetry whatever the endpoint.
	SDKDisabled bool
}
