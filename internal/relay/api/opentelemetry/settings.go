package opentelemetry

// Settings is what the OpenTelemetry service reads of the configuration of the relay proxy. It is built once at
// startup and not changed afterwards.
type Settings struct {
	ResourceAttributes           map[string]string
	Version                      string
	OTLPEndpoint                 string
	ExporterOTLPEndpoint         string
	ServiceName                  string
	Sampler                      string
	JaegerSamplerManagerHostPort string
	JaegerSamplerRefreshInterval string
	SkipPaths                    []string
	JaegerSamplerMaxOperations   int
	TrustedCaller                bool
	SDKDisabled                  bool
}
