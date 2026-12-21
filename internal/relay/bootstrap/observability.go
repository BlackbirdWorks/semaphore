package bootstrap

import (
	"github.com/blackbirdworks/semaphore/pkgs/spanattr"
)

// Observability groups logging, metrics and tracing.
type Observability struct {
	Logging Logging `json:"logging,omitzero" yaml:"logging"`
	Metrics Metrics `json:"metrics,omitzero" yaml:"metrics"`
	Tracing Tracing `json:"tracing,omitzero" yaml:"tracing"`
}

// Logging is the slog setup.
type Logging struct {
	// Level is debug, info, warn or error. Default info.
	Level string `json:"level,omitempty" jsonschema:"default=info" validate:"oneof=debug info warn error" yaml:"level,omitempty"` //nolint:lll // struct tags can not be wrapped
	// Format is json or text. Default json.
	Format string `json:"format,omitempty" jsonschema:"default=json" validate:"oneof=json text" yaml:"format,omitempty"`
}

// Metrics is the Prometheus setup.
type Metrics struct {
	// Enabled defaults to true.
	Enabled *bool `json:"enabled,omitempty" jsonschema:"default=true" validate:"-" yaml:"enabled,omitempty"`

	LegacyNames   bool `json:"legacyNames,omitzero"   validate:"-" yaml:"legacyNames,omitempty"`
	PerFlagLabels bool `json:"perFlagLabels,omitzero" validate:"-" yaml:"perFlagLabels,omitempty"`
	// PerSegmentLabels adds the series labelled by segment name (off by default: the default series are labelled by
	// connection only).
	PerSegmentLabels bool `json:"perSegmentLabels,omitzero" validate:"-" yaml:"perSegmentLabels,omitempty"`
	// MaxSegmentLabels caps the distinct segment names of those series; the others are counted under "other".
	// Default 100.
	MaxSegmentLabels int32 `json:"maxSegmentLabels,omitzero" validate:"-" yaml:"maxSegmentLabels,omitempty"`
}

// Tracing is the OpenTelemetry setup.
type Tracing struct {
	OTLPEndpoint string `json:"otlpEndpoint,omitempty" validate:"omitempty,endpoint" yaml:"otlpEndpoint,omitempty"`
	// ServiceName is the service name; left out, OTEL_SERVICE_NAME applies, then semaphore.
	ServiceName string `json:"serviceName,omitempty" validate:"-" yaml:"serviceName,omitempty"`
	// Sampler is the trace sampler; left out, OTEL_TRACES_SAMPLER applies, then parentbased_always_on.
	Sampler string `json:"sampler,omitempty" validate:"omitempty,oneof=always_on always_off traceidratio parentbased_always_on parentbased_always_off parentbased_traceidratio" yaml:"sampler,omitempty"` //nolint:lll // struct tags can not be wrapped
	// SkipPaths are request paths that start no trace, on the main and the ops listener: no server span, nothing
	// exported, even when a trusted caller sends a traceparent. An entry is an exact path ("/" matches only "/"), or
	// a prefix when it ends in * ("/internal/*"). Each entry starts with /. The access log and the request metrics
	// are not affected. Default none.
	SkipPaths []string `json:"skipPaths,omitempty" validate:"-" yaml:"skipPaths,omitempty"`
	// SpanAttributes are what the evaluation spans carry besides their own attributes: request headers
	// (http.request.header.<lowercase name>) and keys of the flag metadata (flagEvaluation.metadata.<key>). A flag
	// can add its own entries to these. Read when the relay starts.
	SpanAttributes SpanAttributes `json:"spanAttributes,omitzero" yaml:"spanAttributes,omitempty"`
	// TrustedCaller makes the server spans join the trace of the caller: the incoming traceparent is the parent, the
	// tracestate and the baggage are taken, and the client is the right-most X-Forwarded-For entry. Off by default: a
	// caller on the internet is untrusted, its traceparent is a span link of a new trace, its tracestate and baggage
	// are dropped and the client is the connection peer. Turn it on when a gateway or mesh that you control sets these
	// headers and the relay is reachable through it only.
	TrustedCaller bool `json:"trustedCaller,omitzero" validate:"-" yaml:"trustedCaller,omitempty"`
}

// SpanAttributes is the span attribute setup of the bootstrap: the entries of every evaluation span, and the header
// names that the operator refuses.
type SpanAttributes struct {
	// RequestHeaders go on every evaluation span as http.request.header.<lowercase name>.
	RequestHeaders []string `json:"requestHeaders,omitempty" validate:"-" yaml:"requestHeaders,omitempty"`
	// FlagMetadata are keys of the flag metadata that go on the span as flagEvaluation.metadata.<key>.
	FlagMetadata []string `json:"flagMetadata,omitempty" validate:"-" yaml:"flagMetadata,omitempty"`
	// RefusedHeaders are header names (any case) that the operator refuses besides the built-in ones (authorization,
	// cookie and the other headers that carry a credential): neither requestHeaders nor a flag may ask for them.
	RefusedHeaders []string `json:"refusedHeaders,omitempty" validate:"-" yaml:"refusedHeaders,omitempty"`
}

// Lists returns the entries that the spans carry.
func (s *SpanAttributes) Lists() *spanattr.AttributeLists {
	return &spanattr.AttributeLists{RequestHeaders: s.RequestHeaders, FlagMetadata: s.FlagMetadata}
}

// Refusals returns the header names that the operator refuses, nil when there is none.
func (s *SpanAttributes) Refusals() *spanattr.Refusals { return spanattr.NewRefusals(s.RefusedHeaders) }
