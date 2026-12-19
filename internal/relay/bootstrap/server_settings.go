package bootstrap

import (
	"strings"
	"time"

	"github.com/invopop/jsonschema"
)

// The paths of the settings of the server that are checked together.
const (
	pathOPSPprof    = "server.ops.pprof.enabled"
	pathStreamURL   = "server.ofrepEventStream.baseUrl"
	pathStreamDelay = "server.ofrepEventStream.inactivityDelaySec"
)

// Ops holds the settings of the ops listener (the listener with the role ops).
type Ops struct {
	// Pprof serves the Go profiler on the ops listener, never on the api listener.
	Pprof Pprof `json:"pprof,omitzero" yaml:"pprof,omitempty"`
}

// Pprof is the profiler endpoint, under /debug/pprof/ of the ops listener.
type Pprof struct {
	// Enabled needs a listener with the role ops. Default false.
	Enabled bool `json:"enabled,omitzero" jsonschema:"default=false" validate:"-" yaml:"enabled,omitempty"`
}

// OFREPEventStream makes the OFREP bulk evaluation advertise the endpoint of the flag changes (OpenFeature ADR-0008),
// so that a provider subscribes instead of polling. It is on when BaseURL is set.
type OFREPEventStream struct {
	// BaseURL is the public base URL clients use to reach the relay, for example https://flags.example.com: an
	// absolute http or https URL without credentials, query or fragment. Empty means off.
	BaseURL string `json:"baseUrl,omitempty" validate:"-" yaml:"baseUrl,omitempty"`
	// InactivityDelaySec is the delay in seconds after which a client takes the stream as inactive; 0 omits it.
	InactivityDelaySec int `json:"inactivityDelaySec,omitzero" jsonschema:"minimum=0" validate:"-" yaml:"inactivityDelaySec,omitempty"` //nolint:lll // struct tags can not be wrapped
}

// The defaults of the change streams.
const (
	// DefaultMaxStreams is the cap of open change streams of a replica.
	DefaultMaxStreams = 10000
	// DefaultReconnectMinimum and DefaultReconnectMax bound the reconnect delay that a stream tells its client.
	DefaultReconnectMinimum = time.Second
	DefaultReconnectMax     = 15 * time.Second
	// MaxReconnectDelay is the upper bound of the reconnect window.
	MaxReconnectDelay = 10 * time.Minute
)

// The paths of the settings of the change streams.
const (
	pathStreamsMax = "server.streams.maxConnections"
	pathStreamsMin = "server.streams.reconnectMin"
	pathStreamsMx  = "server.streams.reconnectMax"
	// pathEvaluationMaxBodySize is the path of the limit of the body of the evaluation endpoints.
	pathEvaluationMaxBodySize = "server.evaluation.maxBodySize"
	// pathCollectorMaxEvents is the path of the limit of events per request of the data collector.
	pathCollectorMaxEvents = "server.collector.maxEvents"
)

// ValidateFlags are the limits of the body of POST /admin/v1/flags/validate, by format.
type ValidateFlags struct {
	// MaxJSONBodySize is the largest JSON body. Default 1MiB, applied by the endpoint when unset or zero.
	MaxJSONBodySize *ByteSize `json:"maxJsonBodySize,omitempty" jsonschema_description:"Largest JSON body. Default 1MiB, applied by the endpoint when unset or zero." validate:"-" yaml:"maxJsonBodySize,omitempty"` //nolint:lll // struct tags can not be wrapped
	// MaxYAMLBodySize is the largest YAML body. Default 64KiB, applied by the endpoint when unset or zero.
	MaxYAMLBodySize *ByteSize `json:"maxYamlBodySize,omitempty" jsonschema_description:"Largest YAML body. Default 64KiB, applied by the endpoint when unset or zero." validate:"-" yaml:"maxYamlBodySize,omitempty"` //nolint:lll // struct tags can not be wrapped
	// MaxTOMLBodySize is the largest TOML body. Default 64KiB, applied by the endpoint when unset or zero.
	MaxTOMLBodySize *ByteSize `json:"maxTomlBodySize,omitempty" jsonschema_description:"Largest TOML body. Default 64KiB, applied by the endpoint when unset or zero." validate:"-" yaml:"maxTomlBodySize,omitempty"` //nolint:lll // struct tags can not be wrapped
}

// EvaluationEndpoints is the limits of a request of the evaluation endpoints: OFREP single and bulk, POST
// /v1/feature/{flagKey}/eval and POST /v1/allflags.
type EvaluationEndpoints struct {
	// MaxBodySize is the largest request body. Default 64KiB. A body over it is answered 413 and is not read past the
	// limit. Zero and a negative value are refused.
	MaxBodySize *ByteSize `json:"maxBodySize,omitempty" validate:"-" yaml:"maxBodySize,omitempty"`
}

// Collector is the limits of a request of POST /v1/data/collector.
type Collector struct {
	// MaxBodySize is the largest request body. Default 16MiB, applied by the endpoint when unset or zero.
	MaxBodySize *ByteSize `json:"maxBodySize,omitempty" jsonschema_description:"Largest request body of the data collector. Default 16MiB, applied by the endpoint when unset or zero." validate:"-" yaml:"maxBodySize,omitempty"` //nolint:lll // struct tags can not be wrapped
	// MaxEvents is the largest number of events in one request. Default 20000, applied by the endpoint when unset or
	// zero; a negative value is refused.
	MaxEvents *EventLimit `json:"maxEvents,omitempty" validate:"-" yaml:"maxEvents,omitempty"`
}

// EventLimit is a number of events: the setting of the most events in one request of the data collector.
type EventLimit int

// JSONSchema describes the integer, with the default of the setting and the answer of the endpoint.
func (EventLimit) JSONSchema() *jsonschema.Schema {
	return &jsonschema.Schema{
		Type:    "integer",
		Minimum: "0",
		Description: "Largest number of events in one request of the data collector. Default 20000, applied by the " +
			"endpoint when unset or zero. A request with more events gets a 413 and nothing of it is queued.",
	}
}

// serverSettings checks the settings of the server that are not listeners.
func (v *validator) serverSettings() {
	server := &v.cfg.Server

	if server.Ops.Pprof.Enabled && !v.hasOps() {
		v.failf(pathOPSPprof, ErrInvalidValue,
			"needs a listener with role %s, pprof is never served on the api listener", RoleOps)
	}

	v.eventStream(&server.OFREPEventStream)
	v.streams(&server.Streams)

	if !server.Streams.SSEOn() && server.OFREPEventStream.BaseURL != "" {
		v.failf(pathStreamURL, ErrInvalidValue,
			"must not be set while server.streams.sse is false: the answers would point clients at a stream that "+
				"is not served")
	}

	v.collector(&server.Collector)
	v.evaluation(&server.Evaluation)
}

// evaluation checks the limits of the evaluation endpoints.
func (v *validator) evaluation(evaluation *EvaluationEndpoints) {
	if evaluation.MaxBodySize != nil && *evaluation.MaxBodySize <= 0 {
		v.failf(pathEvaluationMaxBodySize, ErrInvalidValue, "expected a size of at least one byte, such as \"64KiB\"")
	}
}

// collector checks the limits of the data collector.
func (v *validator) collector(collector *Collector) {
	if collector.MaxEvents != nil && *collector.MaxEvents < 0 {
		v.failf(pathCollectorMaxEvents, ErrInvalidValue, "expected zero (the default) or more")
	}
}

// streams checks the limits of the change streams.
func (v *validator) streams(streams *Streams) {
	// with both streams off the other settings have no effect (the start log says so): they are not refused
	if streams.NoneOn() {
		return
	}

	if streams.MaxConnections != nil && *streams.MaxConnections < 0 {
		v.failf(pathStreamsMax, ErrInvalidValue, "expected zero (no cap) or more")
	}

	window := map[string]*Delay{pathStreamsMin: streams.ReconnectMin, pathStreamsMx: streams.ReconnectMax}
	for _, path := range []string{pathStreamsMin, pathStreamsMx} {
		if window[path] != nil && time.Duration(*window[path]) > MaxReconnectDelay {
			v.failf(path, ErrInvalidValue, "expected at most %s", MaxReconnectDelay)
		}
	}

	if streams.ReconnectMin != nil && streams.ReconnectMax != nil && *streams.ReconnectMax > 0 &&
		*streams.ReconnectMin > *streams.ReconnectMax {
		v.failf(pathStreamsMin, ErrInvalidValue, "expected at most server.streams.reconnectMax")
	}
}

// eventStream checks the event stream. The URL may carry credentials: it is never part of an error.
func (v *validator) eventStream(stream *OFREPEventStream) {
	if stream.InactivityDelaySec < 0 {
		v.failf(pathStreamDelay, ErrInvalidValue, "expected zero or more seconds")
	}

	if stream.BaseURL == "" {
		return
	}

	before := len(v.errs)

	v.httpURL(pathStreamURL, stream.BaseURL)

	if len(v.errs) == before && strings.ContainsAny(stream.BaseURL, "?#") {
		v.failf(pathStreamURL, ErrInvalidValue, "a query or a fragment is not allowed")
	}
}

func (v *validator) hasOps() bool {
	for i := range v.cfg.Server.Listeners {
		if v.cfg.Server.Listeners[i].Role == RoleOps {
			return true
		}
	}

	return false
}
