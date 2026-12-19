package bootstrap

import (
	"fmt"
	"net/url"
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
	pathStreamsKey = "server.streams.maxConnectionsPerKey"
	pathStreamsAno = "server.streams.maxAnonymousConnections"
	pathStreamsOrg = "server.streams.allowedOrigins"
	pathStreamsMin = "server.streams.reconnectMin"
	pathStreamsMx  = "server.streams.reconnectMax"
	// pathCollectorMaxEvents is the path of the limit of events per request of the data collector.
	pathCollectorMaxEvents = "server.collector.maxEvents"
	// pathConfigSyncMin is the path of the shortest time between two checks that clients start.
	pathConfigSyncMin = "server.configSync.minInterval"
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

// Collector is the limits of a request of POST /v1/data/collector.
type Collector struct {
	// MaxBodySize is the largest request body. Default 16MiB, applied by the endpoint when unset or zero.
	MaxBodySize *ByteSize `json:"maxBodySize,omitempty" jsonschema_description:"Largest request body of the data collector. Default 16MiB, applied by the endpoint when unset or zero." validate:"-" yaml:"maxBodySize,omitempty"` //nolint:lll // struct tags can not be wrapped
	// MaxEvents is the largest number of events in one request. Default 20000, applied by the endpoint when unset or
	// zero; a negative value is refused.
	MaxEvents *EventLimit `json:"maxEvents,omitempty" validate:"-" yaml:"maxEvents,omitempty"`
	// AllowPublicTracking lets a caller without an API key send tracking events (the public flag set). Default false:
	// a tracking event has no flag key to check against the public flags, so it is refused and counted as not
	// ingested. The feature events of a caller are always kept to the flags of its own flag set.
	AllowPublicTracking bool `json:"allowPublicTracking,omitzero" validate:"-" yaml:"allowPublicTracking,omitempty"`
}

// ConfigSync is what a client may ask of the flag sources: the OFREP bulk evaluation with the flagConfigEtag or
// flagConfigLastModified of a change notification makes the relay check its flag sources before it answers.
type ConfigSync struct {
	// MinInterval is the shortest time between two checks that requests start, for the whole relay. Default 1s; at
	// least 1s and at most the poll interval of the flag sets.
	MinInterval *Duration `json:"minInterval,omitempty" validate:"-" yaml:"minInterval,omitempty"`
	// AllowAnonymous lets a caller without an API key (the public flag set) start a check. Default false: its
	// parameters are ignored and it is answered from what the relay has.
	AllowAnonymous bool `json:"allowAnonymous,omitzero" validate:"-" yaml:"allowAnonymous,omitempty"`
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
	v.configSync()
	v.evaluation(&server.Evaluation)
}

// configSync checks the interval of the checks that clients start: not shorter than a second, and not longer than the
// poll interval of the flag sets (a client that waits longer than the poll would not be served by it).
func (v *validator) configSync() {
	minInterval := v.cfg.Server.ConfigSync.MinInterval
	if minInterval == nil {
		return
	}

	if time.Duration(*minInterval) < MinPollInterval {
		v.failf(pathConfigSyncMin, ErrInvalidValue, "expected at least %s", MinPollInterval)
	}

	sets := v.cfg.FlagSets
	if sets != nil && sets.PollInterval != nil && *minInterval > *sets.PollInterval {
		v.failf(pathConfigSyncMin, ErrInvalidValue, "expected at most flagSets.pollInterval (%s)", sets.PollInterval)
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

	v.streamShares(streams)
	v.streamOrigins(streams.AllowedOrigins)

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

// streamOrigins checks the allowed origins: each is a single "*" or an origin as RFC 6454 writes it,
// scheme://host[:port] with the scheme http or https and nothing after the host and the port. The check of the Origin
// header of a browser is a comparison of strings, so an entry with a trailing slash or a path would never match and
// nothing would say so.
func (v *validator) streamOrigins(origins []string) {
	for i, origin := range origins {
		if reason := originProblem(origin); reason != "" {
			// an entry with credentials is not echoed
			shown := fmt.Sprintf("%q", origin)
			if strings.Contains(origin, "@") {
				shown = "(not shown)"
			}

			v.failf(pathStreamsOrg, ErrInvalidValue, "entry %d %s: %s", i+1, shown, reason)
		}
	}
}

// originProblem says what is wrong with an allowed origin, empty when it is valid.
func originProblem(origin string) string {
	if origin == "*" {
		return ""
	}

	const form = "expected scheme://host[:port] with the scheme http or https, or a single *"

	scheme, rest, found := strings.Cut(origin, "://")
	if !found || (!strings.EqualFold(scheme, "http") && !strings.EqualFold(scheme, "https")) {
		return form
	}

	switch {
	case rest != "" && strings.HasSuffix(origin, "/") && !strings.Contains(strings.TrimSuffix(rest, "/"), "/"):
		return "no trailing slash: " + form
	case strings.ContainsAny(rest, "/?#"):
		return "no path, query or fragment: " + form
	case strings.ContainsAny(rest, "@ \t\r\n"):
		return form
	}

	parsed, err := url.Parse(origin)
	if err != nil || parsed.Hostname() == "" {
		return form
	}

	return ""
}

// streamShares checks the limits of one key and of the callers without a key.
func (v *validator) streamShares(streams *Streams) {
	if streams.MaxConnectionsPerKey != nil && *streams.MaxConnectionsPerKey < 0 {
		v.failf(pathStreamsKey, ErrInvalidValue, "expected zero (no limit) or more")
	}

	if streams.MaxAnonymousConnections != nil && *streams.MaxAnonymousConnections < 0 {
		v.failf(pathStreamsAno, ErrInvalidValue, "expected zero (no limit) or more")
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
