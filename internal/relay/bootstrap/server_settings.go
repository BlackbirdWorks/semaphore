package bootstrap

import (
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/invopop/jsonschema"

	"github.com/blackbirdworks/semaphore/internal/relay/configsync"
)

// The paths of the settings of the server that are checked together.
const (
	pathOPSPprof      = "server.ops.pprof.enabled"
	pathOPSSwagger    = "server.ops.swagger.enabled"
	pathOPSSwaggerURL = "server.ops.swagger.publicUrl"
	pathStreamURL     = "server.streams.sse.publicUrl"
	pathStreamDelay   = "server.streams.sse.inactivityDelaySec"
)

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

// Ops holds the settings of the ops listener (the listener with the role ops).
type Ops struct {
	// Swagger serves the API document and the Swagger UI on the ops listener, never on the api listener.
	Swagger Swagger `json:"swagger,omitzero" yaml:"swagger,omitempty"`
	// Pprof serves the Go profiler on the ops listener, never on the api listener.
	Pprof Pprof `json:"pprof,omitzero" yaml:"pprof,omitempty"`
}

// Swagger is the API document and the Swagger UI, under /swagger/ of the ops listener.
type Swagger struct {
	// PublicURL is the URL clients use to reach the api listener, for example https://flags.example.com: an absolute
	// http or https URL without credentials, query or fragment. The document names it as the server of the client
	// operations. It needs Enabled.
	PublicURL string `json:"publicUrl,omitempty" validate:"-" yaml:"publicUrl,omitempty"`
	// Enabled needs a listener with the role ops. Default false.
	Enabled bool `json:"enabled,omitzero" jsonschema:"default=false" validate:"-" yaml:"enabled,omitempty"`
}

// Pprof is the profiler endpoint, under /debug/pprof/ of the ops listener.
type Pprof struct {
	// Enabled needs a listener with the role ops. Default false.
	Enabled bool `json:"enabled,omitzero" jsonschema:"default=false" validate:"-" yaml:"enabled,omitempty"`
}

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
	// MaxInFlightSize is the most bytes of request bodies decoded and handled at one time. Default 32MiB, applied by
	// the endpoint when unset or zero.
	MaxInFlightSize *ByteSize `json:"maxInFlightSize,omitempty" jsonschema_description:"Most bytes of data collector request bodies decoded and handled at one time (a body still being received does not count); a request that does not fit gets a 503. Default 32MiB, applied by the endpoint when unset or zero." validate:"-" yaml:"maxInFlightSize,omitempty"` //nolint:lll // struct tags can not be wrapped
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

	v.swagger(&server.Ops.Swagger)
	v.eventStream(&server.Streams.SSE)
	v.streams(&server.Streams)

	v.collector(&server.Collector)
	v.configSync()
	v.evaluation(&server.Evaluation)
	v.inProcessEvaluation(&server.InProcessEvaluation)
}

// configSync checks the interval of the checks that clients start: not shorter than a second, not longer than the wait
// of a request ([configsync.Wait]: a request that joins the next check gives up after it, and nobody would start the
// check), and not longer than the poll interval of the flag sets (a client that waits longer than the poll would not
// be served by it).
func (v *validator) configSync() {
	minInterval := v.cfg.Server.ConfigSync.MinInterval
	if minInterval == nil {
		return
	}

	if time.Duration(*minInterval) < MinPollInterval {
		v.failf(pathConfigSyncMin, ErrInvalidValue, "expected at least %s", MinPollInterval)
	}

	if time.Duration(*minInterval) > configsync.Wait {
		v.failf(pathConfigSyncMin, ErrInvalidValue, "expected at most %s, the longest a request waits for a check",
			configsync.Wait)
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
func (v *validator) eventStream(stream *SSEStream) {
	if stream.InactivityDelaySec < 0 {
		v.failf(pathStreamDelay, ErrInvalidValue, "expected zero or more seconds")
	}

	if stream.PublicURL == "" {
		return
	}

	if !stream.Enabled {
		v.failf(pathStreamURL, ErrInvalidValue,
			"must not be set while server.streams.sse.enabled is not true, as the answers would point clients at a "+
				"stream that is not served: set server.streams.sse.enabled: true, or remove publicUrl")
	}

	before := len(v.errs)

	v.publicURL(pathStreamURL, stream.PublicURL)

	if len(v.errs) == before && strings.ContainsAny(stream.PublicURL, "?#") {
		v.failf(pathStreamURL, ErrInvalidValue, "a query or a fragment is not allowed")
	}
}

func (v *validator) swagger(swagger *Swagger) {
	if swagger.Enabled && !v.hasOps() {
		v.failf(pathOPSSwagger, ErrInvalidValue,
			"needs a listener with role %s, the API document is never served on the api listener", RoleOps)
	}

	if swagger.PublicURL == "" {
		return
	}

	if !swagger.Enabled {
		v.failf(pathOPSSwaggerURL, ErrInvalidValue, "needs server.ops.swagger.enabled: true")
	}

	before := len(v.errs)

	v.publicURL(pathOPSSwaggerURL, swagger.PublicURL)

	// the host goes into the content security policy of the Swagger UI page: no wildcard and no separator of a policy
	parsed, err := url.Parse(swagger.PublicURL)
	if err == nil && strings.ContainsAny(parsed.Host, "*;,'") {
		v.failf(pathOPSSwaggerURL, ErrInvalidValue, "expected a host name or address")
	}

	if len(v.errs) == before && strings.ContainsAny(swagger.PublicURL, "?#") {
		v.failf(pathOPSSwaggerURL, ErrInvalidValue, "a query or a fragment is not allowed")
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
