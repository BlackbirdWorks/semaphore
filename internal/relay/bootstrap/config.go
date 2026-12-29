package bootstrap

// Version is the only schema version of the bootstrap file.
const Version = 2

// Listener roles and protocols.
const (
	RoleAPI = "api"
	RoleOps = "ops"

	ProtocolHTTP1 = "http1"
	ProtocolH2C   = "h2c"
	ProtocolH2    = "h2"

	// TLSVersion12 and TLSVersion13 are the values of server.listeners[].tls.minVersion.
	TLSVersion12 = "1.2"
	TLSVersion13 = "1.3"
)

// Config is the bootstrap file, version 2.
//
//nolint:govet // the field order is the order of the effective print
type Config struct {
	Connections map[string]Connection `json:"connections,omitempty" validate:"-" yaml:"connections,omitempty"`
	Exporters   map[string]Exporter   `json:"exporters,omitempty"   validate:"-" yaml:"exporters,omitempty"`
	Notifiers   map[string]Notifier   `json:"notifiers,omitempty"   validate:"-" yaml:"notifiers,omitempty"`
	CacheDir    string                `json:"cacheDir,omitempty"    validate:"-" yaml:"cacheDir,omitempty"`
	// StartTimeout bounds the start of everything that must come up before the relay is ready: every flag source, and
	// the segment stores. It is one deadline from the start of the process, handed to each component as the deadline
	// of its set-up call, not a time for each. Every flag set is served as soon as its own source has loaded. A source
	// that was not read is tried again while the time runs (after 1s, doubling to 30s, sooner near its end, and never
	// before the wait that its store asked for). When the time is
	// over and a flag source was never read (nor restored from the cache directory), the start fails and the relay
	// exits; otherwise the relay is ready and what was not finished keeps trying by its normal polling. It must be
	// positive; the default is one minute.
	StartTimeout  *Duration       `json:"startTimeout,omitempty" validate:"-"              yaml:"startTimeout,omitempty"`
	Flags         *DefaultFlagSet `json:"flags,omitzero"         yaml:"flags,omitempty"`
	FlagSets      *FlagSets       `json:"flagSets,omitzero"      yaml:"flagSets,omitempty"`
	Segments      *Segments       `json:"segments,omitzero"      yaml:"segments,omitempty"`
	Server        Server          `json:"server,omitzero"        yaml:"server"`
	Observability Observability   `json:"observability,omitzero" yaml:"observability"`
	Evaluation    Evaluation      `json:"evaluation,omitzero"    yaml:"evaluation"`
	Auth          Auth            `json:"auth,omitzero"          yaml:"auth"`

	Version int `json:"version" jsonschema:"enum=2" validate:"-" yaml:"version"`

	// badEnv holds the shutdown variables that did not parse, by setting path, for the validation.
	badEnv map[string]string
}

// Server is the network side of the relay.
//
//nolint:govet // the field order is the order of the effective print
type Server struct {
	// UnixSocketPath is the path of the unix socket the api serves on, instead of an api listener.
	UnixSocketPath string `json:"unixSocketPath,omitempty" validate:"-" yaml:"unixSocketPath,omitempty"`
	// UnixSocketMode is the permission bits of the socket file, in octal ("0660", the default, or "660").
	UnixSocketMode string `json:"unixSocketMode,omitempty" jsonschema:"default=0660" yaml:"unixSocketMode,omitempty"`

	// Listeners are the addresses the relay listens on.
	Listeners []Listener `json:"listeners,omitempty" validate:"-" yaml:"listeners,omitempty"`
	// Shutdown tunes the stop of the relay after SIGTERM or SIGINT.
	Shutdown Shutdown `json:"shutdown,omitzero" yaml:"shutdown,omitempty"`
	// Ops tunes the ops listener.
	Ops Ops `json:"ops,omitzero" yaml:"ops,omitempty"`
	// Streams limits the change streams of a replica and spreads the reconnections of their clients.
	Streams Streams `json:"streams,omitzero" yaml:"streams,omitempty"`
	// ValidateFlags limits the body of the validate flags endpoint.
	ValidateFlags ValidateFlags `json:"validateFlags,omitzero" yaml:"validateFlags,omitempty"`
	// Evaluation limits the body of the evaluation endpoints.
	Evaluation EvaluationEndpoints `json:"evaluation,omitzero" yaml:"evaluation,omitempty"`
	// Collector limits the body of the data collector endpoint.
	Collector Collector `json:"collector,omitzero" yaml:"collector,omitempty"`
	// ConfigSync limits what a client may ask of the flag sources with the parameters of a change notification.
	ConfigSync ConfigSync `json:"configSync,omitzero" yaml:"configSync,omitempty"`
	// InProcessEvaluation serves POST /v1/flag/configuration, which hands the flag configuration, with its targeting
	// rules, to the in-process providers of GO Feature Flag. It is not part of OFREP. A boolean (default false: no
	// route) or an object {enabled, maxInlinedSegmentSize: {ids, bytes}, maxInlinedFlagBytes, maxInlinedFlagSetBytes}.
	InProcessEvaluation InProcess `json:"inProcessEvaluation,omitzero" validate:"-" yaml:"inProcessEvaluation,omitempty"`
	// AllowContextDateTime lets a client move the clock of its own evaluation with the currentDateTime of its
	// context (semaphore.currentDateTime or gofeatureflag.currentDateTime). Default true, as GO Feature Flag does;
	// false removes the field from every request context, so that a caller of a relay exposed to untrusted callers
	// cannot open a scheduled rollout early; the evaluation context enrichment of the server may still set it.
	AllowContextDateTime *bool `json:"allowContextDateTime,omitempty" validate:"-" yaml:"allowContextDateTime,omitempty"`
	// VersionHeader sends the version of the relay in the response headers X-Semaphore-Version and
	// X-Gofeatureflag-Version of every answer of every listener. Default true, as GO Feature Flag does; false sends
	// none.
	VersionHeader *bool `json:"versionHeader,omitempty" validate:"-" yaml:"versionHeader,omitempty"`
	// HideBanner keeps the banner out of the standard output at start.
	HideBanner bool `json:"hideBanner,omitzero" validate:"-" yaml:"hideBanner,omitempty"`

	// streamsGiven is what the file gave of Streams, noted before the defaults fill the same fields. It is kept
	// outside Streams, which a reload compares: only the effective settings count there.
	streamsGiven StreamLimitsGiven
}

// Listener is one address the relay listens on.
type Listener struct {
	// TLS makes the listener serve TLS. The unix socket never does.
	TLS     *TLS   `json:"tls,omitzero"      yaml:"tls,omitempty"`
	Name    string `json:"name"              validate:"-"         yaml:"name"`
	Address string `json:"address,omitempty" validate:"-"         yaml:"address"`
	// Role is "api" (default) or "ops".
	Role string `json:"role,omitempty" jsonschema:"enum=api,enum=ops,default=api" validate:"-" yaml:"role,omitempty"`
	// Protocols are "http1" (default), "h2c" (HTTP/2 over cleartext, refused with tls) and "h2" (HTTP/2 over TLS, with a
	// generated certificate when there is no tls block).
	Protocols []string `json:"protocols,omitempty" jsonschema:"enum=http1,enum=h2c,enum=h2,uniqueItems=true" validate:"-" yaml:"protocols,omitempty"` //nolint:lll // struct tags can not be wrapped
}

// Auth holds the admin API keys.
type Auth struct {
	// AdminKeys are plain strings or secret references. They are never printed.
	AdminKeys []AdminKey `json:"adminKeys,omitempty" validate:"-" yaml:"adminKeys,omitempty"`
}

// Evaluation is how the relay evaluates flags.
type Evaluation struct {
	// ContextEnrichment is merged into the context of every evaluation of every flag set that has no enrichment of
	// its own. It wins over a request attribute of the same name, as in version 1.
	ContextEnrichment map[string]any `json:"contextEnrichment,omitempty" jsonschema_description:"Merged into the context of every evaluation. Values: strings, integers, finite numbers, booleans, lists and mappings with string keys (no timestamps, binary or infinity)." validate:"-" yaml:"contextEnrichment,omitempty"` //nolint:lll // struct tags can not be wrapped
	// Environment is added to the enrichment under the key env.
	Environment string `json:"environment,omitempty" validate:"-" yaml:"environment,omitempty"`
	// DisableSemaphoreMetadata keeps the semaphore_cacheable key out of the metadata of the OFREP answers; the
	// legacy gofeatureflag_cacheable key is always sent.
	DisableSemaphoreMetadata bool `json:"disableSemaphoreMetadata,omitzero" yaml:"disableSemaphoreMetadata,omitempty"`
}

// AllowContextDateTimeOn says if a client may move the clock of its evaluation: it may unless allowContextDateTime is
// false.
func (s *Server) AllowContextDateTimeOn() bool {
	return s.AllowContextDateTime == nil || *s.AllowContextDateTime
}

// VersionHeaderOn says if the listeners send the version headers: it does unless versionHeader is false.
func (s *Server) VersionHeaderOn() bool { return s.VersionHeader == nil || *s.VersionHeader }
