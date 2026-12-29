package bootstrap

// Streams limits the change streams (SSE and the legacy WebSocket) of a replica and spreads the reconnections of their
// clients.
type Streams struct {
	// MaxConnections is the most open change streams of the replica; a stream over it is refused with 503 and a
	// Retry-After. Default 10000; 0 turns the cap off.
	MaxConnections *int `json:"maxConnections,omitempty" validate:"-" yaml:"maxConnections,omitempty"`
	// MaxConnectionsPerKey is the most change streams one API key may hold; a stream over it is refused with 503 and a
	// Retry-After while other keys still get theirs. Default: half of maxConnections (at least 1, none when
	// maxConnections is 0); 0 turns the limit off.
	MaxConnectionsPerKey *int `json:"maxConnectionsPerKey,omitempty" validate:"-" yaml:"maxConnectionsPerKey,omitempty"`
	// MaxAnonymousConnections is the most change streams that the callers without an API key (a public flag set) may
	// hold together. Default: a quarter of maxConnections (at least 1, none when maxConnections is 0); 0 turns the
	// limit off.
	MaxAnonymousConnections *int `json:"maxAnonymousConnections,omitempty" validate:"-" yaml:"maxAnonymousConnections,omitempty"` //nolint:lll // struct tags can not be wrapped
	// ReconnectMin is the lower end of the window of the reconnect delay: every SSE stream tells its client a delay
	// within the window (the retry field), and a refusal does in its Retry-After. Default 1s.
	ReconnectMin *Delay `json:"reconnectMin,omitempty" validate:"-" yaml:"reconnectMin,omitempty"`
	// ReconnectMax is the upper end of the window. Default 15s, at most 10m; 0s sends no hint.
	ReconnectMax *Delay `json:"reconnectMax,omitempty" validate:"-" yaml:"reconnectMax,omitempty"`
	// AllowedOrigins lists the origins that a browser may open the WebSocket change stream from next to the relay's
	// own origin. Each entry is an origin as a browser sends it, scheme://host[:port] with the scheme http or https
	// and no path, query, fragment or trailing slash (the scheme and the host are compared without case); any other
	// entry is refused at start. A single "*" entry accepts every origin: it is accepted only when written
	// explicitly, so use it for a public stream that has no cookie or other ambient credential. A request with no
	// Origin header (a server, a mobile app) is always accepted. Default: only the origin of the relay itself.
	AllowedOrigins []string `json:"allowedOrigins,omitempty" validate:"-" yaml:"allowedOrigins,omitempty"`
	// SSE is the SSE change stream, /stream/v1/sse/flag/change.
	SSE SSEStream `json:"sse,omitzero" validate:"-" yaml:"sse"`
	// Websocket is the WebSocket change stream, /stream/v1/ws/flag/change, and its old alias /ws/v1/flag/change.
	Websocket WebsocketStream `json:"websocket,omitzero" validate:"-" yaml:"websocket"`

	// inFile is what the file gave, noted before the defaults fill the same fields.
	inFile StreamLimitsGiven
}

// StreamLimitsGiven says which of the settings of [Streams] that have a default the file gives.
type StreamLimitsGiven struct {
	MaxConnections, ReconnectMin, ReconnectMax bool
}

// SSEStream is the SSE change stream. An omitted block is off.
type SSEStream struct {
	// PublicURL is the public base URL clients use to reach the relay, for example https://flags.example.com: an
	// absolute http or https URL without credentials, query or fragment. When set, the OFREP bulk evaluation
	// advertises the stream (OpenFeature ADR-0008), so that a provider subscribes instead of polling. It needs
	// Enabled. Empty means not advertised.
	PublicURL string `json:"publicUrl,omitempty" validate:"-" yaml:"publicUrl,omitempty"`
	// InactivityDelaySec is the delay in seconds after which a client takes the advertised stream as inactive; 0 omits
	// it.
	InactivityDelaySec int `json:"inactivityDelaySec,omitzero" jsonschema:"minimum=0" validate:"-" yaml:"inactivityDelaySec,omitempty"` //nolint:lll // struct tags can not be wrapped
	// Enabled serves the stream. Default false: the path is not served at all and nothing runs for it.
	Enabled bool `json:"enabled,omitzero" jsonschema:"default=false" validate:"-" yaml:"enabled"`
}

// WebsocketStream is the WebSocket change stream. An omitted block is off.
type WebsocketStream struct {
	// Enabled serves the stream. Default false: neither path is served and nothing runs for them.
	Enabled bool `json:"enabled,omitzero" jsonschema:"default=false" validate:"-" yaml:"enabled"`
}

// Given says which of the settings with a default the loaded file gives.
func (s *Streams) Given() StreamLimitsGiven { return s.inFile }

// SSEOn says if the SSE change stream is served.
func (s *Streams) SSEOn() bool { return s.SSE.Enabled }

// WebsocketOn says if the WebSocket change stream is served.
func (s *Streams) WebsocketOn() bool { return s.Websocket.Enabled }

// NoneOn says that both change streams are off, so that the other settings of the block have no effect.
func (s *Streams) NoneOn() bool { return !s.SSEOn() && !s.WebsocketOn() }
