package bootstrap

// Streams limits the change streams (SSE and the legacy WebSocket) of a replica and spreads the reconnections of their
// clients.
type Streams struct {
	// MaxConnections is the most open change streams of the replica; a stream over it is refused with 503 and a
	// Retry-After. Default 10000; 0 turns the cap off.
	MaxConnections *int `json:"maxConnections,omitempty" validate:"-" yaml:"maxConnections,omitempty"`
	// ReconnectMin is the lower end of the window of the reconnect delay: every SSE stream tells its client a delay
	// within the window (the retry field), and a refusal does in its Retry-After. Default 1s.
	ReconnectMin *Delay `json:"reconnectMin,omitempty" validate:"-" yaml:"reconnectMin,omitempty"`
	// ReconnectMax is the upper end of the window. Default 15s, at most 10m; 0s sends no hint.
	ReconnectMax *Delay `json:"reconnectMax,omitempty" validate:"-" yaml:"reconnectMax,omitempty"`
}
