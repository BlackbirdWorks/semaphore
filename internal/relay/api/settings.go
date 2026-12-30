package api

import (
	"io/fs"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/api/opentelemetry"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/pkgs/secret"
)

const (
	// ServerModeHTTP is the HTTP server mode, the default.
	ServerModeHTTP ServerMode = "http"
	// ServerModeUnixSocket is the Unix Socket server mode.
	ServerModeUnixSocket ServerMode = "unixsocket"
)

// DefaultUnixSocketMode is the mode of the socket file when the settings give none: read and write for the owner and
// the group.
const DefaultUnixSocketMode fs.FileMode = 0o660

// ServerMode is the mode the server runs in.
type ServerMode = string

// TLS is the certificate of a listener. The server reads the files at start (a failure stops the start) and looks at
// them again when a handshake finds [tlscert.DefaultInterval] over since the last look.
type TLS struct {
	// Now is the clock of the reload interval, [clock.Now] when nil.
	Now func() time.Time
	// KeyPEM is the PEM private key given as a secret (the env form), CertPEM the certificate chain that goes with it.
	// The key never prints: it is a [secret.Secret].
	KeyPEM secret.Secret
	// BindHost is the host of the address of the listener, a name of a generated certificate when it is an IP address.
	BindHost string
	// CertPEM is the PEM certificate chain of the env form.
	CertPEM string
	// CertFile and KeyFile are the PEM files of the certificate chain and of the key. With neither them nor CertPEM
	// the server generates a self-signed certificate.
	CertFile, KeyFile string
	// Hosts are the extra names of a generated certificate.
	Hosts []string
	// MinVersion is the lowest TLS version accepted (a crypto/tls constant), TLS 1.2 when zero.
	MinVersion uint16
	// HTTP2 serves HTTP/2 over TLS next to HTTP/1.1 (the protocol h2); without it the listener is HTTPS with HTTP/1.1.
	HTTP2 bool
}

// Settings is what the HTTP layer reads of the configuration of the relay proxy: the listeners, the optional
// endpoints, the toggles of the middleware and the telemetry. It is built once at startup, its values are final (the
// defaults and the deprecated aliases are resolved), and the server never changes it.
// What changes at reload, the API keys, is not here: see [service.APIKeys].
type Settings struct {
	// Version is the version of the relay proxy, reported by the version header, the logs and the OpenAPI document.
	Version string
	// Mode is the server mode: http or unixsocket.
	Mode ServerMode
	// Host is the host the API and the monitoring listeners bind.
	Host string
	// MonitoringHost is the host the monitoring (ops) listener binds, empty for every interface; nil means Host, the
	// way it was before the ops listener had an address of its own.
	MonitoringHost *string
	// UnixSocketMode is the permission bits of the socket file, applied before the socket can be reached; nil means
	// [DefaultUnixSocketMode], and a pointer to 0 is a socket nobody but root can open.
	UnixSocketMode *fs.FileMode
	// UnixSocketPath is the path of the socket in the unix socket mode.
	UnixSocketPath string
	// MainPublicURL is the URL that clients reach the main listener at. The API document of the ops listener names it as
	// the server of the client operations; without it their descriptions name the main listener.
	MainPublicURL string
	// WebsocketAllowedOrigins are the origins, besides the relay's own, that may open the websocket change stream from
	// a browser (see the handler option WithAllowedOrigins).
	WebsocketAllowedOrigins []string
	// TLS makes the API listener serve TLS, nil for cleartext. The unix socket never does.
	TLS *TLS
	// MonitoringTLS is the same for the monitoring listener.
	MonitoringTLS *TLS
	// OfrepEventStream is what the OFREP bulk evaluation advertises of the stream of flag changes.
	OfrepEventStream ofrep.EventStream
	// Telemetry is the OpenTelemetry configuration.
	Telemetry opentelemetry.Settings
	// ValidateFlags are the body size limits of the validate flags endpoint.
	ValidateFlags semaphore.ValidateFlagsLimits
	// EvaluationMaxBodyBytes is the largest request body of the evaluation routes (OFREP single and bulk, the eval and
	// allflags routes of GO Feature Flag); zero is [helper.DefaultEvaluationMaxBodyBytes].
	EvaluationMaxBodyBytes int64
	// CollectorMaxBodyBytes is the largest request body of the data collector; zero is
	// [semaphore.DefaultCollectorMaxBodyBytes].
	CollectorMaxBodyBytes int64
	// CollectorMaxInFlightBytes is the most bytes of data collector bodies decoded and handled at one time; zero is
	// [semaphore.DefaultCollectorMaxInFlightBytes].
	CollectorMaxInFlightBytes int64
	// ConfigSyncMinInterval is the shortest time between two flag source checks that requests start; zero is
	// [configsync.MinInterval].
	ConfigSyncMinInterval time.Duration
	// CollectorMaxEvents is the largest number of events in one request of the data collector; zero is
	// [semaphore.DefaultCollectorMaxEvents].
	CollectorMaxEvents int
	// InProcessEvaluation serves the routes of GO Feature Flag besides OFREP: the evaluation (/v1/allflags and
	// /v1/feature/{flagKey}/eval), the flag configuration, the flag change and the data collector. Without it they have
	// no route, no document entry and no handler.
	InProcessEvaluation bool
	// AllowContextDateTime lets the currentDateTime of a request context move the clock of its evaluation.
	AllowContextDateTime bool
	// DisableSSE leaves the SSE change stream out: no route, no document entry and no service.
	DisableSSE bool
	// DisableWebsocket leaves the websocket change stream and its legacy alias out, the same way.
	DisableWebsocket bool
	// WebsocketPingInterval is the period of the keep-alive pings of the websocket change stream; zero or less is the
	// default of one second. Tests that need a stream no ping can reach set an hour.
	WebsocketPingInterval time.Duration
	// Port is the port of the API listener.
	Port int
	// MonitoringPort is the port of the dedicated monitoring listener, 0 when the API listener serves the
	// monitoring endpoints.
	MonitoringPort int
	// EnableH2C makes the API listener accept HTTP/2 over cleartext.
	EnableH2C bool
	// Debug is the debug log level: the errors of the requests carry their details.
	Debug bool
	// Swagger serves the Swagger UI and the OpenAPI document.
	Swagger bool
	// Pprof serves the pprof endpoints on the monitoring listener, never on the API listener: it has no effect
	// without a monitoring port.
	Pprof bool
	// ExposeLegacyMetrics exposes the metrics under their legacy names too.
	ExposeLegacyMetrics bool
	// DisableVersionHeader removes the version headers of the responses of every listener.
	DisableVersionHeader bool
	// DisableSemaphoreMetadata keeps the Semaphore keys out of the metadata of the OFREP evaluations.
	DisableSemaphoreMetadata bool
}
