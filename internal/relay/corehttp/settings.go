package corehttp

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/api/opentelemetry"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/pkgs/secret"
)

// ErrListeners is wrapped by the error of [SettingsFrom] when the listeners of the file are more than the server
// serves. The server fails closed: it does not start with a listener it would ignore.
var ErrListeners = errors.New("corehttp: the listeners of the file are not supported")

// ErrEmptyPEM is wrapped by the error of [SettingsWithSecrets] when tls.cert or tls.key resolves to nothing, or to
// white space only: the listener would otherwise fall back to a generated certificate.
var ErrEmptyPEM = errors.New("corehttp: the secret is empty")

// SettingsFrom returns the settings of the HTTP layer from a bootstrap file. The server serves one api listener
// and at most one ops listener, on its own address; a unix socket replaces the api listener. version is the version
// of the binary. A listener whose certificate and key are secrets needs [SettingsWithSecrets].
func SettingsFrom(cfg *bootstrap.Config, version string) (api.Settings, error) {
	return SettingsWithSecrets(cfg, version, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	})
}

// SettingsWithSecrets is [SettingsFrom] for a file whose listeners get their certificate and key as secrets: secrets
// reads them.
func SettingsWithSecrets(cfg *bootstrap.Config, version string, secrets bootstrap.LoadOptions) (api.Settings, error) {
	settings := api.Settings{
		Version:                  version,
		Mode:                     api.ServerModeHTTP,
		ExposeLegacyMetrics:      cfg.Observability.Metrics.LegacyNames,
		DisableSemaphoreMetadata: cfg.Evaluation.DisableSemaphoreMetadata,
		Pprof:                    cfg.Server.Ops.Pprof.Enabled,
		ValidateFlags:            validateFlagsLimits(&cfg.Server.ValidateFlags),
		EvaluationMaxBodyBytes:   evaluationMaxBodyBytes(&cfg.Server.Evaluation),
		CollectorMaxBodyBytes:    collectorMaxBodyBytes(&cfg.Server.Collector),
		CollectorMaxEvents:       collectorMaxEvents(&cfg.Server.Collector),
		InProcessEvaluation:      cfg.Server.InProcessEvaluation,
		AllowContextDateTime:     cfg.Server.AllowContextDateTimeOn(),
		DisableVersionHeader:     !cfg.Server.VersionHeaderOn(),
		DisableSSE:               !cfg.Server.Streams.SSEOn(),
		DisableWebsocket:         !cfg.Server.Streams.WebsocketOn(),
		WebsocketAllowedOrigins:  cfg.Server.Streams.AllowedOrigins,
		Telemetry: opentelemetry.Settings{
			Version:       version,
			OTLPEndpoint:  cfg.Observability.Tracing.OTLPEndpoint,
			ServiceName:   cfg.Observability.Tracing.ServiceName,
			Sampler:       cfg.Observability.Tracing.Sampler,
			TrustedCaller: cfg.Observability.Tracing.TrustedCaller,
			SkipPaths:     cfg.Observability.Tracing.SkipPaths,
		},
		Host:                  "",
		MonitoringHost:        nil,
		UnixSocketMode:        nil,
		UnixSocketPath:        "",
		TLS:                   nil,
		MonitoringTLS:         nil,
		OfrepEventStream:      ofrep.EventStream{},
		ConfigSyncMinInterval: 0,
		WebsocketPingInterval: 0,
		Port:                  0,
		MonitoringPort:        0,
		EnableH2C:             false,
		Debug:                 false,
		Swagger:               false,
	}

	if cfg.Server.ConfigSync.MinInterval != nil {
		settings.ConfigSyncMinInterval = time.Duration(*cfg.Server.ConfigSync.MinInterval)
	}

	stream, streamErr := ofrep.NewEventStream(
		cfg.Server.OFREPEventStream.BaseURL,
		cfg.Server.OFREPEventStream.InactivityDelaySec,
	)
	if streamErr != nil {
		return api.Settings{
			Version:                  "",
			Mode:                     "",
			Host:                     "",
			MonitoringHost:           nil,
			UnixSocketMode:           nil,
			UnixSocketPath:           "",
			WebsocketAllowedOrigins:  nil,
			TLS:                      nil,
			MonitoringTLS:            nil,
			OfrepEventStream:         ofrep.EventStream{},
			Telemetry:                opentelemetry.Settings{},
			ValidateFlags:            semaphore.ValidateFlagsLimits{},
			EvaluationMaxBodyBytes:   0,
			CollectorMaxBodyBytes:    0,
			ConfigSyncMinInterval:    0,
			CollectorMaxEvents:       0,
			InProcessEvaluation:      false,
			AllowContextDateTime:     false,
			DisableSSE:               false,
			DisableWebsocket:         false,
			WebsocketPingInterval:    0,
			Port:                     0,
			MonitoringPort:           0,
			EnableH2C:                false,
			Debug:                    false,
			Swagger:                  false,
			Pprof:                    false,
			ExposeLegacyMetrics:      false,
			DisableVersionHeader:     false,
			DisableSemaphoreMetadata: false,
		}, fmt.Errorf("server.ofrepEventStream: %w", streamErr)
	}

	settings.OfrepEventStream = stream

	socket := cfg.Server.UnixSocketPath != ""
	if socket {
		err := applySocket(&settings, &cfg.Server)
		if err != nil {
			return api.Settings{
				Version:                  "",
				Mode:                     "",
				Host:                     "",
				MonitoringHost:           nil,
				UnixSocketMode:           nil,
				UnixSocketPath:           "",
				WebsocketAllowedOrigins:  nil,
				TLS:                      nil,
				MonitoringTLS:            nil,
				OfrepEventStream:         ofrep.EventStream{},
				Telemetry:                opentelemetry.Settings{},
				ValidateFlags:            semaphore.ValidateFlagsLimits{},
				EvaluationMaxBodyBytes:   0,
				CollectorMaxBodyBytes:    0,
				ConfigSyncMinInterval:    0,
				CollectorMaxEvents:       0,
				InProcessEvaluation:      false,
				AllowContextDateTime:     false,
				DisableSSE:               false,
				DisableWebsocket:         false,
				WebsocketPingInterval:    0,
				Port:                     0,
				MonitoringPort:           0,
				EnableH2C:                false,
				Debug:                    false,
				Swagger:                  false,
				Pprof:                    false,
				ExposeLegacyMetrics:      false,
				DisableVersionHeader:     false,
				DisableSemaphoreMetadata: false,
			}, err
		}
	}

	err := applyListeners(&settings, cfg, secrets)
	if err != nil {
		return api.Settings{
			Version:                  "",
			Mode:                     "",
			Host:                     "",
			MonitoringHost:           nil,
			UnixSocketMode:           nil,
			UnixSocketPath:           "",
			WebsocketAllowedOrigins:  nil,
			TLS:                      nil,
			MonitoringTLS:            nil,
			OfrepEventStream:         ofrep.EventStream{},
			Telemetry:                opentelemetry.Settings{},
			ValidateFlags:            semaphore.ValidateFlagsLimits{},
			EvaluationMaxBodyBytes:   0,
			CollectorMaxBodyBytes:    0,
			ConfigSyncMinInterval:    0,
			CollectorMaxEvents:       0,
			InProcessEvaluation:      false,
			AllowContextDateTime:     false,
			DisableSSE:               false,
			DisableWebsocket:         false,
			WebsocketPingInterval:    0,
			Port:                     0,
			MonitoringPort:           0,
			EnableH2C:                false,
			Debug:                    false,
			Swagger:                  false,
			Pprof:                    false,
			ExposeLegacyMetrics:      false,
			DisableVersionHeader:     false,
			DisableSemaphoreMetadata: false,
		}, err
	}

	return settings, nil
}

// applyListeners reads the listeners of the file into the settings: one api listener (not with a unix socket) and at
// most one ops listener.
func applyListeners(settings *api.Settings, cfg *bootstrap.Config, secrets bootstrap.LoadOptions) error {
	var apiHost string

	socket := cfg.Server.UnixSocketPath != ""

	for i := range cfg.Server.Listeners {
		listener := &cfg.Server.Listeners[i]

		host, port, err := listenerAddress(i, listener)
		if err != nil {
			return err
		}

		switch listener.Role {
		case bootstrap.RoleOps:
			if settings.MonitoringPort != 0 {
				return fmt.Errorf("%w: more than one ops listener", ErrListeners)
			}

			settings.MonitoringPort, settings.MonitoringHost = port, &host

			err = setTLS(&settings.MonitoringTLS, i, host, secrets, listener)
			if err != nil {
				return err
			}
		default:
			if socket {
				return fmt.Errorf(
					"%w: server.unixSocketPath and the api listener %q are alternatives", ErrListeners, listener.Name)
			}

			if settings.Port != 0 {
				return fmt.Errorf("%w: more than one api listener", ErrListeners)
			}

			settings.Port, apiHost = port, host
			settings.EnableH2C = slices.Contains(listener.Protocols, bootstrap.ProtocolH2C)

			err = setTLS(&settings.TLS, i, host, secrets, listener)
			if err != nil {
				return err
			}
		}
	}

	settings.Host = apiHost

	return nil
}

// applySocket makes the server serve the API on the unix socket of the file.
func applySocket(settings *api.Settings, srv *bootstrap.Server) error {
	mode, err := bootstrap.ParseUnixSocketMode(srv.UnixSocketMode)
	if err != nil {
		return fmt.Errorf("%w: server.unixSocketMode: %w", ErrListeners, err)
	}

	settings.Mode = api.ServerModeUnixSocket
	settings.UnixSocketPath = srv.UnixSocketPath
	settings.UnixSocketMode = &mode

	return nil
}

// usesTLS reports whether a listener serves TLS: it has a tls block or the protocol h2.
func usesTLS(listener *bootstrap.Listener) bool {
	return listener.TLS != nil || slices.Contains(listener.Protocols, bootstrap.ProtocolH2)
}

// setTLS sets *dst to the TLS settings of the listener, and leaves it nil for a cleartext one.
func setTLS(
	dst **api.TLS, index int, host string, secrets bootstrap.LoadOptions, listener *bootstrap.Listener,
) error {
	if !usesTLS(listener) {
		return nil
	}

	settings, err := tlsSettings(listener, host, secrets)
	if err != nil {
		return fmt.Errorf("server.listeners[%d].tls: %w", index, err)
	}

	*dst = settings

	return nil
}

// tlsSettings returns the TLS settings of a listener for which [usesTLS] is true. Without files or a cert and key the
// server generates the certificate. The minimum version
// "1.3" is TLS 1.3, anything else (the default "1.2" included) is TLS 1.2. The error names the key, never the value.
func tlsSettings(listener *bootstrap.Listener, host string, secrets bootstrap.LoadOptions) (*api.TLS, error) {
	block := listener.TLS
	if block == nil {
		block = &bootstrap.TLS{}
	}

	minVersion := uint16(tls.VersionTLS12)
	if block.MinVersion == bootstrap.TLSVersion13 {
		minVersion = tls.VersionTLS13
	}

	out := &api.TLS{
		CertFile:   block.CertFile,
		KeyFile:    block.KeyFile,
		BindHost:   host,
		MinVersion: minVersion,
		HTTP2:      slices.Contains(listener.Protocols, bootstrap.ProtocolH2),
	}

	if block.SelfSigned != nil {
		out.Hosts = block.SelfSigned.Hosts
	}

	if block.Cert.IsSet() {
		cert, err := block.Cert.Resolve(secrets)
		if err != nil {
			return nil, fmt.Errorf("cert: %w", err)
		}

		key, err := block.Key.Resolve(secrets)
		if err != nil {
			return nil, fmt.Errorf("key: %w", err)
		}

		certErr := nonEmpty("cert", block.Cert, cert)
		if certErr != nil {
			return nil, certErr
		}

		keyErr := nonEmpty("key", block.Key, key)
		if keyErr != nil {
			return nil, keyErr
		}

		out.CertPEM, out.KeyPEM = cert.Reveal(), key
	}

	return out, nil
}

// nonEmpty refuses a resolved secret that is empty or only white space. The error names the key and the variable,
// never the value.
func nonEmpty(key string, ref bootstrap.Secret, resolved secret.Secret) error {
	if strings.TrimSpace(resolved.Reveal()) != "" {
		return nil
	}

	if name, ok := ref.EnvName(); ok {
		return fmt.Errorf("%s: %w: environment variable %s is empty", key, ErrEmptyPEM, name)
	}

	return fmt.Errorf("%s: %w", key, ErrEmptyPEM)
}

// listenerAddress splits the address of the listener at index, an error names the key.
func listenerAddress(index int, listener *bootstrap.Listener) (string, int, error) {
	host, port, err := splitAddress(listener.Address)
	if err != nil {
		return "", 0, fmt.Errorf("server.listeners[%d].address: %w", index, err)
	}

	return host, port, nil
}

// splitAddress splits host:port into the host and a port in [1, 65535].
func splitAddress(address string) (string, int, error) {
	host, rawPort, err := net.SplitHostPort(address)
	if err != nil {
		return "", 0, fmt.Errorf("%w: %w", ErrListeners, err)
	}

	port, err := strconv.ParseUint(rawPort, 10, 16)
	if err != nil || port == 0 {
		return "", 0, fmt.Errorf("%w: port %q", ErrListeners, rawPort)
	}

	return host, int(port), nil
}

// validateFlagsLimits returns the limits of the validate flags endpoint; a limit the file does not set is zero, which
// the endpoint reads as its default.
func validateFlagsLimits(file *bootstrap.ValidateFlags) semaphore.ValidateFlagsLimits {
	var limits semaphore.ValidateFlagsLimits

	if file.MaxJSONBodySize != nil {
		limits.MaxJSONBodySize = int64(*file.MaxJSONBodySize)
	}

	if file.MaxYAMLBodySize != nil {
		limits.MaxYAMLBodySize = int64(*file.MaxYAMLBodySize)
	}

	if file.MaxTOMLBodySize != nil {
		limits.MaxTOMLBodySize = int64(*file.MaxTOMLBodySize)
	}

	return limits
}

// evaluationMaxBodyBytes returns the limit of the body of the evaluation endpoints; zero when the file does not set it,
// which the endpoints read as their default.
func evaluationMaxBodyBytes(file *bootstrap.EvaluationEndpoints) int64 {
	if file.MaxBodySize == nil {
		return 0
	}

	return int64(*file.MaxBodySize)
}

// collectorMaxBodyBytes returns the limit of the body of the data collector; zero when the file does not set it,
// which the collector reads as its default.
func collectorMaxBodyBytes(file *bootstrap.Collector) int64 {
	if file.MaxBodySize == nil {
		return 0
	}

	return int64(*file.MaxBodySize)
}

// collectorMaxEvents returns the limit of events in one request of the data collector; zero when the file does not set
// it, which the collector reads as its default.
func collectorMaxEvents(file *bootstrap.Collector) int {
	if file.MaxEvents == nil {
		return 0
	}

	return int(*file.MaxEvents)
}
