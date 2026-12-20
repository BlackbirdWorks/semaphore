package corehttp_test

import (
	"crypto/tls"
	"fmt"
	"io/fs"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/api/opentelemetry"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
)

const (
	roleAPI  = "api"
	roleOps  = "ops"
	sockPath = "/run/s.sock"
)

const (
	apiAddress   = ":1032"
	opsAddress   = "127.0.0.1:2"
	certPEMValue = "cert-pem"
	tlsCert      = "/c.pem"
	tlsKey       = "/k.pem"
)

func listeners(l ...bootstrap.Listener) bootstrap.Config {
	return bootstrap.Config{Server: bootstrap.Server{Listeners: l}}
}

func TestSettingsFrom(t *testing.T) {
	t.Parallel()

	withTelemetry := listeners(bootstrap.Listener{Name: roleAPI, Address: "127.0.0.1:8080", Role: bootstrap.RoleAPI,
		Protocols: []string{bootstrap.ProtocolHTTP1, bootstrap.ProtocolH2C}})
	withTelemetry.Observability.Metrics.LegacyNames = true
	withTelemetry.Observability.Tracing = bootstrap.Tracing{OTLPEndpoint: "collector:4317", ServiceName: "svc",
		Sampler: "always_on", TrustedCaller: true}
	withTelemetry.Evaluation.DisableSemaphoreMetadata = true

	tests := []struct {
		name    string
		cfg     bootstrap.Config
		want    api.Settings
		wantErr bool
	}{
		{
			name: "one api listener",
			cfg:  listeners(bootstrap.Listener{Name: roleAPI, Address: ":1031", Role: bootstrap.RoleAPI}),
			want: api.Settings{
				Version:                  "v",
				AllowContextDateTime:     true,
				Mode:                     api.ServerModeHTTP,
				Port:                     1031,
				Telemetry:                opentelemetry.Settings{Version: "v"},
				Host:                     "",
				MonitoringHost:           nil,
				UnixSocketMode:           nil,
				UnixSocketPath:           "",
				WebsocketAllowedOrigins:  nil,
				TLS:                      nil,
				MonitoringTLS:            nil,
				OfrepEventStream:         ofrep.EventStream{},
				ValidateFlags:            semaphore.ValidateFlagsLimits{},
				EvaluationMaxBodyBytes:   0,
				CollectorMaxBodyBytes:    0,
				ConfigSyncMinInterval:    0,
				CollectorMaxEvents:       0,
				InProcessEvaluation:      false,
				DisableSSE:               false,
				DisableWebsocket:         false,
				WebsocketPingInterval:    0,
				MonitoringPort:           0,
				EnableH2C:                false,
				Debug:                    false,
				Swagger:                  false,
				Pprof:                    false,
				ExposeLegacyMetrics:      false,
				DisableVersionHeader:     false,
				DisableSemaphoreMetadata: false,
			},
		},
		{
			name: "api with h2c, legacy metrics, tracing and metadata",
			cfg:  withTelemetry,
			want: api.Settings{
				Version:                  "v",
				AllowContextDateTime:     true,
				Mode:                     api.ServerModeHTTP,
				Host:                     "127.0.0.1",
				Port:                     8080,
				EnableH2C:                true,
				ExposeLegacyMetrics:      true,
				DisableSemaphoreMetadata: true,
				Telemetry: opentelemetry.Settings{Version: "v", OTLPEndpoint: "collector:4317", ServiceName: "svc",
					Sampler: "always_on", TrustedCaller: true},
				MonitoringHost:          nil,
				UnixSocketMode:          nil,
				UnixSocketPath:          "",
				WebsocketAllowedOrigins: nil,
				TLS:                     nil,
				MonitoringTLS:           nil,
				OfrepEventStream:        ofrep.EventStream{},
				ValidateFlags:           semaphore.ValidateFlagsLimits{},
				EvaluationMaxBodyBytes:  0,
				CollectorMaxBodyBytes:   0,
				ConfigSyncMinInterval:   0,
				CollectorMaxEvents:      0,
				InProcessEvaluation:     false,
				DisableSSE:              false,
				DisableWebsocket:        false,
				WebsocketPingInterval:   0,
				MonitoringPort:          0,
				Debug:                   false,
				Swagger:                 false,
				Pprof:                   false,
				DisableVersionHeader:    false,
			},
		},
		{
			name: "api with tls and h2, default minimum version",
			cfg: listeners(bootstrap.Listener{Name: roleAPI, Address: ":1", Role: bootstrap.RoleAPI,
				Protocols: []string{bootstrap.ProtocolHTTP1, bootstrap.ProtocolH2},
				TLS:       &bootstrap.TLS{CertFile: tlsCert, KeyFile: tlsKey, MinVersion: bootstrap.TLSVersion12}}),
			want: api.Settings{
				Version:                  "v",
				AllowContextDateTime:     true,
				Mode:                     api.ServerModeHTTP,
				Port:                     1,
				TLS:                      &api.TLS{CertFile: tlsCert, KeyFile: tlsKey, MinVersion: tls.VersionTLS12, HTTP2: true},
				Telemetry:                opentelemetry.Settings{Version: "v"},
				Host:                     "",
				MonitoringHost:           nil,
				UnixSocketMode:           nil,
				UnixSocketPath:           "",
				WebsocketAllowedOrigins:  nil,
				MonitoringTLS:            nil,
				OfrepEventStream:         ofrep.EventStream{},
				ValidateFlags:            semaphore.ValidateFlagsLimits{},
				EvaluationMaxBodyBytes:   0,
				CollectorMaxBodyBytes:    0,
				ConfigSyncMinInterval:    0,
				CollectorMaxEvents:       0,
				InProcessEvaluation:      false,
				DisableSSE:               false,
				DisableWebsocket:         false,
				WebsocketPingInterval:    0,
				MonitoringPort:           0,
				EnableH2C:                false,
				Debug:                    false,
				Swagger:                  false,
				Pprof:                    false,
				ExposeLegacyMetrics:      false,
				DisableVersionHeader:     false,
				DisableSemaphoreMetadata: false,
			},
		},
		{
			name: "ops with tls 1.3 and no h2",
			cfg: listeners(
				bootstrap.Listener{Name: roleAPI, Address: ":1", Role: bootstrap.RoleAPI},
				bootstrap.Listener{Name: roleOps, Address: ":2", Role: bootstrap.RoleOps,
					TLS: &bootstrap.TLS{CertFile: tlsCert, KeyFile: tlsKey, MinVersion: bootstrap.TLSVersion13}}),
			want: api.Settings{
				Version:                  "v",
				AllowContextDateTime:     true,
				Mode:                     api.ServerModeHTTP,
				Port:                     1,
				MonitoringPort:           2,
				MonitoringHost:           new(""),
				MonitoringTLS:            &api.TLS{CertFile: tlsCert, KeyFile: tlsKey, MinVersion: tls.VersionTLS13},
				Telemetry:                opentelemetry.Settings{Version: "v"},
				Host:                     "",
				UnixSocketMode:           nil,
				UnixSocketPath:           "",
				WebsocketAllowedOrigins:  nil,
				TLS:                      nil,
				OfrepEventStream:         ofrep.EventStream{},
				ValidateFlags:            semaphore.ValidateFlagsLimits{},
				EvaluationMaxBodyBytes:   0,
				CollectorMaxBodyBytes:    0,
				ConfigSyncMinInterval:    0,
				CollectorMaxEvents:       0,
				InProcessEvaluation:      false,
				DisableSSE:               false,
				DisableWebsocket:         false,
				WebsocketPingInterval:    0,
				EnableH2C:                false,
				Debug:                    false,
				Swagger:                  false,
				Pprof:                    false,
				ExposeLegacyMetrics:      false,
				DisableVersionHeader:     false,
				DisableSemaphoreMetadata: false,
			},
		},
		{
			name: "api and ops on one host",
			cfg: listeners(
				bootstrap.Listener{Name: roleAPI, Address: "0.0.0.0:1", Role: bootstrap.RoleAPI},
				bootstrap.Listener{Name: roleOps, Address: "0.0.0.0:2", Role: bootstrap.RoleOps}),
			want: api.Settings{
				Version:                  "v",
				AllowContextDateTime:     true,
				Mode:                     api.ServerModeHTTP,
				Host:                     "0.0.0.0",
				Port:                     1,
				MonitoringPort:           2,
				MonitoringHost:           new("0.0.0.0"),
				Telemetry:                opentelemetry.Settings{Version: "v"},
				UnixSocketMode:           nil,
				UnixSocketPath:           "",
				WebsocketAllowedOrigins:  nil,
				TLS:                      nil,
				MonitoringTLS:            nil,
				OfrepEventStream:         ofrep.EventStream{},
				ValidateFlags:            semaphore.ValidateFlagsLimits{},
				EvaluationMaxBodyBytes:   0,
				CollectorMaxBodyBytes:    0,
				ConfigSyncMinInterval:    0,
				CollectorMaxEvents:       0,
				InProcessEvaluation:      false,
				DisableSSE:               false,
				DisableWebsocket:         false,
				WebsocketPingInterval:    0,
				EnableH2C:                false,
				Debug:                    false,
				Swagger:                  false,
				Pprof:                    false,
				ExposeLegacyMetrics:      false,
				DisableVersionHeader:     false,
				DisableSemaphoreMetadata: false,
			},
		},
		{
			name: "ops on another host",
			cfg: listeners(
				bootstrap.Listener{Name: roleAPI, Address: "0.0.0.0:1", Role: bootstrap.RoleAPI},
				bootstrap.Listener{Name: roleOps, Address: opsAddress, Role: bootstrap.RoleOps}),
			want: api.Settings{
				Version:                  "v",
				AllowContextDateTime:     true,
				Mode:                     api.ServerModeHTTP,
				Host:                     "0.0.0.0",
				Port:                     1,
				MonitoringPort:           2,
				MonitoringHost:           new("127.0.0.1"),
				Telemetry:                opentelemetry.Settings{Version: "v"},
				UnixSocketMode:           nil,
				UnixSocketPath:           "",
				WebsocketAllowedOrigins:  nil,
				TLS:                      nil,
				MonitoringTLS:            nil,
				OfrepEventStream:         ofrep.EventStream{},
				ValidateFlags:            semaphore.ValidateFlagsLimits{},
				EvaluationMaxBodyBytes:   0,
				CollectorMaxBodyBytes:    0,
				ConfigSyncMinInterval:    0,
				CollectorMaxEvents:       0,
				InProcessEvaluation:      false,
				DisableSSE:               false,
				DisableWebsocket:         false,
				WebsocketPingInterval:    0,
				EnableH2C:                false,
				Debug:                    false,
				Swagger:                  false,
				Pprof:                    false,
				ExposeLegacyMetrics:      false,
				DisableVersionHeader:     false,
				DisableSemaphoreMetadata: false,
			},
		},
		{
			name: "two api listeners",
			cfg: listeners(
				bootstrap.Listener{Name: "a", Address: ":1", Role: bootstrap.RoleAPI},
				bootstrap.Listener{Name: "b", Address: ":2", Role: bootstrap.RoleAPI}),
			wantErr: true,
		},
		{
			name: "two ops listeners",
			cfg: listeners(
				bootstrap.Listener{Name: "a", Address: ":1", Role: bootstrap.RoleOps},
				bootstrap.Listener{Name: "b", Address: ":2", Role: bootstrap.RoleOps}),
			wantErr: true,
		},
		{name: "a port that is not a number", cfg: listeners(bootstrap.Listener{Address: ":http"}), wantErr: true},
		{name: "port zero", cfg: listeners(bootstrap.Listener{Address: ":0"}), wantErr: true},
		{name: "no port", cfg: listeners(bootstrap.Listener{Address: "localhost"}), wantErr: true},
		{
			name: "a unix socket with a mode",
			cfg:  bootstrap.Config{Server: bootstrap.Server{UnixSocketPath: sockPath, UnixSocketMode: "0600"}},
			want: api.Settings{
				Version:                  "v",
				AllowContextDateTime:     true,
				Mode:                     api.ServerModeUnixSocket,
				UnixSocketPath:           sockPath,
				UnixSocketMode:           new(fs.FileMode(0o600)),
				Telemetry:                opentelemetry.Settings{Version: "v"},
				Host:                     "",
				MonitoringHost:           nil,
				WebsocketAllowedOrigins:  nil,
				TLS:                      nil,
				MonitoringTLS:            nil,
				OfrepEventStream:         ofrep.EventStream{},
				ValidateFlags:            semaphore.ValidateFlagsLimits{},
				EvaluationMaxBodyBytes:   0,
				CollectorMaxBodyBytes:    0,
				ConfigSyncMinInterval:    0,
				CollectorMaxEvents:       0,
				InProcessEvaluation:      false,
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
			},
		},
		{
			name: "a unix socket with mode zero keeps zero",
			cfg:  bootstrap.Config{Server: bootstrap.Server{UnixSocketPath: sockPath, UnixSocketMode: "000"}},
			want: api.Settings{
				Version:                  "v",
				AllowContextDateTime:     true,
				Mode:                     api.ServerModeUnixSocket,
				UnixSocketPath:           sockPath,
				UnixSocketMode:           new(fs.FileMode(0)),
				Telemetry:                opentelemetry.Settings{Version: "v"},
				Host:                     "",
				MonitoringHost:           nil,
				WebsocketAllowedOrigins:  nil,
				TLS:                      nil,
				MonitoringTLS:            nil,
				OfrepEventStream:         ofrep.EventStream{},
				ValidateFlags:            semaphore.ValidateFlagsLimits{},
				EvaluationMaxBodyBytes:   0,
				CollectorMaxBodyBytes:    0,
				ConfigSyncMinInterval:    0,
				CollectorMaxEvents:       0,
				InProcessEvaluation:      false,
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
			},
		},
		{
			name: "a unix socket without a mode has the default mode",
			cfg:  bootstrap.Config{Server: bootstrap.Server{UnixSocketPath: sockPath}},
			want: api.Settings{
				Version:                  "v",
				AllowContextDateTime:     true,
				Mode:                     api.ServerModeUnixSocket,
				UnixSocketPath:           sockPath,
				UnixSocketMode:           new(api.DefaultUnixSocketMode),
				Telemetry:                opentelemetry.Settings{Version: "v"},
				Host:                     "",
				MonitoringHost:           nil,
				WebsocketAllowedOrigins:  nil,
				TLS:                      nil,
				MonitoringTLS:            nil,
				OfrepEventStream:         ofrep.EventStream{},
				ValidateFlags:            semaphore.ValidateFlagsLimits{},
				EvaluationMaxBodyBytes:   0,
				CollectorMaxBodyBytes:    0,
				ConfigSyncMinInterval:    0,
				CollectorMaxEvents:       0,
				InProcessEvaluation:      false,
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
			},
		},
		{
			name: "a unix socket and an ops listener",
			cfg: bootstrap.Config{Server: bootstrap.Server{UnixSocketPath: sockPath,
				Listeners: []bootstrap.Listener{{Name: roleOps, Address: opsAddress, Role: bootstrap.RoleOps}}}},
			want: api.Settings{
				Version:                  "v",
				AllowContextDateTime:     true,
				Mode:                     api.ServerModeUnixSocket,
				UnixSocketPath:           sockPath,
				UnixSocketMode:           new(api.DefaultUnixSocketMode),
				MonitoringPort:           2,
				MonitoringHost:           new("127.0.0.1"),
				Telemetry:                opentelemetry.Settings{Version: "v"},
				Host:                     "",
				WebsocketAllowedOrigins:  nil,
				TLS:                      nil,
				MonitoringTLS:            nil,
				OfrepEventStream:         ofrep.EventStream{},
				ValidateFlags:            semaphore.ValidateFlagsLimits{},
				EvaluationMaxBodyBytes:   0,
				CollectorMaxBodyBytes:    0,
				ConfigSyncMinInterval:    0,
				CollectorMaxEvents:       0,
				InProcessEvaluation:      false,
				DisableSSE:               false,
				DisableWebsocket:         false,
				WebsocketPingInterval:    0,
				Port:                     0,
				EnableH2C:                false,
				Debug:                    false,
				Swagger:                  false,
				Pprof:                    false,
				ExposeLegacyMetrics:      false,
				DisableVersionHeader:     false,
				DisableSemaphoreMetadata: false,
			},
		},
		{
			name: "a unix socket and an api listener",
			cfg: bootstrap.Config{Server: bootstrap.Server{UnixSocketPath: sockPath,
				Listeners: []bootstrap.Listener{{Name: roleAPI, Address: ":1", Role: bootstrap.RoleAPI}}}},
			wantErr: true,
		},
		{
			name:    "a unix socket with a mode that is not octal",
			cfg:     bootstrap.Config{Server: bootstrap.Server{UnixSocketPath: sockPath, UnixSocketMode: "rw"}},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := corehttp.SettingsFrom(&tt.cfg, "v")
			if tt.wantErr {
				require.ErrorIs(t, err, corehttp.ErrListeners)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

// The refresh endpoint polls the flag sources at once, through the poll of the schedule, and says what it found. Only
// an admin key may ask.
func TestRefreshPollsNow(t *testing.T) {
	t.Parallel()

	rig := newV2(t)

	tests := []struct {
		name       string
		key        string
		wantBody   string
		wantStatus int
		publish    bool
	}{
		{
			name:       "a new generation",
			publish:    true,
			key:        adminKey,
			wantStatus: http.StatusOK,
			wantBody: `{"result":"updated","generation":2,"refreshed":true,"changed":true,"applied":true,` +
				`"appliedGeneration":2}`,
		},
		{
			name: "nothing new", key: adminKey, wantStatus: http.StatusOK,
			wantBody: `{"result":"not_modified","generation":2,"refreshed":true,"applied":true,"appliedGeneration":2}`,
		},
		{
			name:       "a flag set key",
			key:        tenantKey,
			wantStatus: http.StatusUnauthorized,
			wantBody:   `{"message":"Unauthorized"}`,
		},
	}

	for _, tt := range tests {
		if tt.publish {
			// a change of the content: the generation only goes up when the files differ
			for name, data := range rig.flags {
				rig.flags[name] = append(append([]byte(nil), data...), []byte("# changed\n")...)
			}

			rig.publish(t)
		}

		status, _, body := do(t, http.MethodPost, rig.opsURL+pathRefresh, "", keyHeader(tt.key))

		assert.Equal(t, tt.wantStatus, status, tt.name)
		assert.JSONEq(t, tt.wantBody, string(body), tt.name)
	}
}

// The settings of the file reach the HTTP layer: the profiler, the advertised event stream and the validate limits.
func TestSettingsFromServerSettings(t *testing.T) {
	t.Parallel()

	const (
		kib        = 1 << 10
		streamBase = "https://flags.example.com"
	)

	collectorLimit := bootstrap.ByteSize(32 << 20)
	evaluationLimit := bootstrap.ByteSize(128 << 10)
	jsonLimit, yamlLimit := bootstrap.ByteSize(2<<20), bootstrap.ByteSize(100*kib)
	tomlLimit := bootstrap.ByteSize(50 * kib)

	apiOnly := bootstrap.Listener{Name: roleAPI, Address: ":1031", Role: bootstrap.RoleAPI}

	tests := []struct {
		server             bootstrap.Server
		name               string
		wantLimits         semaphore.ValidateFlagsLimits
		wantBody           int64
		wantEvaluationBody int64
		// wantEvents is the limit of events per request of the collector, zero for the default of the collector.
		wantEvents int
		wantPprof  bool
		wantStream bool
		wantErr    bool
	}{
		{name: "nothing set", server: bootstrap.Server{Listeners: []bootstrap.Listener{apiOnly}}},
		{
			name: "pprof on", wantPprof: true,
			server: bootstrap.Server{
				Listeners: []bootstrap.Listener{apiOnly}, Ops: bootstrap.Ops{Pprof: bootstrap.Pprof{Enabled: true}},
			},
		},
		{
			name: "event stream advertised", wantStream: true,
			server: bootstrap.Server{
				Listeners:        []bootstrap.Listener{apiOnly},
				OFREPEventStream: bootstrap.OFREPEventStream{BaseURL: streamBase, InactivityDelaySec: 30},
			},
		},
		{
			name: "event stream with a URL that is not valid", wantErr: true,
			server: bootstrap.Server{
				Listeners:        []bootstrap.Listener{apiOnly},
				OFREPEventStream: bootstrap.OFREPEventStream{BaseURL: "ftp://x"},
			},
		},
		{
			name: "limits set",
			wantLimits: semaphore.ValidateFlagsLimits{
				MaxJSONBodySize: 2 << 20, MaxYAMLBodySize: 100 * kib, MaxTOMLBodySize: 50 * kib,
			},
			server: bootstrap.Server{
				Listeners: []bootstrap.Listener{apiOnly},
				ValidateFlags: bootstrap.ValidateFlags{
					MaxJSONBodySize: &jsonLimit, MaxYAMLBodySize: &yamlLimit, MaxTOMLBodySize: &tomlLimit,
				},
			},
		},
		{
			name: "evaluation body limit set", wantEvaluationBody: 128 << 10,
			server: bootstrap.Server{
				Listeners: []bootstrap.Listener{
					apiOnly,
				},
				Evaluation: bootstrap.EvaluationEndpoints{MaxBodySize: &evaluationLimit},
			},
		},
		{
			name: "collector body limit set", wantBody: 32 << 20,
			server: bootstrap.Server{
				Listeners: []bootstrap.Listener{apiOnly}, Collector: bootstrap.Collector{MaxBodySize: &collectorLimit},
			},
		},
		{
			name: "collector event limit set", wantEvents: 5000,
			server: bootstrap.Server{
				Listeners: []bootstrap.Listener{
					apiOnly,
				},
				Collector: bootstrap.Collector{MaxEvents: new(bootstrap.EventLimit(5000))},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := corehttp.SettingsFrom(&bootstrap.Config{Server: tt.server}, "v")
			if tt.wantErr {
				require.Error(t, err)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantPprof, got.Pprof)
			assert.Equal(t, tt.wantStream, got.OfrepEventStream.IsEnabled())
			assert.Equal(t, tt.wantLimits, got.ValidateFlags)
			assert.Equal(t, tt.wantBody, got.CollectorMaxBodyBytes)
			assert.Equal(t, tt.wantEvaluationBody, got.EvaluationMaxBodyBytes)
			assert.Equal(t, tt.wantEvents, got.CollectorMaxEvents)
		})
	}
}

func TestSettingsFrom_tlsSources(t *testing.T) {
	t.Parallel()

	env := map[string]string{"CERT_PEM": certPEMValue, "KEY_PEM": "key-pem-secret"}
	secrets := bootstrap.LoadOptions{
		LookupEnv: func(name string) (string, bool) {
			v, ok := env[name]

			return v, ok
		},
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}

	fromEnv := func(name string) bootstrap.Secret {
		var s bootstrap.Secret
		require.NoError(t, yaml.Unmarshal([]byte("{fromEnv: "+name+"}"), &s))

		return s
	}

	tests := []struct {
		wantErr      error
		wantTLS      *api.TLS
		name         string
		wantKey      string
		wantErrNoKey string
		listener     bootstrap.Listener
	}{
		{
			name:     "cleartext by default",
			listener: bootstrap.Listener{Name: roleAPI, Address: "10.0.0.5:1", Role: bootstrap.RoleAPI},
		},
		{
			name: "h2 without a tls block is self-signed, on the bind address",
			listener: bootstrap.Listener{Name: roleAPI, Address: "10.0.0.5:1", Role: bootstrap.RoleAPI,
				Protocols: []string{bootstrap.ProtocolH2}},
			wantTLS: &api.TLS{BindHost: "10.0.0.5", MinVersion: tls.VersionTLS12, HTTP2: true},
		},
		{
			name: "a tls block with only a minimum version and hosts is self-signed",
			listener: bootstrap.Listener{Name: roleAPI, Address: ":1", Role: bootstrap.RoleAPI,
				TLS: &bootstrap.TLS{MinVersion: bootstrap.TLSVersion13,
					SelfSigned: &bootstrap.SelfSigned{Hosts: []string{"relay.internal"}}}},
			wantTLS: &api.TLS{MinVersion: tls.VersionTLS13, Hosts: []string{"relay.internal"}},
		},
		{
			name: "cert and key from the environment",
			listener: bootstrap.Listener{Name: roleAPI, Address: ":1", Role: bootstrap.RoleAPI,
				Protocols: []string{bootstrap.ProtocolH2},
				TLS:       &bootstrap.TLS{Cert: fromEnv("CERT_PEM"), Key: fromEnv("KEY_PEM")}},
			wantTLS: &api.TLS{CertPEM: certPEMValue, MinVersion: tls.VersionTLS12, HTTP2: true},
			wantKey: "key-pem-secret",
		},
		{
			name: "cert variable not set",
			listener: bootstrap.Listener{Name: roleAPI, Address: ":1", Role: bootstrap.RoleAPI,
				TLS: &bootstrap.TLS{Cert: fromEnv("NOPE"), Key: fromEnv("KEY_PEM")}},
			wantErr: bootstrap.ErrSecretUnresolved,
		},
		{
			name: "key variable not set, the error shows no value",
			listener: bootstrap.Listener{Name: roleAPI, Address: ":1", Role: bootstrap.RoleAPI,
				TLS: &bootstrap.TLS{Cert: fromEnv("CERT_PEM"), Key: fromEnv("NOPE")}},
			wantErr:      bootstrap.ErrSecretUnresolved,
			wantErrNoKey: certPEMValue,
		},
		{
			name: "ops listener with h2 is self-signed too",
			listener: bootstrap.Listener{Name: roleOps, Address: opsAddress, Role: bootstrap.RoleOps,
				Protocols: []string{bootstrap.ProtocolH2}},
			wantTLS: &api.TLS{BindHost: "127.0.0.1", MinVersion: tls.VersionTLS12, HTTP2: true},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := listeners(tt.listener)
			got, err := corehttp.SettingsWithSecrets(&cfg, "v", secrets)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.NotContains(t, err.Error(), "key-pem-secret")

				if tt.wantErrNoKey != "" {
					assert.NotContains(t, err.Error(), tt.wantErrNoKey)
				}

				return
			}

			require.NoError(t, err)

			gotTLS := got.TLS
			if tt.listener.Role == bootstrap.RoleOps {
				gotTLS = got.MonitoringTLS
			}

			if tt.wantTLS == nil {
				assert.Nil(t, gotTLS)

				return
			}

			require.NotNil(t, gotTLS)
			assert.Equal(t, tt.wantKey, gotTLS.KeyPEM.Reveal())
			assert.NotContains(t, fmt.Sprintf("%v %+v %#v", gotTLS, gotTLS, gotTLS), "key-pem-secret")

			gotTLS.KeyPEM = tt.wantTLS.KeyPEM
			assert.Equal(t, tt.wantTLS, gotTLS)
		})
	}
}

// A secret that resolves to nothing is a startup error that names the key and the variable, and never turns the
// listener into a self-signed one.
func TestListenerTLS_emptySecrets(t *testing.T) {
	t.Parallel()

	const doc = "version: 2\nserver:\n  listeners:\n    - {name: api, address: \"127.0.0.1:1031\", " +
		"tls: {cert: {fromEnv: CERT}, key: {fromEnv: KEY}}}\n"

	tests := []struct {
		name     string
		wantKey  string
		certText string
		keyText  string
	}{
		{name: "empty cert", wantKey: "cert", certText: "", keyText: "k"},
		{name: "empty key", wantKey: "key", certText: "c", keyText: ""},
		{name: "white space only cert", wantKey: "cert", certText: " \t\n", keyText: "k"},
		{name: "white space only key", wantKey: "key", certText: "c", keyText: "\n\n "},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := map[string]string{"CERT": tt.certText, "KEY": tt.keyText}
			opts := bootstrap.LoadOptions{
				LookupEnv: func(name string) (string, bool) {
					v, ok := env[name]

					return v, ok
				},
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			}

			cfg, err := bootstrap.Parse([]byte(doc), nil, opts)
			require.NoError(t, err)

			_, err = corehttp.SettingsWithSecrets(cfg, "v", opts)
			require.ErrorIs(t, err, corehttp.ErrEmptyPEM)
			require.ErrorContains(t, err, "tls: "+tt.wantKey+": ")
			require.ErrorContains(t, err, "environment variable "+strings.ToUpper(tt.wantKey)+" is empty")
		})
	}
}

// The sources a listener can end up with, as the server sees them.
const (
	srcCleartext  = "cleartext"
	srcSelfSigned = "selfSigned"
	srcFiles      = "files"
	srcEnv        = "env"
)

// outcome is what a file gives: a source, or an error that names the keys.
type outcome struct {
	source  string
	wantErr string
}

func src(source string) outcome { return outcome{source: source} }

func fails(keys string) outcome { return outcome{wantErr: keys} }

// source reads the source of the listener from what the server gets.
func sourceOf(t *testing.T, doc string, env map[string]string) (string, error) {
	t.Helper()

	opts := bootstrap.LoadOptions{
		LookupEnv: func(name string) (string, bool) {
			v, ok := env[name]

			return v, ok
		},
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}

	cfg, err := bootstrap.Parse([]byte(doc), nil, opts)
	if err != nil {
		return "", fmt.Errorf("parse: %w", err)
	}

	settings, err := corehttp.SettingsWithSecrets(cfg, "v", opts)
	if err != nil {
		return "", fmt.Errorf("settings with secrets: %w", err)
	}

	switch tlsSettings := settings.TLS; {
	case tlsSettings == nil:
		return srcCleartext, nil
	case tlsSettings.CertFile != "":
		return srcFiles, nil
	case tlsSettings.CertPEM != "":
		return srcEnv, nil
	default:
		return srcSelfSigned, nil
	}
}

// Every combination of the protocols and of the tls block either gives one stated source or an error that names the
// keys.
func TestListenerTLS_sourceMatrix(t *testing.T) {
	t.Parallel()

	const (
		head   = "version: 2\nserver:\n  listeners:\n    - {name: api, address: \"127.0.0.1:1031\""
		pair   = "certFile: /c.pem, keyFile: /k.pem"
		refs   = "cert: {fromEnv: CERT}, key: {fromEnv: KEY}"
		apiTLS = "server.listeners[0].tls"
	)

	env := map[string]string{"CERT": "cert-pem", "KEY": "key-pem"}

	tests := []struct {
		name string
		tls  string
		// plain is a listener without protocols, withH2 one with h2, withH2C one with h2c
		plain, withH2, withH2C outcome
	}{
		{
			name: "no tls block", tls: "",
			plain: src(srcCleartext), withH2: src(srcSelfSigned), withH2C: src(srcCleartext),
		},
		{
			name: "empty tls block is https with a generated certificate", tls: ", tls: {}",
			plain: src(srcSelfSigned), withH2: src(srcSelfSigned), withH2C: fails("protocols[1]"),
		},
		{
			name: "selfSigned asked for", tls: ", tls: {selfSigned: {}}",
			plain: src(srcSelfSigned), withH2: src(srcSelfSigned), withH2C: fails("protocols[1]"),
		},
		{
			name: "selfSigned with hosts", tls: ", tls: {selfSigned: {hosts: [relay.internal, 10.0.0.7]}}",
			plain: src(srcSelfSigned), withH2: src(srcSelfSigned), withH2C: fails("protocols[1]"),
		},
		{
			name: "files pair", tls: ", tls: {" + pair + "}",
			plain: src(srcFiles), withH2: src(srcFiles), withH2C: fails("protocols[1]"),
		},
		{
			name: "certFile alone", tls: ", tls: {certFile: /c.pem}",
			plain: fails(apiTLS + ".keyFile"), withH2: fails(apiTLS + ".keyFile"), withH2C: fails(apiTLS + ".keyFile"),
		},
		{
			name: "keyFile alone",
			tls:  ", tls: {keyFile: /k.pem}",
			plain: fails(
				apiTLS + ".certFile",
			),
			withH2:  fails(apiTLS + ".certFile"),
			withH2C: fails(apiTLS + ".certFile"),
		},
		{
			name: "cert and key references", tls: ", tls: {" + refs + "}",
			plain: src(srcEnv), withH2: src(srcEnv), withH2C: fails("protocols[1]"),
		},
		{
			name: "cert reference alone", tls: ", tls: {cert: {fromEnv: CERT}}",
			plain: fails(apiTLS + ".key"), withH2: fails(apiTLS + ".key"), withH2C: fails(apiTLS + ".key"),
		},
		{
			name: "key reference alone", tls: ", tls: {key: {fromEnv: KEY}}",
			plain: fails(apiTLS + ".cert"), withH2: fails(apiTLS + ".cert"), withH2C: fails(apiTLS + ".cert"),
		},
		{
			name: "files and references", tls: ", tls: {" + pair + ", " + refs + "}",
			plain: fails(apiTLS), withH2: fails(apiTLS), withH2C: fails(apiTLS),
		},
		{
			name: "selfSigned with a files pair", tls: ", tls: {" + pair + ", selfSigned: {}}",
			plain: fails(apiTLS + ".selfSigned"), withH2: fails(apiTLS + ".selfSigned"),
			withH2C: fails(apiTLS + ".selfSigned"),
		},
		{
			name: "selfSigned with references", tls: ", tls: {" + refs + ", selfSigned: {}}",
			plain: fails(apiTLS + ".selfSigned"), withH2: fails(apiTLS + ".selfSigned"),
			withH2C: fails(apiTLS + ".selfSigned"),
		},
		{
			name:  "cert from a file reference is read once: certFile reloads, so it is refused",
			tls:   ", tls: {cert: {fromFile: /c.pem}, key: {fromFile: /k.pem}}",
			plain: fails(apiTLS + ".cert"), withH2: fails(apiTLS + ".cert"), withH2C: fails(apiTLS + ".cert"),
		},
	}

	for _, tt := range tests {
		for _, variant := range []struct {
			name      string
			protocols string
			want      outcome
		}{
			{"no protocols", "", tt.plain},
			{"h2", ", protocols: [http1, h2]", tt.withH2},
			{"h2c", ", protocols: [http1, h2c]", tt.withH2C},
		} {
			t.Run(tt.name+"/"+variant.name, func(t *testing.T) {
				t.Parallel()

				got, err := sourceOf(t, head+variant.protocols+tt.tls+"}\n", env)

				if variant.want.wantErr != "" {
					require.Error(t, err)
					assert.Contains(t, err.Error(), variant.want.wantErr)
					assert.NotContains(t, err.Error(), "key-pem")
					assert.Empty(t, got)

					return
				}

				require.NoError(t, err)
				assert.Equal(t, variant.want.source, got)
			})
		}
	}
}

// server.inProcessEvaluation reaches the settings of the server, and is off by default.
func TestSettingsFrom_InProcessEvaluation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		on   bool
	}{
		{name: "default", on: false},
		{name: "on", on: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := listeners(bootstrap.Listener{Name: roleAPI, Address: apiAddress, Role: bootstrap.RoleAPI})
			cfg.Server.InProcessEvaluation = tt.on

			got, err := corehttp.SettingsFrom(&cfg, "v")
			require.NoError(t, err)
			assert.Equal(t, tt.on, got.InProcessEvaluation)
		})
	}
}

// server.streams.allowedOrigins reaches the settings of the server; by default there is none (same origin only).
func TestSettingsFrom_WebsocketAllowedOrigins(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		origins []string
	}{
		{name: "no origins listed"},
		{name: "listed", origins: []string{"https://app.example"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := listeners(bootstrap.Listener{Name: roleAPI, Address: apiAddress, Role: bootstrap.RoleAPI})
			cfg.Server.Streams.AllowedOrigins = tt.origins

			got, err := corehttp.SettingsFrom(&cfg, "v")
			require.NoError(t, err)
			assert.Equal(t, tt.origins, got.WebsocketAllowedOrigins)
		})
	}
}

// server.versionHeader reaches the settings of the server, and is on by default.
func TestSettingsFrom_VersionHeader(t *testing.T) {
	t.Parallel()

	enabled, disabled := true, false

	tests := []struct {
		versionHeader *bool
		name          string
		wantDisabled  bool
	}{
		{name: "unset"},
		{name: "enabled", versionHeader: &enabled},
		{name: "set to false", versionHeader: &disabled, wantDisabled: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := listeners(bootstrap.Listener{Name: roleAPI, Address: apiAddress, Role: bootstrap.RoleAPI})
			cfg.Server.VersionHeader = tt.versionHeader

			got, err := corehttp.SettingsFrom(&cfg, "v")
			require.NoError(t, err)
			assert.Equal(t, tt.wantDisabled, got.DisableVersionHeader)
		})
	}
}

// A client date in the evaluation context is honoured unless server.allowContextDateTime is false (the behaviour of
// GO Feature Flag).
func TestSettingsFromAllowContextDateTime(t *testing.T) {
	t.Parallel()

	disabled, enabled := false, true

	tests := []struct {
		value *bool
		name  string
		want  bool
	}{
		{name: "unset", want: true},
		{name: "set to yes", value: &enabled, want: true},
		{name: "set to no", value: &disabled},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := bootstrap.Config{Server: bootstrap.Server{
				Listeners:            []bootstrap.Listener{{Name: roleAPI, Address: ":1032", Role: bootstrap.RoleAPI}},
				AllowContextDateTime: tt.value,
			}}

			got, err := corehttp.SettingsFrom(&cfg, "v")
			require.NoError(t, err)
			assert.Equal(t, tt.want, got.AllowContextDateTime)
		})
	}
}
