package api_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/api/opentelemetry"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/internal/relay/tlscert"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/pkgs/secret"
	"github.com/blackbirdworks/semaphore/testhelpers"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
	"github.com/blackbirdworks/semaphore/testhelpers/tlstest"
)

func TestServerTLS(t *testing.T) {
	t.Parallel()

	pair := tlstest.NewPair(t, 41)

	tests := []struct {
		name             string
		wantErrText      string
		wantProtoMajor   int
		wantServedSerial int64
		serverMin        uint16
		clientMax        uint16
		clientH2         bool
		serverH2         bool
		onMonitoring     bool
	}{
		{
			name: "h2 listener, h2 client", serverH2: true, clientH2: true,
			wantProtoMajor: 2, wantServedSerial: 41,
		},
		{
			name: "h2 listener, HTTP/1.1 client", serverH2: true, clientH2: false,
			wantProtoMajor: 1, wantServedSerial: 41,
		},
		{
			name: "https listener without h2, client offers h2", clientH2: true,
			wantProtoMajor: 1, wantServedSerial: 41,
		},
		{
			name: "minimum version 1.3 refuses a TLS 1.2 client", serverH2: true, serverMin: tls.VersionTLS13,
			clientMax: tls.VersionTLS12, clientH2: true, wantErrText: "protocol version",
		},
		{
			name: "default minimum accepts TLS 1.2", serverH2: true, clientMax: tls.VersionTLS12,
			clientH2: true, wantProtoMajor: 2, wantServedSerial: 41,
		},
		{
			name: "monitoring listener with h2", serverH2: true, onMonitoring: true, clientH2: true,
			wantProtoMajor: 2, wantServedSerial: 41,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			certFile, keyFile := pair.WriteFiles(t, t.TempDir())
			tlsSettings := &api.TLS{CertFile: certFile, KeyFile: keyFile, MinVersion: tt.serverMin, HTTP2: tt.serverH2}

			listener, port := testhelpers.ListenLocal(t)
			settings := api.Settings{
				Mode:                     api.ServerModeHTTP,
				Host:                     loopbackAddress,
				Port:                     port,
				Version:                  "",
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
				MonitoringPort:           0,
				EnableH2C:                false,
				Debug:                    false,
				Swagger:                  false,
				Pprof:                    false,
				ExposeLegacyMetrics:      false,
				DisableVersionHeader:     false,
				DisableSemaphoreMetadata: false,
			}
			opts := []api.Option{api.WithListener(listener)}
			target := port

			if tt.onMonitoring {
				monitoringLn, monitoringPort := testhelpers.ListenLocal(t)
				settings.MonitoringPort = monitoringPort
				settings.MonitoringTLS = tlsSettings

				opts = append(opts, api.WithMonitoringListener(monitoringLn))
				target = monitoringPort
			} else {
				settings.TLS = tlsSettings
			}

			log := newTestLogger(t)
			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			wsSvc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))
			defer func() { _ = wsSvc.Close(context.Background()) }()

			conf := &testConf{
				settings: settings,
				flags:    newDefaultFlags(t, []notifier.Notifier{metric.NewPrometheusNotifier(metrics)}),
			}
			services := &service.Services{WebsocketService: wsSvc, Metrics: metrics}
			srv := newTestServer(t, conf, services, log.Slog, opts...)

			go func() { srv.StartWithContext(context.Background()) }()

			defer srv.Stop(context.Background())

			// the main listener answers 200 to a flag change poll, the ops listener to the health endpoint
			probe := v1FlagChange
			if tt.onMonitoring {
				probe = healthPath
			}

			address := fmt.Sprintf("https://localhost:%d%s", target, probe)

			// the listener is bound before the server starts: a client that connects first waits in its backlog, so no
			// poll for readiness is needed
			clientTLS := tlstest.ClientConfig(pair)
			clientTLS.MaxVersion = tt.clientMax
			client := &http.Client{Transport: &http.Transport{
				TLSClientConfig: clientTLS, Protocols: clientProtocols(tt.clientH2),
			}}

			defer client.CloseIdleConnections()

			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, address, http.NoBody)
			require.NoError(t, err)

			resp, err := client.Do(req)
			if tt.wantErrText != "" {
				require.ErrorContains(t, err, tt.wantErrText)

				return
			}

			require.NoError(t, err)

			defer func() { _ = resp.Body.Close() }()

			assert.Equal(t, http.StatusOK, resp.StatusCode)
			assert.Equal(t, tt.wantProtoMajor, resp.ProtoMajor)
			assert.Equal(t, tt.wantServedSerial, resp.TLS.PeerCertificates[0].SerialNumber.Int64())
		})
	}
}

// clientProtocols is HTTP/1.1, plus HTTP/2 when h2 is set (the client then picks h2 when the server offers it).
func clientProtocols(h2 bool) *http.Protocols {
	var protocols http.Protocols

	protocols.SetHTTP1(true)
	protocols.SetHTTP2(h2)

	return &protocols
}

// unusedPort is a port that the start failure tests configure but never bind.
const unusedPort = 18443

var errBind = errors.New("the test does not bind")

func TestServerTLS_startFails(t *testing.T) {
	t.Parallel()

	pair := tlstest.NewPair(t, 51)
	other := tlstest.NewPair(t, 52)

	tests := []struct {
		name       string
		certPEM    []byte
		keyPEM     []byte
		monitoring bool
	}{
		{name: "api, cert is not PEM", certPEM: []byte("nope"), keyPEM: pair.KeyPEM},
		{name: "api, key of another cert", certPEM: pair.CertPEM, keyPEM: other.KeyPEM},
		{name: "ops, key of another cert", certPEM: pair.CertPEM, keyPEM: other.KeyPEM, monitoring: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			bad := tlstest.Pair{CertPEM: tt.certPEM, KeyPEM: tt.keyPEM}
			certFile, keyFile := bad.WriteFiles(t, dir)
			tlsSettings := &api.TLS{CertFile: certFile, KeyFile: keyFile, HTTP2: true}

			// no listener is given: a bind goes through the listen function, which counts it
			var binds atomic.Int64

			listen := func(context.Context, string, string) (net.Listener, error) {
				binds.Add(1)

				return nil, errBind
			}

			settings := api.Settings{
				Mode: api.ServerModeHTTP, Host: loopbackAddress, Port: unusedPort, MonitoringPort: unusedPort + 1,
				Version:                  "",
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
				EnableH2C:                false,
				Debug:                    false,
				Swagger:                  false,
				Pprof:                    false,
				ExposeLegacyMetrics:      false,
				DisableVersionHeader:     false,
				DisableSemaphoreMetadata: false,
			}

			if tt.monitoring {
				settings.MonitoringTLS = tlsSettings
			} else {
				settings.TLS = tlsSettings
			}

			var logs syncBuffer

			exited := make(chan struct{})

			var once sync.Once

			exit := func() {
				once.Do(func() { close(exited) })
				runtime.Goexit()
			}

			opts := []api.Option{api.WithListenFunc(listen), api.WithExit(exit)}

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			conf := &testConf{settings: settings, flags: newDefaultFlags(t, nil)}
			srv := newTestServer(t, conf, &service.Services{Metrics: metrics},
				slog.New(slog.NewTextHandler(&logs, nil)), opts...)

			go func() { srv.StartWithContext(context.Background()) }()

			t.Cleanup(func() { srv.Stop(context.Background()) })

			select {
			case <-exited:
			case <-t.Context().Done():
				require.Fail(t, "the server did not exit")
			}

			assert.Contains(t, logs.String(), "not a valid pair")
			assert.Zero(t, binds.Load(), "a listener was bound before the certificates were checked")
			assert.NotContains(t, logs.String(), "PRIVATE KEY")
		})
	}
}

// syncBuffer is a log destination that the server goroutine and the test can use together.
type syncBuffer struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	got, err := b.buf.Write(p)
	if err != nil {
		return got, fmt.Errorf("write: %w", err)
	}

	return got, nil
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.String()
}

// reportedFingerprint is the fingerprint of the api listener in /info of the ops listener at opsURL.
func reportedFingerprint(t *testing.T, opsURL string) string {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, opsURL+info, http.NoBody)
	require.NoError(t, err)

	resp, err := testclient.New(t).Do(req)
	require.NoError(t, err)

	defer func() { _ = resp.Body.Close() }()

	var body model.InfoResponse
	require.NoError(t, jsonv2.UnmarshalRead(resp.Body, &body, jsonkit.Lenient()))
	require.Len(t, body.Listeners, 1)

	return body.Listeners[0].Fingerprint
}

func TestServerTLS_reloadReport(t *testing.T) {
	t.Parallel()

	first := tlstest.NewPair(t, 61)
	second := tlstest.NewPair(t, 62)
	garbage := tlstest.Pair{CertPEM: []byte("broken"), KeyPEM: []byte("broken")}

	tests := []struct {
		name         string
		wantLog      string
		wantAbsent   string
		replacement  tlstest.Pair
		wantPair     tlstest.Pair
		wantFailures float64
		wantSerial   int64
	}{
		{
			name:         "a new pair is logged",
			replacement:  second,
			wantLog:      "tls certificate reloaded",
			wantAbsent:   "reload failed",
			wantFailures: 0,
			wantSerial:   62,
			wantPair:     second,
		},
		{
			name: "a broken pair is logged and counted", replacement: garbage,
			wantLog: "tls certificate reload failed, keeping the last good one", wantAbsent: "tls certificate reloaded",
			wantFailures: 1, wantSerial: 61, wantPair: first,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			certFile, keyFile := first.WriteFiles(t, t.TempDir())

			// the interval is over when the clock has moved by more than tlscert.DefaultInterval
			var offset atomic.Int64

			now := func() time.Time { return clocktest.Instant().Add(time.Duration(offset.Load())) }

			listener, port := testhelpers.ListenLocal(t)
			settings := api.Settings{
				Mode: api.ServerModeHTTP, Host: loopbackAddress, Port: port,
				TLS:                      &api.TLS{CertFile: certFile, KeyFile: keyFile, Now: now},
				Version:                  "",
				MonitoringHost:           nil,
				UnixSocketMode:           nil,
				UnixSocketPath:           "",
				WebsocketAllowedOrigins:  nil,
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
				MonitoringPort:           0,
				EnableH2C:                false,
				Debug:                    false,
				Swagger:                  false,
				Pprof:                    false,
				ExposeLegacyMetrics:      false,
				DisableVersionHeader:     false,
				DisableSemaphoreMetadata: false,
			}

			var logs syncBuffer

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			conf := &testConf{settings: settings, flags: newDefaultFlags(t, nil)}
			opsOption, opsURL := withOps(t, conf)
			srv := newTestServer(t, conf, &service.Services{Metrics: metrics},
				slog.New(slog.NewTextHandler(&logs, nil)), api.WithListener(listener), opsOption)

			go func() { srv.StartWithContext(context.Background()) }()

			t.Cleanup(func() { srv.Stop(context.Background()) })

			serial := func() int64 {
				dialer := &tls.Dialer{Config: tlstest.ClientConfig(first, second)}

				address := net.JoinHostPort(loopbackAddress, strconv.Itoa(port))

				conn, dialErr := dialer.DialContext(t.Context(), "tcp", address)
				require.NoError(t, dialErr)

				defer func() { _ = conn.Close() }()

				tlsConn, ok := conn.(*tls.Conn)
				require.True(t, ok)

				return tlsConn.ConnectionState().PeerCertificates[0].SerialNumber.Int64()
			}

			require.Equal(t, int64(61), serial())

			tt.replacement.WriteFiles(t, filepath.Dir(certFile))
			offset.Store(int64(tlscert.DefaultInterval))

			assert.Equal(t, tt.wantSerial, serial())

			// /info names the pair in use now, and keeps the last good one when the reload failed
			sum := sha256.Sum256(tt.wantPair.Cert.Raw)

			assert.Equal(t, hex.EncodeToString(sum[:]), reportedFingerprint(t, opsURL))
			assert.Contains(t, logs.String(), tt.wantLog)
			assert.NotContains(t, logs.String(), tt.wantAbsent)

			families, err := metrics.Registry.Gather()
			require.NoError(t, err)

			got := 0.0

			for _, family := range families {
				if family.GetName() == "semaphore_tls_certificate_reload_failures_total" {
					got = family.GetMetric()[0].GetCounter().GetValue()
				}
			}

			assert.InDelta(t, tt.wantFailures, got, 0)
		})
	}
}

// resolvedFromEnv is what the bootstrap gives the server for {fromEnv: NAME}.
func resolvedFromEnv(t *testing.T, value string) secret.Secret {
	t.Helper()

	var ref bootstrap.Secret
	require.NoError(t, yaml.Unmarshal([]byte("{fromEnv: K}"), &ref))

	resolved, err := ref.Resolve(bootstrap.LoadOptions{
		LookupEnv:          func(string) (string, bool) { return value, true },
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	})
	require.NoError(t, err)

	return resolved
}

// peerCertificate is the certificate a server presents, read from the error of a client that trusts nothing: a
// verifying client never has to skip the verification to learn what to pin.
func peerCertificate(t *testing.T, port int) *x509.Certificate {
	t.Helper()

	client := &http.Client{Transport: &http.Transport{
		TLSClientConfig: &tls.Config{Time: clocktest.Instant, MinVersion: tls.VersionTLS12},
	}}
	defer client.CloseIdleConnections()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet,
		"https://"+net.JoinHostPort("localhost", strconv.Itoa(port))+healthPath, http.NoBody)
	require.NoError(t, err)

	resp, err := client.Do(req)
	if err == nil {
		_ = resp.Body.Close()
	}

	var verifyErr *tls.CertificateVerificationError
	require.ErrorAs(t, err, &verifyErr)
	require.NotEmpty(t, verifyErr.UnverifiedCertificates)

	return verifyErr.UnverifiedCertificates[0]
}

func TestServerTLS_sources(t *testing.T) {
	t.Parallel()

	pair := tlstest.NewPair(t, 71)

	tests := []struct {
		tls           func(t *testing.T, dir string) *api.TLS
		name          string
		wantSource    string
		wantLog       string
		wantNoLog     string
		wantPublicPEM bool
	}{
		{
			name: "no certificate: self-signed",
			tls: func(*testing.T, string) *api.TLS {
				return &api.TLS{HTTP2: true, BindHost: loopbackAddress, Hosts: []string{"relay.internal"}}
			},
			wantSource: "selfSigned", wantPublicPEM: true,
			wantLog: "listener serves a generated self-signed tls certificate",
		},
		{
			name: "cert and key from the environment",
			tls: func(t *testing.T, _ string) *api.TLS {
				t.Helper()

				return &api.TLS{
					HTTP2:   true,
					CertPEM: string(pair.CertPEM),
					KeyPEM:  resolvedFromEnv(t, string(pair.KeyPEM)),
				}
			},
			wantSource: "env", wantNoLog: "self-signed",
		},
		{
			name: "files",
			tls: func(t *testing.T, dir string) *api.TLS {
				t.Helper()

				certFile, keyFile := pair.WriteFiles(t, dir)

				return &api.TLS{HTTP2: true, CertFile: certFile, KeyFile: keyFile}
			},
			wantSource: "files", wantNoLog: "self-signed",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			listener, port := testhelpers.ListenLocal(t)
			settings := api.Settings{
				Mode: api.ServerModeHTTP, Host: loopbackAddress, Port: port, TLS: tt.tls(t, t.TempDir()),
				Version:                  "",
				MonitoringHost:           nil,
				UnixSocketMode:           nil,
				UnixSocketPath:           "",
				WebsocketAllowedOrigins:  nil,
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
				MonitoringPort:           0,
				EnableH2C:                false,
				Debug:                    false,
				Swagger:                  false,
				Pprof:                    false,
				ExposeLegacyMetrics:      false,
				DisableVersionHeader:     false,
				DisableSemaphoreMetadata: false,
			}

			var logs syncBuffer

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			conf := &testConf{settings: settings, flags: newDefaultFlags(t, nil)}
			opsOption, opsURL := withOps(t, conf)
			srv := newTestServer(t, conf, &service.Services{Metrics: metrics, MonitoringService: okMonitoring{}},
				slog.New(slog.NewTextHandler(&logs, nil)), api.WithListener(listener), opsOption)

			go func() { srv.StartWithContext(context.Background()) }()

			t.Cleanup(func() { srv.Stop(context.Background()) })

			served := peerCertificate(t, port)
			sum := sha256.Sum256(served.Raw)
			wantFingerprint := hex.EncodeToString(sum[:])

			pinned := &tls.Config{
				RootCAs:    x509.NewCertPool(),
				ServerName: "localhost",
				Time:       clocktest.Instant,
				MinVersion: tls.VersionTLS12,
			}
			pinned.RootCAs.AddCert(served)

			address := fmt.Sprintf("https://localhost:%d%s", port, v1FlagChange)

			get := func(config *tls.Config, h2 bool) (*http.Response, error) {
				client := &http.Client{
					Transport: &http.Transport{TLSClientConfig: config.Clone(), Protocols: clientProtocols(h2)},
				}
				t.Cleanup(client.CloseIdleConnections)

				req, reqErr := http.NewRequestWithContext(t.Context(), http.MethodGet, address, http.NoBody)
				require.NoError(t, reqErr)

				return client.Do(req)
			}

			// a client that does not pin the certificate refuses it
			refused, err := get(&tls.Config{Time: clocktest.Instant, MinVersion: tls.VersionTLS12}, true)
			if err == nil {
				_ = refused.Body.Close()
			}

			require.ErrorContains(t, err, "unknown authority")

			// a client that pins it gets HTTP/2, or HTTP/1.1 when it asks for that, on the same listener
			resp, err := get(pinned, true)
			require.NoError(t, err)

			defer func() { _ = resp.Body.Close() }()

			assert.Equal(t, 2, resp.ProtoMajor)

			resp1, err := get(pinned, false)
			require.NoError(t, err)

			defer func() { _ = resp1.Body.Close() }()

			assert.Equal(t, 1, resp1.ProtoMajor)

			// /info of the ops listener says what the listener serves, without a key
			waitForServer(t, opsURL)

			infoReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, opsURL+info, http.NoBody)
			require.NoError(t, err)

			infoResp, err := testclient.New(t).Do(infoReq)
			require.NoError(t, err)

			defer func() { _ = infoResp.Body.Close() }()

			var body model.InfoResponse
			require.NoError(t, jsonv2.UnmarshalRead(infoResp.Body, &body, jsonkit.Lenient()))
			require.Len(t, body.Listeners, 1)

			got := body.Listeners[0]
			assert.Equal(t, "api", got.Name)
			assert.Equal(t, tt.wantSource, got.Source)
			assert.Equal(t, wantFingerprint, got.Fingerprint)
			assert.Equal(t, served.NotAfter.Unix(), got.NotAfter.Unix())
			assert.Equal(t, served.NotBefore.Unix(), got.NotBefore.Unix())
			assert.Contains(t, got.Names, "localhost")
			assert.Equal(t, tt.wantPublicPEM, got.Certificate != "")
			assert.NotContains(t, got.Certificate, "PRIVATE")

			if tt.wantPublicPEM {
				assert.Contains(t, got.Names, "relay.internal")
				assert.Contains(t, got.Names, loopbackAddress)
			}

			// the log and the metric
			if tt.wantLog != "" {
				assert.Contains(t, logs.String(), tt.wantLog)
				assert.Contains(t, logs.String(), wantFingerprint)
			}

			if tt.wantNoLog != "" {
				assert.NotContains(t, logs.String(), tt.wantNoLog)
			}

			assert.NotContains(t, logs.String(), "PRIVATE")

			families, err := metrics.Registry.Gather()
			require.NoError(t, err)

			wantExpiry := float64(served.NotAfter.Unix())
			gotExpiry := -1.0

			for _, family := range families {
				if family.GetName() == "semaphore_tls_certificate_expiry_timestamp_seconds" {
					gotExpiry = family.GetMetric()[0].GetGauge().GetValue()
				}
			}

			assert.InDelta(t, wantExpiry, gotExpiry, 0)
		})
	}
}

const (
	localhostURLFormat = "http://127.0.0.1:%d"
)

func TestServerEnableH2C(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		wantProtoMaj int
		enableH2C    bool
		clientH2C    bool
		wantErr      bool
	}{
		{name: "default server, HTTP/1.1 client", enableH2C: false, clientH2C: false, wantProtoMaj: 1},
		{name: "h2c server, HTTP/1.1 client still works", enableH2C: true, clientH2C: false, wantProtoMaj: 1},
		{name: "h2c server, h2c client", enableH2C: true, clientH2C: true, wantProtoMaj: 2},
		{name: "default server refuses a prior-knowledge h2c client", enableH2C: false, clientH2C: true, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			listener, port := testhelpers.ListenLocal(t)
			conf := &testConf{
				settings: api.Settings{
					Mode:                     api.ServerModeHTTP,
					Host:                     loopbackAddress,
					Port:                     port,
					EnableH2C:                tt.enableH2C,
					Version:                  "",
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
					MonitoringPort:           0,
					Debug:                    false,
					Swagger:                  false,
					Pprof:                    false,
					ExposeLegacyMetrics:      false,
					DisableVersionHeader:     false,
					DisableSemaphoreMetadata: false,
				},
			}
			log := newTestLogger(t)
			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			wsSvc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))
			defer func() { _ = wsSvc.Close(context.Background()) }()

			flagsetMgr := newDefaultFlags(t, []notifier.Notifier{metric.NewPrometheusNotifier(metrics)})
			conf.flags = flagsetMgr

			srv := newTestServer(t, conf, &service.Services{
				WebsocketService: wsSvc,
				Metrics:          metrics,
			}, log.Slog, api.WithListener(listener))
			go func() { srv.StartWithContext(context.Background()) }()

			defer srv.Stop(context.Background())

			baseURL := fmt.Sprintf(localhostURLFormat, port)
			waitForServer(t, baseURL)

			var protos http.Protocols
			if tt.clientH2C {
				protos.SetUnencryptedHTTP2(true)
			} else {
				protos.SetHTTP1(true)
			}

			client := &http.Client{Transport: &http.Transport{Protocols: &protos}}
			defer client.CloseIdleConnections()

			req, err := http.NewRequestWithContext(
				context.Background(),
				http.MethodGet,
				baseURL+v1FlagChange,
				http.NoBody,
			)
			require.NoError(t, err)

			resp, err := client.Do(req)
			if tt.wantErr {
				if err == nil {
					_ = resp.Body.Close()
				}

				assert.Error(t, err)

				return
			}

			require.NoError(t, err)

			defer func() { _ = resp.Body.Close() }()

			assert.Equal(t, http.StatusOK, resp.StatusCode)
			assert.Equal(t, tt.wantProtoMaj, resp.ProtoMajor)
		})
	}
}

// TestServer_AuthenticationObservesKeyReload checks that the keys of the configuration that a reload replaces in
// place are the ones the authentication middleware of a running server uses: the server holds a copy of the
// settings, not of the keys. The requests are well formed: an accepted key gets the success of the endpoint, a
// refused one the 401 of the authentication, so a request that fails for another reason can not pass for a success.
func TestServer_AuthenticationObservesKeyReload(t *testing.T) {
	t.Parallel()

	const (
		evaluatePath = "/ofrep/v1/evaluate/flags/test-flag"
		evaluateBody = `{"context":{"targetingKey":"user-1"}}`
		validatePath = "/admin/v1/flags/validate"
		oldUser      = "old-user"
		newUser      = "new-user"
		oldAdmin     = "old-admin"
		newAdmin     = "new-admin"
		validateBody = `{"my-flag":{"variations":{"a":true,"b":false},"defaultRule":{"variation":"a"}}}`
	)

	conf := &testConf{
		live: relaymock.NewLiveKeys(relaymock.Keys{Evaluation: []string{oldUser}, Admin: []string{oldAdmin}}),
	}

	log := newTestLogger(t)

	manager := newDefaultFlags(t, nil)
	conf.flags = manager
	t.Cleanup(manager.Close)

	conf.settings.MonitoringPort = 1
	srv := newTestServer(t, conf, &service.Services{Metrics: &metric.Metrics{}}, log.Slog)

	// status is the status of the request that the endpoint of the path gets with the key.
	status := func(path, key string) int {
		body := evaluateBody
		if path == validatePath {
			body = validateBody
		}

		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(body))
		req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

		if key != "" {
			req.Header.Set(helper.XAPIKeyHeader, key)
		}

		rec := httptest.NewRecorder()
		// the admin API is served by the ops listener, the evaluation by the main one
		handler := srv.Handler()
		if path == validatePath {
			handler = srv.OpsHandler()
		}

		handler.ServeHTTP(rec, req)

		return rec.Code
	}

	type request struct {
		name       string
		path       string
		key        string
		wantStatus int
	}

	check := func(t *testing.T, phase string, requests []request) {
		t.Helper()

		for _, r := range requests {
			assert.Equal(t, r.wantStatus, status(r.path, r.key), "%s: %s", phase, r.name)
		}
	}

	check(t, "before the reload", []request{
		{"no evaluation key", evaluatePath, "", http.StatusUnauthorized},
		{"evaluation key", evaluatePath, oldUser, http.StatusOK},
		{"unknown evaluation key", evaluatePath, newUser, http.StatusUnauthorized},
		{"admin key", validatePath, oldAdmin, http.StatusOK},
		{"unknown admin key", validatePath, newAdmin, http.StatusUnauthorized},
	})

	// the reload replaces the keys of the configuration in place.
	conf.live.Replace(relaymock.Keys{Evaluation: []string{newUser}, Admin: []string{newAdmin}})

	check(t, "after the rotation", []request{
		{"old evaluation key", evaluatePath, oldUser, http.StatusUnauthorized},
		{"new evaluation key", evaluatePath, newUser, http.StatusOK},
		{"old admin key", validatePath, oldAdmin, http.StatusUnauthorized},
		{"new admin key", validatePath, newAdmin, http.StatusOK},
	})

	// a reload that leaves no evaluation key switches the authentication of the evaluation endpoints off, the admin
	// endpoints always need their key.
	conf.live.Replace(relaymock.Keys{Admin: []string{newAdmin}})

	check(t, "after the evaluation keys were removed", []request{
		{"no key on an evaluation endpoint", evaluatePath, "", http.StatusOK},
		{"no key on an admin endpoint", validatePath, "", http.StatusUnauthorized},
		{"admin key", validatePath, newAdmin, http.StatusOK},
	})
}

// flagSetKey is the key of the flag set of the tests.
const flagSetKey = "flagset-key"

// sendWithKey sends the request with the key in the header, or in the target when the endpoint reads it from the
// query, and returns the status and the body.
func sendWithKey(t *testing.T, method, target, body, key string, keyInQuery bool) (int, string) {
	t.Helper()

	if keyInQuery {
		target += apiKeyQuery() + url.QueryEscape(key)
	}

	req, requestWithContextErr := http.NewRequestWithContext(t.Context(), method, target, strings.NewReader(body))
	require.NoError(t, requestWithContextErr)
	req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

	if !keyInQuery {
		req.Header.Set(helper.XAPIKeyHeader, key)
	}

	resp, requestWithContextErr := testclient.New(t).Do(req)
	require.NoError(t, requestWithContextErr)

	defer func() { _ = resp.Body.Close() }()

	raw, requestWithContextErr := io.ReadAll(resp.Body)
	require.NoError(t, requestWithContextErr)

	return resp.StatusCode, string(raw)
}

// TestFlagsetMode_EvaluationKeysOutsideFlagsets checks that, in flag set mode, a key that is not
// linked to a flag set is rejected by the authentication of every evaluation endpoint, instead of
// being accepted and failing later on the flag set lookup.
func TestFlagsetMode_EvaluationKeysOutsideFlagsets(t *testing.T) {
	t.Parallel()

	listener, port := testhelpers.ListenLocal(t)
	// in flag set mode only the keys of the flag sets evaluate: authorized-evaluation-key sits in the legacy list only
	proxyConf := &testConf{
		settings: api.Settings{
			Mode:                     api.ServerModeHTTP,
			Port:                     port,
			Version:                  "",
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
			MonitoringPort:           0,
			EnableH2C:                false,
			Debug:                    false,
			Swagger:                  false,
			Pprof:                    false,
			ExposeLegacyMetrics:      false,
			DisableVersionHeader:     false,
			DisableSemaphoreMetadata: false,
		},
		keys: relaymock.Keys{Evaluation: []string{"authorized-evaluation-key"}, Admin: []string{adminKey}},
	}

	opsOption, opsURL := withOps(t, proxyConf)
	log := newTestLogger(t)

	wsService := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

	t.Cleanup(func() { _ = wsService.Close(context.Background()) })

	sseService := stream.NewSSEBroker()

	t.Cleanup(func() { _ = sseService.Close(context.Background()) })
	proxyConf.flags = relaymock.NewNamed(t, relaymock.Named{
		Name: "tenant", APIKeys: []string{flagSetKey}, Config: relaymock.FileConfig(fixtures.FlagConfigYAMLParentPath),
	}).WithAdminKeys(adminKey)

	srv := newTestServer(t, proxyConf, &service.Services{
		WebsocketService: wsService,
		SSEService:       sseService,
		Metrics:          &metric.Metrics{},
	}, log.Slog, api.WithListener(listener), opsOption)
	go srv.StartWithContext(context.Background())

	t.Cleanup(func() { srv.Stop(context.Background()) })

	baseURL := fmt.Sprintf(httpLocalhostD, port)
	waitForServer(t, baseURL)
	waitForServer(t, opsURL)

	const evalBody = contextTargetingKeyUserOne

	endpoints := []struct {
		name   string
		method string
		path   string
		body   string
		// ops is set for the endpoints that the ops listener serves.
		ops bool
		// keyInQuery is true for the streaming endpoints, which read the key from the apiKey query param.
		keyInQuery bool
	}{
		{
			name: "ofrep single", method: http.MethodPost, path: ofrepEvaluateTestFlag, body: evalBody,
		},
		{
			name: "ofrep bulk", method: http.MethodPost, path: fixtures.OFREPEvaluateFlagsPath, body: evalBody,
		},
		{
			name: "eval", method: http.MethodPost, path: v1FeatureTest,
			body: `{"evaluationContext":{"key":"user-1"},"defaultValue":false}`,
		},
		{
			name: "allflags", method: http.MethodPost, path: v1Allflags,
			body: `{"evaluationContext":{"key":"user-1"}}`,
		},
		{name: "flag configuration", method: http.MethodPost, path: v1FlagConfiguration, body: `{}`},
		{name: "flag change", method: http.MethodGet, path: v1FlagChange},
		{name: "data collector", method: http.MethodPost, path: v1DataCollector, body: emptyEventsBody},
		{name: "manifest", method: http.MethodGet, path: openfeatureV0Manifest, ops: true},
		{name: "websocket", method: http.MethodGet, path: streamV1Ws, keyInQuery: true},
		{name: "sse", method: http.MethodGet, path: streamV1Sse, keyInQuery: true},
	}
	keys := []struct {
		name string
		key  string
		want int
		// skipStreams is true when the key is accepted: a stream would then stay open.
		skipStreams bool
	}{
		{name: "flag set", key: flagSetKey, want: http.StatusOK, skipStreams: true},
		// An admin key is no key of a client route: it gets the answer of an unknown key (checked byte for byte below).
		{name: fixtures.UserAdmin, key: adminKey, want: http.StatusUnauthorized},
		{name: "authorizedKeys.evaluation", key: "authorized-evaluation-key", want: http.StatusUnauthorized},
		{name: "unknown", key: "unknown-key", want: http.StatusUnauthorized},
		// every flag set has keys, so there is no public flag set a caller without a key could use
		{name: "no", key: "", want: http.StatusUnauthorized},
	}

	var answers sync.Map

	// the main port does not tell a right admin key from a wrong one: the answers are the same bytes (compared once
	// every parallel subtest is done)
	t.Cleanup(func() {
		for _, endpoint := range endpoints {
			if endpoint.ops {
				continue
			}

			admin, _ := answers.Load(endpoint.name + "/" + fixtures.UserAdmin)
			unknown, _ := answers.Load(endpoint.name + "/unknown")

			assert.Equal(t, unknown, admin, "%s: an admin key is answered as an unknown key", endpoint.name)
		}
	})

	for _, endpoint := range endpoints {
		for _, keyCase := range keys {
			t.Run(endpoint.name+" with "+keyCase.name+" key", func(t *testing.T) {
				t.Parallel()

				if endpoint.keyInQuery && keyCase.skipStreams {
					t.Skip("a stream stays open when the key is accepted")
				}

				origin := baseURL
				if endpoint.ops {
					origin = opsURL
				}

				status, body := sendWithKey(
					t, endpoint.method, origin+endpoint.path, endpoint.body, keyCase.key, endpoint.keyInQuery,
				)

				assert.Equal(t, keyCase.want, status, body)
				answers.Store(endpoint.name+"/"+keyCase.name, body)
			})
		}
	}
}
