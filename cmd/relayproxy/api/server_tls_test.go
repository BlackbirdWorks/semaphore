package api_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/api"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/model"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service/stream"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/tlscert"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/testhelpers"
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
			settings := api.Settings{Mode: api.ServerModeHTTP, Host: loopbackAddress, Port: port}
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

			wsSvc := stream.NewWebsocketService()
			defer wsSvc.Close()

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

			url := fmt.Sprintf("https://localhost:%d%s", target, probe)

			// the server is up when a client that it accepts gets through
			ready := &http.Client{Transport: &http.Transport{TLSClientConfig: tlstest.ClientConfig(pair)}}
			defer ready.CloseIdleConnections()

			require.Eventually(t, func() bool {
				req, reqErr := http.NewRequestWithContext(t.Context(), http.MethodGet, url, http.NoBody)
				if reqErr != nil {
					return false
				}

				resp, doErr := ready.Do(req)
				if doErr != nil {
					return false
				}

				_ = resp.Body.Close()

				return true
			}, 10*time.Second, 20*time.Millisecond)

			clientTLS := tlstest.ClientConfig(pair)
			clientTLS.MaxVersion = tt.clientMax
			client := &http.Client{Transport: &http.Transport{
				TLSClientConfig: clientTLS, Protocols: clientProtocols(tt.clientH2),
			}}

			defer client.CloseIdleConnections()

			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, http.NoBody)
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

	return b.buf.Write(p)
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
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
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
				TLS: &api.TLS{CertFile: certFile, KeyFile: keyFile, Now: now},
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
