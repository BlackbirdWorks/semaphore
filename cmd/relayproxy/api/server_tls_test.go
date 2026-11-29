package api_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"log/slog"
	"net/http"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/api"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service/stream"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/testhelpers"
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

			url := fmt.Sprintf("https://localhost:%d%s", target, healthPath)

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

			listener, port := testhelpers.ListenLocal(t)
			settings := api.Settings{Mode: api.ServerModeHTTP, Host: loopbackAddress, Port: port}
			opts := []api.Option{api.WithListener(listener)}

			if tt.monitoring {
				monitoringLn, monitoringPort := testhelpers.ListenLocal(t)
				settings.MonitoringPort = monitoringPort
				settings.MonitoringTLS = tlsSettings

				opts = append(opts, api.WithMonitoringListener(monitoringLn))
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

			opts = append(opts, api.WithExit(exit))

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
