package api_test

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/api"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/model"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/testhelpers"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
	"github.com/blackbirdworks/semaphore/testhelpers/tlstest"
)

// resolvedFromEnv is what the bootstrap gives the server for {fromEnv: NAME}.
func resolvedFromEnv(t *testing.T, value string) bootstrap.ResolvedSecret {
	t.Helper()

	var ref bootstrap.Secret
	require.NoError(t, yaml.Unmarshal([]byte("{fromEnv: K}"), &ref))

	resolved, err := ref.Resolve(bootstrap.LoadOptions{LookupEnv: func(string) (string, bool) { return value, true }})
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

			url := fmt.Sprintf("https://localhost:%d%s", port, v1FlagChange)

			get := func(config *tls.Config, h2 bool) (*http.Response, error) {
				client := &http.Client{
					Transport: &http.Transport{TLSClientConfig: config.Clone(), Protocols: clientProtocols(h2)},
				}
				t.Cleanup(client.CloseIdleConnections)

				req, reqErr := http.NewRequestWithContext(t.Context(), http.MethodGet, url, http.NoBody)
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
			require.NoError(t, json.NewDecoder(infoResp.Body).Decode(&body))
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
