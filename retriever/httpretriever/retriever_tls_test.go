package httpretriever_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io/fs"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/retriever"
	"github.com/blackbirdworks/semaphore/retriever/httpretriever"
)

const (
	tlsBody       = "flags over TLS"
	clientCertCN  = "semaphore-test-client"
	notBeforeYear = 2000
	notAfterYear  = 2100
)

var errUnsupportedTransportCalled = errors.New("the retriever refuses this transport: it is never called")

// certificate is a self-signed certificate and its key, written as PEM files. It is valid from the year 2000 to the
// year 2100, so the handshake does not depend on the date the tests run.
type certificate struct {
	tls      tls.Certificate
	x509     *x509.Certificate
	certFile string
	keyFile  string
}

// clientNames records the common names of the client certificates a server saw.
type clientNames struct {
	names []string
	mu    sync.Mutex
}

// unsupportedTransport is a RoundTripper that is not a [http.Transport].
type unsupportedTransport struct{}

func newCertificate(tb testing.TB, commonName string, usage x509.ExtKeyUsage) certificate {
	tb.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(tb, err)

	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: commonName},
		NotBefore:             time.Date(notBeforeYear, time.January, 1, 0, 0, 0, 0, time.UTC),
		NotAfter:              time.Date(notAfterYear, time.January, 1, 0, 0, 0, 0, time.UTC),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{usage},
		BasicConstraintsValid: true,
		IsCA:                  true,
		DNSNames:              []string{"localhost"},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
	}

	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(tb, err)

	parsed, err := x509.ParseCertificate(der)
	require.NoError(tb, err)

	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(tb, err)

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})

	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	require.NoError(tb, err)

	dir := tb.TempDir()
	certFile, keyFile := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	require.NoError(tb, os.WriteFile(certFile, certPEM, 0o600))
	require.NoError(tb, os.WriteFile(keyFile, keyPEM, 0o600))

	return certificate{tls: pair, x509: parsed, certFile: certFile, keyFile: keyFile}
}

func (c *clientNames) add(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.names = append(c.names, name)
}

func (c *clientNames) all() []string {
	c.mu.Lock()
	defer c.mu.Unlock()

	return append([]string(nil), c.names...)
}

// tlsServer answers every request with tlsBody over TLS. With a clientCA it demands a client certificate signed by it;
// the common names of the ones it saw are kept in the returned record.
func tlsServer(tb testing.TB, server, clientCA *certificate) (*httptest.Server, *clientNames) {
	tb.Helper()

	seen := &clientNames{}
	handler := http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		if req.TLS != nil && len(req.TLS.PeerCertificates) > 0 {
			seen.add(req.TLS.PeerCertificates[0].Subject.CommonName)
		}

		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = writer.Write([]byte(tlsBody))
	})

	srv := httptest.NewUnstartedServer(handler)
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{server.tls}, MinVersion: tls.VersionTLS12}

	if clientCA != nil {
		pool := x509.NewCertPool()
		pool.AddCert(clientCA.x509)

		srv.TLS.ClientAuth = tls.RequireAndVerifyClientCert
		srv.TLS.ClientCAs = pool
	}

	srv.StartTLS()
	tb.Cleanup(srv.Close)

	return srv, seen
}

func (unsupportedTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errUnsupportedTransportCalled
}

func TestRetriever_TLS(t *testing.T) {
	t.Parallel()

	serverCert := newCertificate(t, "localhost", x509.ExtKeyUsageServerAuth)
	clientCert := newCertificate(t, clientCertCN, x509.ExtKeyUsageClientAuth)
	otherCert := newCertificate(t, "other-ca", x509.ExtKeyUsageServerAuth)

	invalidFile := filepath.Join(t.TempDir(), "invalid.pem")
	require.NoError(t, os.WriteFile(invalidFile, []byte("invalid"), 0o600))

	tests := []struct {
		transport       http.RoundTripper
		wantInitIs      error
		name            string
		caFile          string
		certFile        string
		keyFile         string
		wantInitErr     string
		wantRetrieveErr string
		wantClientNames []string
		requireClient   bool
		noInit          bool
	}{
		{name: "a custom CA verifies the server", caFile: serverCert.certFile},
		{
			name: "a server the CA does not vouch for is refused", caFile: otherCert.certFile,
			wantRetrieveErr: "certificate signed by unknown authority",
		},
		{
			name: "a client certificate is sent", caFile: serverCert.certFile, certFile: clientCert.certFile,
			keyFile: clientCert.keyFile, requireClient: true, wantClientNames: []string{clientCertCN},
		},
		{
			name: "no client certificate when the server asks for one", caFile: serverCert.certFile,
			requireClient: true, wantRetrieveErr: "certificate required",
		},
		{name: "a *http.Transport base is cloned", caFile: serverCert.certFile, transport: &http.Transport{}},
		{
			name: "a base transport that is not a *http.Transport", caFile: serverCert.certFile,
			transport:   unsupportedTransport{},
			wantInitErr: "http default transport is httpretriever_test.unsupportedTransport, expected *http.Transport",
		},
		{
			name: "an invalid client key", caFile: serverCert.certFile, certFile: clientCert.certFile,
			keyFile:     invalidFile,
			wantInitErr: "loading the client key pair: tls: failed to find any PEM data in key input",
		},
		{
			name: "a missing CA file", caFile: filepath.Join(t.TempDir(), "missing-ca.crt"),
			wantInitIs: fs.ErrNotExist,
		},
		{name: "an invalid CA file", caFile: invalidFile, wantInitErr: "failed to parse CA certificate"},
		{
			name: "a client certificate and the system CAs", certFile: clientCert.certFile, keyFile: clientCert.keyFile,
			requireClient: true, wantRetrieveErr: "certificate signed by unknown authority",
		},
		{
			name: "a client certificate without its key, at Retrieve", caFile: serverCert.certFile,
			certFile: clientCert.certFile, noInit: true,
			wantRetrieveErr: "client certificate and client key must be provided together",
		},
		{
			name: "a client certificate without its key", caFile: serverCert.certFile, certFile: clientCert.certFile,
			wantInitErr: "client certificate and client key must be provided together",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var clientCA *certificate
			if tt.requireClient {
				clientCA = &clientCert
			}

			srv, seen := tlsServer(t, &serverCert, clientCA)
			r := httpretriever.Retriever{
				URL: srv.URL, CACertPath: tt.caFile, ClientCertPath: tt.certFile, ClientKeyPath: tt.keyFile,
			}

			if tt.transport != nil {
				r.SetBaseTransport(tt.transport)
			}

			assert.Equal(t, retriever.RetrieverNotReady, r.Status())

			var err error
			if !tt.noInit {
				err = r.Init(logctx.With(t.Context(), slog.New(slog.DiscardHandler)), nil)
			}

			switch {
			case tt.wantInitErr != "":
				require.EqualError(t, err, tt.wantInitErr)
				assert.Equal(t, retriever.RetrieverError, r.Status())

				return
			case tt.wantInitIs != nil:
				require.ErrorIs(t, err, tt.wantInitIs)
				assert.Equal(t, retriever.RetrieverError, r.Status())

				return
			}

			require.NoError(t, err)

			if !tt.noInit {
				assert.Equal(t, retriever.RetrieverReady, r.Status())
			}

			got, err := r.Retrieve(t.Context())
			if tt.wantRetrieveErr != "" {
				require.Error(t, err)
				assert.ErrorContains(t, err, tt.wantRetrieveErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tlsBody, string(got))
			assert.Equal(t, tt.wantClientNames, seen.all())

			require.NoError(t, r.Shutdown(t.Context()))
			assert.Equal(t, retriever.RetrieverNotReady, r.Status())
		})
	}
}
