package httpretriever_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/retriever/httpretriever"
)

const shutdownBound = 30 * time.Second

// Shutdown closes the idle connections of the transport that the retriever built for its own TLS settings: the server
// sees the connection closed, nothing waits for the idle timeout.
func TestRetriever_ShutdownClosesTheIdleConnectionsOfItsTLSTransport(t *testing.T) {
	t.Parallel()

	serverCert := newCertificate(t, "localhost", x509.ExtKeyUsageServerAuth)

	tests := []struct {
		base *http.Transport
		name string
	}{
		{name: "the stock transport as base"},
		{name: "a base transport that was set", base: &http.Transport{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			closed := make(chan struct{}, 8)

			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, err := w.Write([]byte(tlsBody))
				assert.NoError(t, err)
			}))
			srv.TLS = &tls.Config{Certificates: []tls.Certificate{serverCert.tls}, MinVersion: tls.VersionTLS12}
			srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
				if state == http.StateClosed {
					closed <- struct{}{}
				}
			}

			srv.StartTLS()
			t.Cleanup(srv.Close)

			r := httpretriever.Retriever{URL: srv.URL, CACertPath: serverCert.certFile}
			if tt.base != nil {
				r.SetBaseTransport(tt.base)
			}

			require.NoError(t, r.Init(logctx.With(t.Context(), slog.New(slog.DiscardHandler)), nil))

			_, err := r.Retrieve(t.Context())
			require.NoError(t, err)

			require.NoError(t, r.Shutdown(t.Context()))

			// the bound of a failing run only
			ctx, cancel := context.WithTimeout(t.Context(), shutdownBound)
			defer cancel()

			select {
			case <-closed:
			case <-ctx.Done():
				require.FailNow(t, "the idle connection was not closed by Shutdown")
			}
		})
	}
}
