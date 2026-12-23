package semaphore_test

import (
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	appOrigin     = "https://app.example"
	appOriginPort = "https://app.example:8443"
	schemeHTTPS   = "https"
	schemeHTTP    = "http"
)

// serveWS serves the handler with the options and returns its host and the ws url of the stream.
func serveWS(t *testing.T, opts ...semaphore.WSOption) (string, string) {
	t.Helper()

	svc := stream.NewWebsocketBroker()

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = svc.Close(t.Context()) })

	ctrl := semaphore.NewWsFlagChange(svc, newDefaultFlagsetMgr(), opts...)
	mux := http.NewServeMux()
	mux.Handle(getWsV1Route, helper.Handle(ctrl.Handler, false))

	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	// the host of the origin of the relay, and the url of the stream
	return strings.TrimPrefix(srv.URL, fixtures.KindHTTP+"://"),
		"ws" + strings.TrimPrefix(srv.URL, fixtures.KindHTTP) + fixtures.WebsocketFlagChangePath
}

func TestWSFlagChange_Handler_origin(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		origin     string // "same" is the origin of the server
		opts       []semaphore.WSOption
		wantStatus int
	}{
		{name: "no Origin header (not a browser)", wantStatus: http.StatusSwitchingProtocols},
		{name: "the origin of the relay itself", origin: "same", wantStatus: http.StatusSwitchingProtocols},
		{
			name:       "another origin is refused by default",
			origin:     "https://evil.example",
			wantStatus: http.StatusForbidden,
		},
		{
			name: "an allowed origin", origin: appOrigin,
			opts:       []semaphore.WSOption{semaphore.WithAllowedOrigins([]string{appOrigin})},
			wantStatus: http.StatusSwitchingProtocols,
		},
		{
			name: "the allowlist is compared without case", origin: "https://APP.example",
			opts:       []semaphore.WSOption{semaphore.WithAllowedOrigins([]string{appOrigin})},
			wantStatus: http.StatusSwitchingProtocols,
		},
		{
			name: "an origin that is not in the allowlist", origin: "https://evil.example",
			opts:       []semaphore.WSOption{semaphore.WithAllowedOrigins([]string{appOrigin})},
			wantStatus: http.StatusForbidden,
		},
		{
			name: "an entry with the default port matches the origin a browser sends", origin: appOrigin,
			opts:       []semaphore.WSOption{semaphore.WithAllowedOrigins([]string{"https://App.example:443"})},
			wantStatus: http.StatusSwitchingProtocols,
		},
		{
			name:       "an http entry with the default port matches what a browser sends",
			origin:     "http://app.example",
			opts:       []semaphore.WSOption{semaphore.WithAllowedOrigins([]string{"http://app.example:80"})},
			wantStatus: http.StatusSwitchingProtocols,
		},
		{
			name: "an entry with another port matches that port", origin: appOriginPort,
			opts:       []semaphore.WSOption{semaphore.WithAllowedOrigins([]string{appOriginPort})},
			wantStatus: http.StatusSwitchingProtocols,
		},
		{
			name: "an entry with another port does not match the default port", origin: appOrigin,
			opts:       []semaphore.WSOption{semaphore.WithAllowedOrigins([]string{appOriginPort})},
			wantStatus: http.StatusForbidden,
		},
		{
			name: "an entry without a port does not match another port", origin: appOriginPort,
			opts:       []semaphore.WSOption{semaphore.WithAllowedOrigins([]string{appOrigin})},
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "an origin with the default port (not a browser) matches the entry without it",
			origin:     "https://app.example:443",
			opts:       []semaphore.WSOption{semaphore.WithAllowedOrigins([]string{appOrigin})},
			wantStatus: http.StatusSwitchingProtocols,
		},
		{
			name: "a star allows every origin", origin: "https://anything.example",
			opts:       []semaphore.WSOption{semaphore.WithAllowedOrigins([]string{"*"})},
			wantStatus: http.StatusSwitchingProtocols,
		},
		{name: "an Origin that is not a URL is refused", origin: "://", wantStatus: http.StatusForbidden},
		{name: "null origin is refused", origin: "nu" + "ll", wantStatus: http.StatusForbidden},
		{name: "ws scheme origin is refused", origin: "ws://app.example", wantStatus: http.StatusForbidden},
		{
			name: "origin with userinfo is refused against allowlist", origin: "https://user@app.example",
			opts:       []semaphore.WSOption{semaphore.WithAllowedOrigins([]string{appOrigin})},
			wantStatus: http.StatusForbidden,
		},
		{
			name: "origin with path is refused against allowlist", origin: "https://app.example/path",
			opts:       []semaphore.WSOption{semaphore.WithAllowedOrigins([]string{appOrigin})},
			wantStatus: http.StatusForbidden,
		},
		{
			name: "origin with query is refused against allowlist", origin: "https://app.example?q=1",
			opts:       []semaphore.WSOption{semaphore.WithAllowedOrigins([]string{appOrigin})},
			wantStatus: http.StatusForbidden,
		},
		{
			name: "origin with fragment is refused against allowlist", origin: "https://app.example#frag",
			opts:       []semaphore.WSOption{semaphore.WithAllowedOrigins([]string{appOrigin})},
			wantStatus: http.StatusForbidden,
		},
		{name: "same host with ws scheme is refused", origin: "ws-same", wantStatus: http.StatusForbidden},
		{name: "same host with userinfo is refused", origin: "user-same", wantStatus: http.StatusForbidden},
		{name: "same host with path is refused", origin: "path-same", wantStatus: http.StatusForbidden},
		{name: "same host with query is refused", origin: "query-same", wantStatus: http.StatusForbidden},
		{name: "same host with fragment is refused", origin: "frag-same", wantStatus: http.StatusForbidden},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			host, url := serveWS(t, tt.opts...)
			header := http.Header{}

			switch tt.origin {
			case "":
			case "same":
				header.Set("Origin", "http://"+host)
			case "ws-same":
				header.Set("Origin", "ws://"+host)
			case "user-same":
				header.Set("Origin", "http://user@"+host)
			case "path-same":
				header.Set("Origin", "http://"+host+"/path")
			case "query-same":
				header.Set("Origin", "http://"+host+"?q=1")
			case "frag-same":
				header.Set("Origin", "http://"+host+"#frag")
			default:
				header.Set("Origin", tt.origin)
			}

			conn, resp, err := websocket.DefaultDialer.DialContext(t.Context(), url, header)
			if conn != nil {
				//nolint:errcheck // best-effort cleanup in test teardown
				t.Cleanup(func() { _ = conn.Close() })
			}

			if resp != nil {
				require.NoError(t, resp.Body.Close())
				assert.Equal(t, tt.wantStatus, resp.StatusCode)
			}

			assert.Equal(t, tt.wantStatus == http.StatusSwitchingProtocols, err == nil)
		})
	}
}

// The scheme of the same-origin check: a relay that serves TLS takes https only, one that serves plain HTTP (behind a
// proxy that ends TLS, as far as the relay can tell) takes both schemes for its host.
func TestWSFlagChange_Handler_sameOriginScheme(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		scheme     string // the scheme of the Origin header
		wantStatus int
		tls        bool
		otherHost  bool
	}{
		{name: "TLS relay, https origin", tls: true, scheme: schemeHTTPS, wantStatus: http.StatusSwitchingProtocols},
		{name: "TLS relay, http origin", tls: true, scheme: schemeHTTP, wantStatus: http.StatusForbidden},
		{
			name: "TLS relay, other host", tls: true, scheme: schemeHTTPS, otherHost: true,
			wantStatus: http.StatusForbidden,
		},
		{name: "plain relay, http origin", scheme: schemeHTTP, wantStatus: http.StatusSwitchingProtocols},
		{name: "plain relay, https origin", scheme: schemeHTTPS, wantStatus: http.StatusSwitchingProtocols},
		{name: "plain relay, other host", scheme: schemeHTTP, otherHost: true, wantStatus: http.StatusForbidden},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewWebsocketBroker()

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = svc.Close(t.Context()) })

			ctrl := semaphore.NewWsFlagChange(svc, newDefaultFlagsetMgr())
			mux := http.NewServeMux()
			mux.Handle(getWsV1Route, helper.Handle(ctrl.Handler, false))

			srv := httptest.NewUnstartedServer(mux)
			if tt.tls {
				srv.StartTLS()
			} else {
				srv.Start()
			}

			t.Cleanup(srv.Close)

			host := strings.TrimPrefix(strings.TrimPrefix(srv.URL, "https://"), "http://")
			if tt.otherHost {
				host = "other." + host
			}

			header := http.Header{}
			header.Set("Origin", tt.scheme+"://"+host)

			dialer := &websocket.Dialer{}

			if tt.tls {
				pool := x509.NewCertPool()
				pool.AddCert(srv.Certificate())
				dialer.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
			}

			wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + fixtures.WebsocketFlagChangePath

			conn, resp, err := dialer.DialContext(t.Context(), wsURL, header)
			if conn != nil {
				//nolint:errcheck // best-effort cleanup in test teardown
				t.Cleanup(func() { _ = conn.Close() })
			}

			if resp != nil {
				require.NoError(t, resp.Body.Close())
				assert.Equal(t, tt.wantStatus, resp.StatusCode)
			}

			assert.Equal(t, tt.wantStatus == http.StatusSwitchingProtocols, err == nil)
		})
	}
}

// A client sends nothing but control frames: a larger message closes the connection (1009, message too big) instead
// of being buffered. A small one is read and dropped, and the connection ends normally when the client closes it.
func TestWSFlagChange_Handler_readLimit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		size          int
		wantCloseCode int
	}{
		{name: "a small message is read and dropped", size: 64, wantCloseCode: websocket.CloseNormalClosure},
		{
			name: "a message over the limit closes the connection", size: 4096,
			wantCloseCode: websocket.CloseMessageTooBig,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, url := serveWS(t)

			conn, resp, err := websocket.DefaultDialer.DialContext(t.Context(), url, nil)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())
			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = conn.Close() })

			require.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte(strings.Repeat("x", tt.size))))
			// the close frame of the client: the server answers it with the same code when it read the message
			//nolint:errcheck // best-effort write in test handler or fake
			_ = conn.WriteMessage(
				websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""),
			)

			for {
				_, _, readErr := conn.ReadMessage()
				if readErr == nil {
					continue
				}

				assert.True(t, websocket.IsCloseError(readErr, tt.wantCloseCode), "%v", readErr)

				return
			}
		})
	}
}
