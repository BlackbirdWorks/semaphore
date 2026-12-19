package api_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers"
	"github.com/blackbirdworks/semaphore/testhelpers/tlstest"
)

// wireAnswer is what a client sees of a response, without the headers that differ between two requests.
type wireAnswer struct {
	header     http.Header
	body       string
	status     int
	protoMajor int
}

// The listener that serves HTTP/2 over TLS answers an evaluation, a preflight and a recovered panic with the headers
// that it sends to an HTTP/1.1 client: the grant, the vary, nosniff and the version are set by the middleware, not
// by the protocol.
func TestServer_HTTP2AnswerHeaders(t *testing.T) {
	t.Parallel()

	pair := tlstest.NewPair(t, 61)
	certFile, keyFile := pair.WriteFiles(t, t.TempDir())

	listener, port := testhelpers.ListenLocal(t)
	conf := testConfig(t)
	conf.settings.Host, conf.settings.Port = loopbackAddress, port
	conf.settings.Version = "v-test"
	conf.settings.TLS = &api.TLS{CertFile: certFile, KeyFile: keyFile, HTTP2: true}
	conf.flags = newDefaultFlags(t, nil)

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	srv := newTestServer(t, conf, &service.Services{Metrics: metrics, SSEService: headerSettingStream{}},
		newTestLogger(t).Slog, api.WithListener(listener))

	go func() { srv.StartWithContext(context.Background()) }()

	t.Cleanup(func() { srv.Stop(context.Background()) })

	get := func(t *testing.T, h2 bool, method, path, body string, headers map[string]string) wireAnswer {
		t.Helper()

		client := &http.Client{Transport: &http.Transport{
			TLSClientConfig: tlstest.ClientConfig(pair), Protocols: clientProtocols(h2),
		}}

		defer client.CloseIdleConnections()

		req, reqErr := http.NewRequestWithContext(t.Context(), method,
			fmt.Sprintf("https://localhost:%d%s", port, path), strings.NewReader(body))
		require.NoError(t, reqErr)

		for name, value := range headers {
			req.Header.Set(name, value)
		}

		resp, doErr := client.Do(req)
		require.NoError(t, doErr)

		defer func() { _ = resp.Body.Close() }()

		got, readErr := io.ReadAll(resp.Body)
		require.NoError(t, readErr)

		resp.Header.Del("Date")

		return wireAnswer{header: resp.Header, body: string(got), status: resp.StatusCode, protoMajor: resp.ProtoMajor}
	}

	origin := map[string]string{protocol.HeaderOrigin: appOrigin}
	evaluation := map[string]string{protocol.HeaderOrigin: appOrigin, "Content-Type": "application/json"}
	preflight := map[string]string{
		protocol.HeaderOrigin: appOrigin, "Access-Control-Request-Method": http.MethodPost,
		"Access-Control-Request-Headers": "content-type,x-api-key",
	}

	tests := []struct {
		headers     map[string]string
		name        string
		method      string
		path        string
		body        string
		wantAllow   string
		wantVary    string
		wantStatus  int
		wantNoSniff bool
	}{
		{
			name: "an evaluation", method: http.MethodPost, path: bulkPath, body: `{"context":{"targetingKey":"u"}}`,
			headers: evaluation, wantStatus: http.StatusOK, wantAllow: "*", wantVary: "Authorization, X-API-Key, Origin", wantNoSniff: true,
		},
		{
			name: "a preflight", method: http.MethodOptions, path: bulkPath, headers: preflight,
			wantStatus: http.StatusNoContent, wantAllow: "*",
			wantVary:    "Authorization, X-API-Key, Origin, Access-Control-Request-Method, Access-Control-Request-Headers",
			wantNoSniff: true,
		},
		{
			name: "a recovered panic", method: http.MethodGet, path: streamV1Sse, headers: origin,
			wantStatus: http.StatusInternalServerError, wantAllow: "*", wantVary: "Authorization, X-API-Key, Origin", wantNoSniff: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			viaH1 := get(t, false, tt.method, tt.path, tt.body, tt.headers)
			viaH2 := get(t, true, tt.method, tt.path, tt.body, tt.headers)

			assert.Equal(t, 1, viaH1.protoMajor)
			assert.Equal(t, 2, viaH2.protoMajor)
			assert.Equal(t, tt.wantStatus, viaH2.status)
			assert.Equal(t, tt.wantAllow, viaH2.header.Get("Access-Control-Allow-Origin"))
			assert.Equal(t, tt.wantVary, strings.Join(viaH2.header.Values("Vary"), ", "))
			assert.Equal(t, tt.wantNoSniff, viaH2.header.Get("X-Content-Type-Options") == "nosniff")
			assert.Equal(t, "v-test", viaH2.header.Get("X-Semaphore-Version"))

			// the same wireAnswer over both protocols: the status, the body and every header
			assert.Equal(t, viaH1.status, viaH2.status)
			assert.Equal(t, viaH1.body, viaH2.body)
			assert.Equal(t, viaH1.header, viaH2.header)
		})
	}
}
