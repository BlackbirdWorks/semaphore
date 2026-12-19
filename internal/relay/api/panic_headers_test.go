package api_test

import (
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// headerSettingStream sets the headers that a failing request must not pass on (a cookie, a validator, a cache rule, a
// length and an encoding that do not fit the error body) and panics before it answers.
type headerSettingStream struct{ emptySSE }

func (headerSettingStream) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	header := w.Header()
	header.Set("Set-Cookie", "session=1")
	header.Set("ETag", `"123"`)
	header.Set("Cache-Control", "public, max-age=600")
	header.Set("Content-Length", "5000")
	header.Set("Content-Encoding", "gzip")

	panic("boom")
}

// TestServer_PanicAnswerHeaders: the 500 of a recovered panic carries the headers that the middleware outside the
// recovery set (CORS, the version, nosniff, the request id) and the ones of the recovery itself, and none of the
// handler (huma-middleware v0.6.0 keeps only the headers that were on the response when the request entered the
// recovery). The recovery is the innermost middleware of both listeners, so a browser SDK can read the 500, and the
// connection stays usable for the next request.
func TestServer_PanicAnswerHeaders(t *testing.T) {
	t.Parallel()

	const (
		origin  = appOrigin
		version = "v-test"
	)

	tests := []struct {
		// cors is the CORS headers of the listener: the ops listener has none.
		cors http.Header
		name string
		path string
		ops  bool
		// noVersion turns the version headers off (server.versionHeader: false) on every listener.
		noVersion bool
	}{
		{
			name: "main listener", path: streamV1Sse,
			cors: http.Header{
				"Access-Control-Allow-Origin":   {"*"},
				"Access-Control-Expose-Headers": {"ETag, Retry-After"},
				"Vary":                          {protocol.HeaderOrigin},
			},
		},
		{name: "ops listener", path: healthPath, ops: true},
		{
			name: "main listener, version headers off", path: streamV1Sse, noVersion: true,
			cors: http.Header{
				"Access-Control-Allow-Origin":   {"*"},
				"Access-Control-Expose-Headers": {"ETag, Retry-After"},
				"Vary":                          {protocol.HeaderOrigin},
			},
		},
		{name: "ops listener, version headers off", path: healthPath, ops: true, noVersion: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			logger, _ := slogutil.NewObserver(slog.LevelDebug)
			conf := testConfig(t)
			conf.flags = newDefaultFlags(t, nil)
			conf.settings.MonitoringPort = 1
			conf.settings.Version = version
			conf.settings.DisableVersionHeader = tt.noVersion

			srv := newTestServer(t, conf, &service.Services{
				Metrics: metrics, MonitoringService: panicMonitoring{}, SSEService: headerSettingStream{},
			}, logger)

			handler := srv.Handler()
			if tt.ops {
				handler = srv.OpsHandler()
			}

			server := httptest.NewServer(handler)
			t.Cleanup(server.Close)

			reused := make([]bool, 0, 2)

			for range 2 {
				req, reqErr := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+tt.path, http.NoBody)
				require.NoError(t, reqErr)

				req.Header.Set("Origin", origin)
				req = req.WithContext(httptrace.WithClientTrace(req.Context(), &httptrace.ClientTrace{
					GotConn: func(info httptrace.GotConnInfo) { reused = append(reused, info.Reused) },
				}))

				resp, doErr := server.Client().Do(req)
				require.NoError(t, doErr)

				body, readErr := io.ReadAll(resp.Body)
				require.NoError(t, readErr)
				require.NoError(t, resp.Body.Close())

				assert.Equal(t, http.StatusInternalServerError, resp.StatusCode)
				assert.Equal(t, strconv.Itoa(len(body)), resp.Header.Get("Content-Length"), "the length of the body")

				resp.Header.Del("Date")

				want := http.Header{
					"Cache-Control":           {"no-store"},
					"Content-Length":          {"36"},
					"Content-Type":            {"application/json"},
					"X-Content-Type-Options":  {"nosniff"},
					"X-Gofeatureflag-Version": {version},
					"X-Semaphore-Version":     {version},
				}
				if tt.noVersion {
					delete(want, "X-Gofeatureflag-Version")
					delete(want, "X-Semaphore-Version")
				}

				maps.Copy(want, tt.cors)
				assert.Equal(t, want, resp.Header)
			}

			assert.Equal(t, []bool{false, true}, reused, "the connection serves the next request")
		})
	}
}
