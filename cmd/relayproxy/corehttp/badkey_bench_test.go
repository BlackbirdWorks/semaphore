package corehttp_test

import (
	"bytes"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/api"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/corehttp"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
)

const (
	benchLongKeyBytes = 64 << 10
	benchBigBody      = 1 << 20
	benchEvalBody     = `{"context":{"targetingKey":"user-1"}}`
	benchCollector    = `{"events":[]}`
	// evalPath, authzHeader and manifestName are shared with the tests of the refusals.
	evalPath     = "/v1/feature/bool-flag/eval"
	authzHeader  = "Authorization"
	manifestName = "openfeature-manifest"
)

// nopWriter is where the logger of the benchmarks writes: the lines are built, as in production, and dropped.
type nopWriter struct{}

func (nopWriter) Write(p []byte) (int, error) { return len(p), nil }

// sinkWriter is a response writer that keeps the status only: the benchmark measures the handler, not a recorder.
type sinkWriter struct {
	header http.Header
	status int
}

func (w *sinkWriter) Header() http.Header { return w.header }

func (w *sinkWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}

	return len(p), nil
}

func (w *sinkWriter) WriteHeader(status int) { w.status = status }

func (w *sinkWriter) reset() {
	clear(w.header)

	w.status = 0
}

// refusalEndpoint is an endpoint that checks an API key.
type refusalEndpoint struct {
	name   string
	method string
	path   string
	body   string
	// keyInQuery is true for the streams, which read the key from the apiKey query parameter.
	keyInQuery bool
	// admin is true for the endpoint of the admin key: the key of the flag set is refused there.
	admin bool
	// noValid is true when a valid request would hold a stream open or change the state.
	noValid bool
}

func refusalEndpoints() []refusalEndpoint {
	return []refusalEndpoint{
		{name: "ofrep-single", method: http.MethodPost, path: badKeySingle, body: benchEvalBody},
		{name: routeBulk, method: http.MethodPost, path: pathBulk, body: benchEvalBody},
		{name: routeEval, method: http.MethodPost, path: evalPath,
			body: `{"evaluationContext":{"key":"user-1"},"defaultValue":false}`},
		{
			name:   "allflags",
			method: http.MethodPost,
			path:   pathAllFlags,
			body:   `{"evaluationContext":{"key":"user-1"}}`,
		},
		{name: "collector", method: http.MethodPost, path: "/v1/data/collector", body: benchCollector},
		{name: "configuration", method: http.MethodPost, path: "/v1/flag/configuration", body: `{}`},
		{name: routeChange, method: http.MethodGet, path: pathChange},
		{name: manifestName, method: http.MethodGet, path: "/openfeature/v0/manifest"},
		{name: "sse", method: http.MethodGet, path: "/stream/v1/sse/flag/change", keyInQuery: true, noValid: true},
		{name: "ws", method: http.MethodGet, path: "/stream/v1/ws/flag/change", keyInQuery: true, noValid: true},
		{
			name:    "admin-refresh",
			method:  http.MethodPost,
			path:    "/admin/v1/retriever/refresh",
			admin:   true,
			noValid: true,
		},
	}
}

// refusalCase is one kind of request sent to an endpoint.
type refusalCase struct {
	name string
	// key is the API key of the request; header names where it goes ("" for X-API-Key).
	key    string
	header string
	value  string
	// bodyBytes replaces the body of the endpoint with a body of this size.
	bodyBytes int
	// valid marks the reference rows: the request is accepted.
	valid bool
	want  int
}

func refusalCases() []refusalCase {
	return []refusalCase{
		{name: "valid", key: tenantKey, valid: true, want: http.StatusOK},
		{name: "wrong-key", key: "wrong-key-0000", want: http.StatusUnauthorized},
		{name: "wrong-uuid-key", key: "0b3c1a52-9f1e-4d5a-8f0e-2a6d7c1b9e44", want: http.StatusUnauthorized},
		{name: "missing-key", want: http.StatusUnauthorized},
		{name: "long-key-64k", key: strings.Repeat("k", benchLongKeyBytes), want: http.StatusUnauthorized},
		{name: "authz-wrong-scheme", header: authzHeader, value: "Basic dXNlcjpwYXNz", want: http.StatusUnauthorized},
		{name: "authz-empty", header: authzHeader, value: "", want: http.StatusUnauthorized},
		{
			name:   "authz-binary",
			header: authzHeader,
			value:  "Bearer \x00\x01\xfe\xff\x80binary",
			want:   http.StatusUnauthorized,
		},
		{name: "wrong-key-body-1m", key: "wrong-key-0000", bodyBytes: benchBigBody, want: http.StatusUnauthorized},
	}
}

// chain returns the whole handler chain of the relay for the rig (the logger at the info level, the HTTP metrics on)
// and the metrics it counts in. The handler sends a request to the main listener, or to the ops listener when it asks
// for an ops path.
func (rig *v2) chain(tb testing.TB) (http.Handler, *metric.Metrics) {
	tb.Helper()

	metrics, err := metric.NewMetrics()
	require.NoError(tb, err)

	srv, err := corehttp.New(rig.core, &corehttp.Config{
		Settings: &api.Settings{MonitoringPort: opsPort}, Streams: rig.streams, Metrics: metrics, Readiness: rig.ready,
		Logger: slog.New(slog.NewJSONHandler(nopWriter{}, &slog.HandlerOptions{Level: slog.LevelInfo})),
	})
	require.NoError(tb, err)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isOpsPath(r.URL.Path) {
			srv.OpsHandler().ServeHTTP(w, r)

			return
		}

		srv.Handler().ServeHTTP(w, r)
	}), metrics
}

// BenchmarkRefusal measures a request that is refused for its API key, and the same request with a valid key as the
// reference, through the whole handler chain of the relay (tracing off, the logger at the info level, the metrics on),
// without a network. The body is a bytes reader that is not drained by the benchmark: what a refusal reads is what
// the handler reads.
func BenchmarkRefusal(b *testing.B) {
	rig := newV2(b)
	handler, _ := rig.chain(b)

	for _, endpoint := range refusalEndpoints() {
		for _, tt := range refusalCases() {
			if tt.valid && endpoint.noValid {
				continue
			}

			b.Run(endpoint.name+"/"+tt.name, func(b *testing.B) {
				req, body := newRefusalRequest(b, &endpoint, &tt)
				sink := &sinkWriter{header: http.Header{}}

				b.ReportAllocs()

				for b.Loop() {
					sink.reset()

					if endpoint.method == http.MethodPost {
						req.Body = io.NopCloser(bytes.NewReader(body))
						req.ContentLength = int64(len(body))
					}

					handler.ServeHTTP(sink, req)

					if sink.status != tt.want {
						require.Equal(b, tt.want, sink.status)
					}
				}
			})
		}
	}
}

// newRefusalRequest builds the request of a case to an endpoint, and the body to send with it.
func newRefusalRequest(tb testing.TB, endpoint *refusalEndpoint, tt *refusalCase) (*http.Request, []byte) {
	tb.Helper()

	body := []byte(endpoint.body)
	if tt.bodyBytes > 0 {
		body = bytes.Repeat([]byte(" "), tt.bodyBytes)
	}

	key := tt.key
	if endpoint.admin && tt.valid {
		key = adminKey
	}

	target := endpoint.path
	if endpoint.keyInQuery && key != "" {
		target += "?apiKey=" + key
	}

	req, err := http.NewRequestWithContext(tb.Context(), endpoint.method, target, http.NoBody)
	require.NoError(tb, err)

	req.Header.Set("Content-Type", "application/json")

	switch {
	case endpoint.keyInQuery:
	case tt.header != "":
		req.Header[tt.header] = []string{tt.value}
	case key != "":
		req.Header.Set(xAPIKey, key)
	}

	return req, body
}
