package corehttp_test

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/loadtest"
	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/api/opentelemetry"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	ofrephandler "github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	benchLongKeyBytes = 64 << 10
	benchBigBody      = 1 << 20
	benchWhole        = "all"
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
		{
			name: routeEval, method: http.MethodPost, path: evalPath,
			body: `{"evaluationContext":{"key":"user-1"},"defaultValue":false}`,
		},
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
		{name: badPlainKey, key: "wrong-key-0000", want: http.StatusUnauthorized},
		{
			name: "wrong-uuid-key",
			key:  testsecret.Decode("MGIzYzFhNTItOWYxZS00ZDVhLThmMGUtMmE2ZDdjMWI5ZTQ0"),
			want: http.StatusUnauthorized,
		},
		{name: "missing-key", want: http.StatusUnauthorized},
		{name: "long-key-64k", key: strings.Repeat("k", benchLongKeyBytes), want: http.StatusUnauthorized},
		{name: "authz-wrong-scheme", header: authzHeader, value: "Basic dXNlcjpwYXNz", want: http.StatusUnauthorized},
		{name: "authz-empty", header: authzHeader, value: "", want: http.StatusUnauthorized},
		{
			name:   "authz-binary",
			header: authzHeader,
			value:  "Bearer " + testsecret.Decode("AAH+/4BiaW5hcnk="),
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
		Settings: &api.Settings{
			MonitoringPort:           opsPort,
			InProcessEvaluation:      true,
			Version:                  "",
			Mode:                     "",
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
			AllowContextDateTime:     false,
			DisableSSE:               false,
			DisableWebsocket:         false,
			WebsocketPingInterval:    0,
			Port:                     0,
			EnableH2C:                false,
			Debug:                    false,
			Swagger:                  false,
			Pprof:                    false,
			ExposeLegacyMetrics:      false,
			DisableVersionHeader:     false,
			DisableSemaphoreMetadata: false,
		},
		Streams: rig.streams, Metrics: metrics, Readiness: rig.ready,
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
				benchRefusal(b, handler, &endpoint, &tt)
			})
		}
	}
}

// benchRefusal sends the request of the case to the endpoint again and again, and checks the status.
func benchRefusal(b *testing.B, handler http.Handler, endpoint *refusalEndpoint, tt *refusalCase) {
	b.Helper()

	req, body := newRefusalRequest(b, endpoint, tt)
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

const benchBulkBody = `{"context":{"targetingKey":"user-1","tier":"vip"}}`

// bulkRoute is the bulk evaluation of a flag set of many flags through the handler, on the core
// of the relay, without the HTTP server: what a request costs the relay.
type bulkRoute struct {
	handler http.Handler
	// tag is the ETag of the answer to benchBulkBody.
	tag string
}

func newBulkRoute(tb testing.TB, flags int) bulkRoute {
	tb.Helper()

	return newBulkRouteOf(tb, loadtest.ManyFlagsYAML(flags))
}

func newBulkRouteOf(tb testing.TB, flagsYAML string) bulkRoute {
	tb.Helper()

	rig := newV2With(tb, &v2Options{flags: flagsYAML})
	ctrl := ofrephandler.NewOFREPEvaluate(corehttp.NewAdapter(rig.core), &metric.Metrics{}, ofrephandler.EventStream{})
	route := bulkRoute{handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		err := ctrl.BulkEvaluate(w, r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)

			return
		}
	})}

	first := httptest.NewRecorder()
	route.handler.ServeHTTP(first, route.request(tb, ""))
	require.Equal(tb, http.StatusOK, first.Code)

	route.tag = first.Header().Get("ETag")
	require.NotEmpty(tb, route.tag)

	return route
}

func (bulkRoute) request(tb testing.TB, ifNoneMatch string) *http.Request {
	tb.Helper()

	req := httptest.NewRequestWithContext(tb.Context(), http.MethodPost, "/ofrep/v1/evaluate/flags",
		strings.NewReader(benchBulkBody))
	req.Header.Set(contentType, "application/json")
	req.Header.Set(xAPIKey, tenantKey)

	if ifNoneMatch != "" {
		req.Header.Set("If-None-Match", ifNoneMatch)
	}

	return req
}

// BenchmarkBulkEvaluateMetadata measures a bulk OFREP evaluation of 1000 flags that all carry three custom metadata
// keys, the answer of a flag with a key of the relay to add being the one that copies the metadata.
func BenchmarkBulkEvaluateMetadata(b *testing.B) {
	route := newBulkRouteOf(b, loadtest.ManyFlagsMetadataYAML(1000))
	lean := newLeanRequest(b, http.MethodPost, pathBulk, benchBulkBody, "")

	b.ReportAllocs()

	var status int

	for b.Loop() {
		status = lean.serve(route.handler)
	}

	require.Equal(b, http.StatusOK, status)
}

// BenchmarkBulkEvaluate measures a bulk OFREP evaluation of a flag set of 10, 100 and 1000 flags through the handler
// on the core of the relay: for the whole flag set, and for a request that carries the tag of
// the answer in If-None-Match (the 304 of a client that revalidates). It guards the bulk hot path: allocations per
// operation must not increase.
func BenchmarkBulkEvaluate(b *testing.B) {
	for _, flags := range []int{10, 100, 1000} {
		route := newBulkRoute(b, flags)

		for _, tt := range []struct {
			name        string
			ifNoneMatch string
			want        int
		}{
			{name: benchWhole, ifNoneMatch: "", want: http.StatusOK},
			{name: "matching-etag", ifNoneMatch: route.tag, want: http.StatusNotModified},
		} {
			b.Run("flags="+strconv.Itoa(flags)+"/"+tt.name, func(b *testing.B) {
				lean := newLeanRequest(b, http.MethodPost, pathBulk, benchBulkBody, tt.ifNoneMatch)

				b.ReportAllocs()

				var status int

				for b.Loop() {
					status = lean.serve(route.handler)
				}

				require.Equal(b, tt.want, status)
			})
		}
	}
}

// mixFlagsYAML is a flag set of n flags as the OFREP clients of a fleet read it: mostly static boolean flags and a
// share of percentage rollouts (one flag in ten).
func mixFlagsYAML(n int) string {
	var builder strings.Builder

	for i := range n {
		_, _ = fmt.Fprintf(&builder, "flag-%d:\n  variations:\n    A: true\n    B: false\n", i)

		if i%10 == 9 {
			_, _ = builder.WriteString("  defaultRule:\n    percentage:\n      A: 30\n      B: 70\n")
		} else {
			_, _ = builder.WriteString("  defaultRule:\n    variation: A\n")
		}
	}

	return builder.String()
}

// BenchmarkBulkEvaluateMix measures a bulk OFREP evaluation of a flag set of mostly boolean flags with a share of
// percentage rollouts, for the whole flag set and for a request that carries its tag.
func BenchmarkBulkEvaluateMix(b *testing.B) {
	for _, flags := range []int{100, 1000} {
		route := newBulkRouteOf(b, mixFlagsYAML(flags))

		for _, tt := range []struct {
			name        string
			ifNoneMatch string
			want        int
		}{
			{name: benchWhole, ifNoneMatch: "", want: http.StatusOK},
			{name: "matching-etag", ifNoneMatch: route.tag, want: http.StatusNotModified},
		} {
			b.Run("flags="+strconv.Itoa(flags)+"/"+tt.name, func(b *testing.B) {
				lean := newLeanRequest(b, http.MethodPost, pathBulk, benchBulkBody, tt.ifNoneMatch)

				b.ReportAllocs()

				var status int

				for b.Loop() {
					status = lean.serve(route.handler)
				}

				require.Equal(b, tt.want, status)
			})
		}
	}
}

const (
	pathBulk      = "/ofrep/v1/evaluate/flags"
	etagBenchBody = `{"context":{"targetingKey":"user-1","tier":"vip"}}`
)

// etagRoute is one endpoint that answers a conditional request, through the real routes of the relay (the
// authentication, the middleware, the handler) and without a socket.
type etagRoute struct {
	name   string
	method string
	path   string
	body   string
}

func etagRoutes() []etagRoute {
	return []etagRoute{
		{name: routeChange, method: http.MethodGet, path: pathChange},
		{name: "flag-configuration", method: http.MethodPost, path: pathConfig, body: `{}`},
		{
			name: "flag-configuration-list", method: http.MethodPost, path: pathConfig,
			body: `{"flags":["flag-1","flag-2","flag-3"]}`,
		},
		{name: routeBulk, method: http.MethodPost, path: pathBulk, body: etagBenchBody},
	}
}

func (r etagRoute) request(tb testing.TB, ifNoneMatch string) *http.Request {
	tb.Helper()

	req := httptest.NewRequestWithContext(tb.Context(), r.method, r.path, strings.NewReader(r.body))
	req.Header.Set(contentType, "application/json")
	req.Header.Set(xAPIKey, tenantKey)

	if ifNoneMatch != "" {
		req.Header.Set("If-None-Match", ifNoneMatch)
	}

	return req
}

// BenchmarkETagRoutes measures the endpoints that answer a conditional request, for a flag set of 10, 100 and 1000
// flags: the full answer (`200`) and the answer to a request that holds the tag of the current body (`304`).
func BenchmarkETagRoutes(b *testing.B) {
	for _, flags := range []int{10, 100, 1000} {
		rig := newV2With(b, &v2Options{flags: loadtest.ManyFlagsYAML(flags)})

		for _, route := range etagRoutes() {
			first := httptest.NewRecorder()
			rig.handler.ServeHTTP(first, route.request(b, ""))
			require.Equal(b, http.StatusOK, first.Code, route.name)

			tag := first.Header().Get("ETag")
			require.NotEmpty(b, tag, route.name)

			for _, tt := range []struct {
				name        string
				ifNoneMatch string
				want        int
			}{
				{name: "200", want: http.StatusOK},
				{name: "304", ifNoneMatch: tag, want: http.StatusNotModified},
			} {
				b.Run(route.name+"/flags="+strconv.Itoa(flags)+"/"+tt.name, func(b *testing.B) {
					lean := newLeanRequest(b, route.method, route.path, route.body, tt.ifNoneMatch)

					b.ReportAllocs()

					var code int

					for b.Loop() {
						code = lean.serve(rig.handler)
					}

					require.Equal(b, tt.want, code)
				})
			}
		}
	}
}

// newFlagChangeRoute is the flag change handler of a flag set of many flags, on the core of the relay.
func newFlagChangeRoute(tb testing.TB, flags int) (*semaphore.FlagChangeAPICtrl, *semaphore.FlagChangeInput) {
	tb.Helper()

	rig := newV2With(tb, &v2Options{flags: loadtest.ManyFlagsYAML(flags)})
	ctrl := semaphore.NewAPIFlagChange(corehttp.NewAdapter(rig.core))
	input := &semaphore.FlagChangeInput{Request: semaphore.NewRequest(tenantKey, "")}

	// the first request computes the hashes of the generation
	out, err := ctrl.Handle(tb.Context(), input)
	require.NoError(tb, err)

	var got changeAnswer

	require.NoError(tb, jsonv2.Unmarshal(out.Body.StoredJSON(), &got, jsonkit.Lenient()))
	require.Len(tb, got.Flags, flags)

	return ctrl, input
}

// BenchmarkFlagChange measures the flag change handler for a flag set of 10, 100 and 1000 flags: once the hashes of
// the generation are known the cost does not depend on the number of flags.
func BenchmarkFlagChange(b *testing.B) {
	for _, flags := range []int{10, 100, 1000} {
		ctrl, input := newFlagChangeRoute(b, flags)

		b.Run("flags="+strconv.Itoa(flags), func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				_, err := ctrl.Handle(b.Context(), input)
				if err != nil {
					require.NoError(b, err)
				}
			}
		})
	}
}

const (
	hotContextBody = `{"context":{"targetingKey":"user-1","tier":"vip"}}`
	hotEvalBody    = `{"evaluationContext":{"key":"user-1","custom":{"tier":"vip"}},"defaultValue":false}`
	hotAllBody     = `{"evaluationContext":{"key":"user-1","custom":{"tier":"vip"}}}`
	hotEventFormat = `{"kind":"feature","contextKind":"user","userKey":"client","creationDate":1680246000,` +
		`"key":"flag-0","variation":"A","value":true,"default":false,"version":"1","source":"PROVIDER_CACHE"}`
)

// rewindBody is a request body that a benchmark rewinds: sending the same request again costs no allocation, so the
// number of a benchmark is the one of the handler chain and not the one of building a request and a recorder.
type rewindBody struct {
	reader bytes.Reader
}

func (b *rewindBody) Read(p []byte) (int, error) {
	got, err := b.reader.Read(p)
	if errors.Is(err, io.EOF) {
		return got, io.EOF
	}

	if err != nil {
		return got, fmt.Errorf("read: %w", err)
	}

	return got, nil
}
func (*rewindBody) Close() error { return nil }

// leanRequest is one request that is sent over and over through the handler chain of the relay, with the writer that
// keeps the status only.
type leanRequest struct {
	req  *http.Request
	body *rewindBody
	sink sinkWriter
	data []byte
}

func newLeanRequest(tb testing.TB, method, path, body, ifNoneMatch string) *leanRequest {
	tb.Helper()

	lean := &leanRequest{data: []byte(body), sink: sinkWriter{header: http.Header{}}}

	req, err := http.NewRequestWithContext(tb.Context(), method, path, http.NoBody)
	require.NoError(tb, err)

	req.Header.Set(contentType, "application/json")
	req.Header.Set(xAPIKey, tenantKey)

	if ifNoneMatch != "" {
		req.Header.Set("If-None-Match", ifNoneMatch)
	}

	if body != "" {
		lean.body = &rewindBody{}
		req.Body = lean.body
		req.ContentLength = int64(len(body))
	}

	lean.req = req

	return lean
}

// prepare rewinds the request and clears the writer, for the next call of a handler.
func (l *leanRequest) prepare() (http.ResponseWriter, *http.Request) {
	l.sink.reset()

	if l.body != nil {
		l.body.reader.Reset(l.data)
	}

	return &l.sink, l.req
}

// call sends the request once more through a handler that returns an error, and returns the status and the error. The
// caller checks the error with a plain if and calls require only on failure: require costs 150 ns a call, which a
// benchmark of 5 µs must not measure.
func (l *leanRequest) call(handler func(http.ResponseWriter, *http.Request) error) (int, error) {
	err := handler(l.prepare())

	return l.sink.status, err
}

// serve sends the request once more through the handler and returns the status.
func (l *leanRequest) serve(handler http.Handler) int {
	handler.ServeHTTP(l.prepare())

	return l.sink.status
}

// requestSource builds one request for each goroutine of a RunParallel before the timer starts, so that no goroutine
// of the benchmark builds one (a failed `require` must run on the goroutine of the benchmark). It hands them out one
// by one.
func requestSource(build func() *leanRequest) func() *leanRequest {
	items := make([]*leanRequest, runtime.GOMAXPROCS(0))
	for i := range items {
		items[i] = build()
	}

	var next atomic.Int64

	return func() *leanRequest { return items[next.Add(1)-1] }
}

// hotRoute is one endpoint of the hot paths, as a client calls it on the flag set of many flags.
type hotRoute struct {
	name   string
	method string
	path   string
	body   string
	// minFlags is the number of flags the flag set needs for the route (the flags 1 and 2 have a query and a percentage).
	minFlags int
	// conditional says that a request with the tag of the answer gets a 304.
	conditional bool
}

func hotRoutes() []hotRoute {
	return []hotRoute{
		{
			name:   "ofrep-single-static",
			method: http.MethodPost,
			path:   "/ofrep/v1/evaluate/flags/flag-0",
			body:   hotContextBody,
		},
		{
			name: "ofrep-single-query", method: http.MethodPost, path: pathSingleQuery,
			body: hotContextBody, minFlags: 2,
		},
		{
			name: "ofrep-single-percentage", method: http.MethodPost, path: "/ofrep/v1/evaluate/flags/flag-2",
			body: hotContextBody, minFlags: 3,
		},
		{name: routeBulk, method: http.MethodPost, path: pathBulk, body: hotContextBody, conditional: true},
		{name: routeEval, method: http.MethodPost, path: "/v1/feature/flag-0/eval", body: hotEvalBody},
		{name: "allflags", method: http.MethodPost, path: pathAllFlags, body: hotAllBody},
		{name: routeChange, method: http.MethodGet, path: pathChange, conditional: true},
		{name: "flag-configuration", method: http.MethodPost, path: pathConfig, body: `{}`, conditional: true},
	}
}

// hotSizes are the sizes of the flag sets of the hot path benchmarks.
func hotSizes() []int { return []int{1, 100, 1000} }

// BenchmarkHotPaths measures every endpoint of the evaluation hot path through the whole handler chain of the relay
// (authentication, routing, middleware, handler, encoding) without a network, for a flag set of 1, 100 and 1000 flags:
// serial, and from all the cores at once (the production shape). The conditional endpoints run their `200` and their
// `304` (a request with the tag of the answer). The request is built once and sent again, and the writer keeps the
// status only, so what is measured is the handler chain.
func BenchmarkHotPaths(b *testing.B) {
	for _, flags := range hotSizes() {
		rig := newV2With(b, &v2Options{flags: loadtest.ManyFlagsYAML(flags)})

		for _, route := range hotRoutes() {
			if flags < max(route.minFlags, 1) {
				continue
			}

			for _, tt := range hotVariants(b, rig.handler, &route) {
				prefix := route.name + "/flags=" + strconv.Itoa(flags) + "/" + tt.name

				b.Run(prefix+"/serial", func(b *testing.B) { benchHotSerial(b, rig.handler, &route, &tt) })
				b.Run(prefix+"/parallel", func(b *testing.B) { benchHotParallel(b, rig.handler, &route, &tt) })
			}
		}
	}
}

// hotVariant is one request of a hot route: the `200`, or the `304` of a request with the tag of the answer.
type hotVariant struct {
	name        string
	ifNoneMatch string
	want        int
}

// hotVariants checks that the route answers `200`, and returns its variants: a conditional route has the `304` too.
func hotVariants(b *testing.B, handler http.Handler, route *hotRoute) []hotVariant {
	b.Helper()

	first := newLeanRequest(b, route.method, route.path, route.body, "")
	require.Equal(b, http.StatusOK, first.serve(handler), route.name)

	variants := []hotVariant{{name: "200", want: http.StatusOK}}

	if route.conditional {
		rec := newLeanRequest(b, route.method, route.path, route.body, "")
		require.Equal(b, http.StatusOK, rec.serve(handler), route.name)

		tag := rec.sink.header.Get("ETag")
		require.NotEmpty(b, tag, route.name)

		variants = append(variants, hotVariant{name: "304", ifNoneMatch: tag, want: http.StatusNotModified})
	}

	return variants
}

func benchHotSerial(b *testing.B, handler http.Handler, route *hotRoute, tt *hotVariant) {
	b.Helper()

	lean := newLeanRequest(b, route.method, route.path, route.body, tt.ifNoneMatch)

	b.ReportAllocs()

	var status int

	for b.Loop() {
		status = lean.serve(handler)
	}

	require.Equal(b, tt.want, status)
}

func benchHotParallel(b *testing.B, handler http.Handler, route *hotRoute, tt *hotVariant) {
	b.Helper()

	source := requestSource(func() *leanRequest {
		return newLeanRequest(b, route.method, route.path, route.body, tt.ifNoneMatch)
	})

	var failures atomic.Int64

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		lean := source()

		for pb.Next() {
			if lean.serve(handler) != tt.want {
				failures.Add(1)
			}
		}
	})
	require.Zero(b, failures.Load(), "the answers with another status")
}

// BenchmarkRefusalParallel is the refusal of a request for its API key from all the cores at once, through the whole
// handler chain: a wrong key, a missing key, a key of 64 KiB, and a malformed Authorization header, on the endpoints
// that clients call most. The rows of BenchmarkRefusal are the serial ones.
func BenchmarkRefusalParallel(b *testing.B) {
	rig := newV2(b)
	handler, _ := rig.chain(b)

	endpoints := []refusalEndpoint{refusalEndpoints()[0], refusalEndpoints()[1], refusalEndpoints()[2]}

	for _, endpoint := range endpoints {
		for _, tt := range refusalCases() {
			if tt.valid || tt.bodyBytes > 0 {
				continue
			}

			b.Run(endpoint.name+"/"+tt.name, func(b *testing.B) {
				source := requestSource(func() *leanRequest {
					req, body := newRefusalRequest(b, &endpoint, &tt)
					lean := &leanRequest{
						req:  req,
						data: body,
						body: &rewindBody{},
						sink: sinkWriter{header: http.Header{}},
					}
					req.Body = lean.body

					return lean
				})

				var failures atomic.Int64

				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					lean := source()

					for pb.Next() {
						if lean.serve(handler) != tt.want {
							failures.Add(1)
						}
					}
				})
				require.Zero(b, failures.Load(), "the answers with another status")
			})
		}
	}
}

// BenchmarkCollector measures the accept path of the event collector, `POST /v1/data/collector`, through the whole
// handler chain with 1, 100 and 10000 events in the request. The exporters of the core take the events and keep
// nothing, so the cost is the one of reading, decoding and handing over the events.
func BenchmarkCollector(b *testing.B) {
	rig := buildV2(b, &v2Options{flags: loadtest.ManyFlagsYAML(10)},
		func(string, exporter.Config, *slog.Logger) events.EventManager { return sinkManager{} })

	for _, count := range []int{1, 100, 10000} {
		body := `{"meta":{},"events":[` + strings.TrimSuffix(strings.Repeat(hotEventFormat+",", count), ",") + `]}`

		b.Run("events="+strconv.Itoa(count)+"/serial", func(b *testing.B) {
			lean := newLeanRequest(b, http.MethodPost, pathCollector, body, "")

			b.ReportAllocs()

			var status int

			for b.Loop() {
				status = lean.serve(rig.handler)
			}

			require.Equal(b, http.StatusOK, status)
		})

		b.Run("events="+strconv.Itoa(count)+"/parallel", func(b *testing.B) {
			source := requestSource(func() *leanRequest {
				return newLeanRequest(b, http.MethodPost, pathCollector, body, "")
			})

			var failures atomic.Int64

			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				lean := source()

				for pb.Next() {
					if lean.serve(rig.handler) != http.StatusOK {
						failures.Add(1)
					}
				}
			})
			require.Zero(b, failures.Load(), "the answers with another status")
		})
	}
}

// BenchmarkReload measures the swap of a generation in the running relay for a flag set of 1000 and 10000 flags: the
// flag source publishes a generation whose flags object changed, the reader fetches and checks it, the engine
// parses, validates and builds the flag set and swaps it in. The two variants of the flags alternate, so every round
// changes the object. The published files are written outside the timed section.
func BenchmarkReload(b *testing.B) {
	for _, flags := range []int{1000, 10000} {
		b.Run("flags="+strconv.Itoa(flags), func(b *testing.B) {
			rig := newV2With(b, &v2Options{flags: loadtest.ManyFlagsYAML(flags)})
			variants := [2][]byte{
				[]byte(loadtest.ManyFlagsYAML(flags)),
				[]byte(
					loadtest.ManyFlagsYAML(
						flags,
					) + "extra-flag:\n  variations: {A: true, B: false}\n  defaultRule: {variation: A}\n",
				),
			}

			b.ReportAllocs()

			for i := 0; b.Loop(); i++ {
				b.StopTimer()

				rig.flags[flagsObject] = variants[(i+1)%2]
				rig.publish(b)

				b.StartTimer()

				rig.poll(b)
			}
		})
	}
}

// BenchmarkReloadChanged is BenchmarkReload for a flags object of which a given share of the flags changes in every
// round: none (the bytes of the object change, no flag does), 1% and every flag. The two variants alternate, so every
// round changes the object and the same flags.
func BenchmarkReloadChanged(b *testing.B) {
	for _, flags := range []int{1000, 10000} {
		for _, percent := range []int{0, 1, 100} {
			b.Run("flags="+strconv.Itoa(flags)+"/changed="+strconv.Itoa(percent)+"pct", func(b *testing.B) {
				base := loadtest.ManyFlagsYAMLChanged(flags, 0)
				other := loadtest.ManyFlagsYAMLChanged(flags, flags*percent/100)

				if percent == 0 {
					other += "# revision\n"
				}

				rig := newV2With(b, &v2Options{flags: base})
				variants := [2][]byte{[]byte(base), []byte(other)}

				b.ReportAllocs()

				for i := 0; b.Loop(); i++ {
					b.StopTimer()

					rig.flags[flagsObject] = variants[(i+1)%2]
					rig.publish(b)

					b.StartTimer()

					rig.poll(b)
				}
			})
		}
	}
}

// sinkManager is the manager of the exporters of the benchmarks that take the events and keep nothing.
type sinkManager struct{ exporter.NoDrops }

func (sinkManager) AddEvent(events.Event)      {}
func (sinkManager) QueueEvents([]events.Event) {}
func (sinkManager) Start()                     {}
func (sinkManager) Stop(context.Context) error { return nil }

// pathSingleQuery is the single evaluation of the flag of the query rows.
const pathSingleQuery = "/ofrep/v1/evaluate/flags/flag-1"

// valueKinds are the kinds of variation value of the encoding benchmarks: the YAML of one variation value each.
func valueKinds() map[string]string {
	var large strings.Builder

	_, _ = large.WriteString("{")

	for i := range 40 {
		if i > 0 {
			_, _ = large.WriteString(", ")
		}

		fmt.Fprintf(&large, "key-%02d: \"value %02d of the large object, long enough to take space\"", i, i)
	}

	_, _ = large.WriteString("}")

	return map[string]string{
		"boolean":      "true",
		"string":       `"a string value"`,
		"integer":      "42",
		"float":        "3.14159",
		"object-small": `{name: on, enabled: true, count: 3}`,
		"object-2KiB":  large.String(),
		"array":        `[1, 2, "three", {four: 4}, [5]]`,
	}
}

// valueFlagsYAML is a flag set of n flags that each serve one variation whose value is the YAML given.
func valueFlagsYAML(n int, value string) string {
	var builder strings.Builder

	for i := range n {
		fmt.Fprintf(
			&builder,
			"flag-%d:\n  trackEvents: false\n  variations:\n    A: %s\n    B: %s\n  defaultRule:\n    variation: A\n",
			i,
			value,
			value,
		)
	}

	return builder.String()
}

// valueRoutes are the handlers of the evaluation endpoints on the core of the relay.
type valueRoutes struct {
	eval   *semaphore.FlagEval
	all    *semaphore.AllFlags
	ofrep  ofrephandler.EvaluateCtrl
	status int
}

func newValueRoutes(tb testing.TB, flags int, value string) *valueRoutes {
	tb.Helper()

	rig := newV2With(tb, &v2Options{flags: valueFlagsYAML(flags, value)})
	adapter := corehttp.NewAdapter(rig.source)

	return &valueRoutes{
		ofrep: ofrephandler.NewOFREPEvaluate(adapter, &metric.Metrics{}, ofrephandler.EventStream{}),
		eval:  semaphore.NewFlagEval(adapter, &metric.Metrics{}),
		all:   semaphore.NewAllFlags(adapter, &metric.Metrics{}),
	}
}

// BenchmarkValueEncoding measures what a variation value costs on the evaluation endpoints, by kind of value: OFREP
// single and bulk (10, 100 and 1000 flags), and the version 1 single and all flags answers, through the handlers.
func BenchmarkValueEncoding(b *testing.B) {
	const flagBody = `{"context":{"targetingKey":"user-1","tier":"vip"}}`

	const evalBody = `{"evaluationContext":{"key":"user-1","custom":{"tier":"vip"}},"defaultValue":false}`

	kinds := valueKinds()

	for _, kind := range []string{"boolean", "string", "integer", "float", "object-small", "object-2KiB", "array"} {
		b.Run("ofrep-single/"+kind, func(b *testing.B) {
			single := newValueRoutes(b, 10, kinds[kind])
			lean := newLeanRequest(b, http.MethodPost, "/ofrep/v1/evaluate/flags/flag-0", flagBody, "")
			lean.req.SetPathValue("flagKey", "flag-0")

			b.ReportAllocs()

			for b.Loop() {
				var err error

				single.status, err = lean.call(single.ofrep.Evaluate)
				if err != nil {
					require.NoError(b, err)
				}
			}

			require.Equal(b, http.StatusOK, single.status)
		})

		b.Run("v1-single/"+kind, func(b *testing.B) {
			single := newValueRoutes(b, 10, kinds[kind])
			lean := newLeanRequest(b, http.MethodPost, "/v1/feature/flag-0/eval", evalBody, "")
			lean.req.SetPathValue("flagKey", "flag-0")

			b.ReportAllocs()

			for b.Loop() {
				var err error

				single.status, err = lean.call(single.eval.Handler)
				if err != nil {
					require.NoError(b, err)
				}
			}

			require.Equal(b, http.StatusOK, single.status)
		})

		for _, flags := range []int{10, 100, 1000} {
			benchValueBulk(b, kind, kinds[kind], flags)
		}
	}
}

// benchValueBulk measures the bulk answers (OFREP bulk serial and parallel, version 1 all flags) for a flag set of the
// given size whose flags have one kind of value.
func benchValueBulk(b *testing.B, kind, value string, flags int) {
	b.Helper()

	const (
		flagBody = `{"context":{"targetingKey":"user-1","tier":"vip"}}`
		allBody  = `{"evaluationContext":{"key":"user-1","custom":{"tier":"vip"}}}`
	)

	name := kind + "/flags=" + strconv.Itoa(flags)

	b.Run("ofrep-bulk/"+name, func(b *testing.B) {
		bulk := newValueRoutes(b, flags, value)
		lean := newLeanRequest(b, http.MethodPost, "/ofrep/v1/evaluate/flags", flagBody, "")

		b.ReportAllocs()

		for b.Loop() {
			var err error

			bulk.status, err = lean.call(bulk.ofrep.BulkEvaluate)
			if err != nil {
				require.NoError(b, err)
			}
		}

		require.Equal(b, http.StatusOK, bulk.status)
	})

	b.Run("ofrep-bulk-parallel/"+name, func(b *testing.B) {
		bulk := newValueRoutes(b, flags, value)

		source := requestSource(func() *leanRequest {
			return newLeanRequest(b, http.MethodPost, "/ofrep/v1/evaluate/flags", flagBody, "")
		})

		var failures atomic.Int64

		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			lean := source()

			for pb.Next() {
				err := bulk.ofrep.BulkEvaluate(lean.prepare())
				if err != nil || lean.sink.status != http.StatusOK {
					failures.Add(1)
				}
			}
		})
		require.Zero(b, failures.Load(), "the failed bulk evaluations")
	})

	b.Run("v1-allflags/"+name, func(b *testing.B) {
		bulk := newValueRoutes(b, flags, value)
		lean := newLeanRequest(b, http.MethodPost, "/v1/allflags", allBody, "")

		b.ReportAllocs()

		for b.Loop() {
			var err error

			bulk.status, err = lean.call(bulk.all.Handler)
			if err != nil {
				require.NoError(b, err)
			}
		}

		require.Equal(b, http.StatusOK, bulk.status)
	})
}

// hotPath is what a request does before its handler runs the evaluation: it authenticates the key (the flag set is
// resolved once and handed to the handler) and evaluates one flag.
type hotPath struct {
	resolver service.FlagSetResolver
}

func (h hotPath) authenticate(tb testing.TB) {
	tb.Helper()

	_, err := h.resolver.FlagSet(tenantKey)
	require.NoError(tb, err)
}

// evaluate uses a flag that does not track its events: the evaluation of a tracked flag makes an event for the
// exporters of the core, which would add the cost of the event to the measure.
func (h hotPath) evaluate(tb testing.TB) {
	tb.Helper()

	flagSet, err := h.resolver.FlagSet(tenantKey)
	require.NoError(tb, err)

	evalCtx := ffcontext.NewEvaluationContext("user-1")
	_, err = flagSet.RawVariation(context.Background(), "untracked-flag", evalCtx, nil)
	require.NoError(tb, err)
}

func newHotPath(tb testing.TB) hotPath {
	tb.Helper()

	return hotPath{resolver: corehttp.NewAdapter(newV2(tb).core)}
}

func BenchmarkKeyedFlagSetLookup(b *testing.B) {
	path := newHotPath(b)

	b.ReportAllocs()

	for b.Loop() {
		path.authenticate(b)
	}
}

func BenchmarkSingleEvaluation(b *testing.B) {
	path := newHotPath(b)

	b.ReportAllocs()

	for b.Loop() {
		path.evaluate(b)
	}
}

// BenchmarkAllFlags_Handler measures the version 1 all flags answer through the handler for a flag set of 100 and of
// 1000 flags whose values are booleans (the common mix), serial and from all the cores. It reports; there is no
// assertion on the numbers.
func BenchmarkAllFlags_Handler(b *testing.B) {
	const allBody = `{"evaluationContext":{"key":"user-1","custom":{"tier":"vip"}}}`

	value := valueKinds()["boolean"]

	for _, flags := range []int{100, 1000} {
		name := "flags=" + strconv.Itoa(flags)

		b.Run(name+"/serial", func(b *testing.B) {
			routes := newValueRoutes(b, flags, value)
			lean := newLeanRequest(b, http.MethodPost, "/v1/allflags", allBody, "")

			b.ReportAllocs()

			for b.Loop() {
				var err error

				routes.status, err = lean.call(routes.all.Handler)
				if err != nil {
					require.NoError(b, err)
				}
			}

			require.Equal(b, http.StatusOK, routes.status)
		})

		b.Run(name+"/parallel", func(b *testing.B) {
			routes := newValueRoutes(b, flags, value)

			source := requestSource(func() *leanRequest {
				return newLeanRequest(b, http.MethodPost, "/v1/allflags", allBody, "")
			})

			var failures atomic.Int64

			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				lean := source()

				for pb.Next() {
					err := routes.all.Handler(lean.prepare())
					if err != nil || lean.sink.status != http.StatusOK {
						failures.Add(1)
					}
				}
			})
			require.Zero(b, failures.Load(), "the failed all flags answers")
		})
	}
}
