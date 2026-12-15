package api_test

import (
	"context"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/internal/relay/testdata/mock"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

const (
	exposeHeaders       = "Access-Control-Expose-Headers"
	allowMethods        = "Access-Control-Allow-Methods"
	allowHeaders        = "Access-Control-Allow-Headers"
	apiKeyHeader        = "X-API-Key"
	ifNoneMatch         = "If-None-Match"
	retryAfter          = "Retry-After"
	wantExposeList      = "ETag, Retry-After"
	nosniff             = "nosniff"
	headerNoSniff       = "X-Content-Type-Options"
	corsAskedHeaders    = "x-api-key,if-none-match,content-type"
	corsPreflightStatus = http.StatusNoContent
)

// corsServer is a server with both listeners (opsPort 1) or the main one only (opsPort 0), the evaluation key, the
// admin key, the profiler, the Swagger UI and the given stream limiter.
func corsServer(t *testing.T, opsPort int, limiter *stream.Limiter) *api.Server {
	t.Helper()

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	sse := stream.NewSSEBroker()
	t.Cleanup(func() { _ = sse.Close(context.Background()) })

	conf := testConfig(t)
	conf.settings.MonitoringPort = opsPort
	conf.settings.Pprof = true
	conf.settings.Swagger = true
	conf.keys = mock.Keys{Evaluation: []string{evalKey}, Admin: []string{adminKey}}
	conf.flags = newDefaultFlags(t, nil)

	srv := newTestServer(t, conf, &service.Services{
		Metrics:       metrics,
		SSEService:    sse,
		StreamLimiter: limiter,
		MonitoringService: &probeService{
			mock.MockMonitoringService{HealthResponse: model.HealthResponse{Initialized: true}},
		},
	}, newTestLogger(t).Slog)

	return &srv
}

// serve sends one request to the handler and returns the answer.
func serve(t *testing.T, handler http.Handler, method, path, body string, headers map[string]string) *http.Response {
	t.Helper()

	req := httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(body))
	for name, value := range headers {
		req.Header.Set(name, value)
	}

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	resp := rec.Result()
	_, err := io.Copy(io.Discard, resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	return resp
}

// grant is what an answer says to a browser.
type grant struct {
	status      int
	allowOrigin string
	expose      string
	retryAfter  string
	noSniff     string
}

func grantOf(resp *http.Response) grant {
	return grant{
		status:      resp.StatusCode,
		allowOrigin: resp.Header.Get(accessControlAllowOrigin),
		expose:      resp.Header.Get(exposeHeaders),
		retryAfter:  resp.Header.Get(retryAfter),
		noSniff:     resp.Header.Get(headerNoSniff),
	}
}

func browserHeaders(extra map[string]string) map[string]string {
	headers := map[string]string{protocol.HeaderOrigin: httpsExampleCom}
	maps.Copy(headers, extra)

	return headers
}

// A browser SDK reads ETag and Retry-After: every answer of the main listener that a script can see carries the
// grant and the list of the headers it may read, the refusals (401, 503) included, so that it sees the status and not
// an opaque network error.
func TestCORS_MainListenerExposesTheHeadersASDKReads(t *testing.T) {
	t.Parallel()

	capped := stream.NewLimiter(stream.WithMaxStreams(1), stream.WithReconnectWindow(time.Second, 3*time.Second))
	_, _, ok := capped.Acquire(t.Context(), stream.TransportSSE)
	require.True(t, ok)

	draining := stream.NewLimiter()
	require.NoError(t, draining.Drain(t.Context(), 0, nil))

	keyed := browserHeaders(map[string]string{apiKeyHeader: evalKey, protocol.HeaderContentType: protocol.MIMEApplicationJSON})

	tests := []struct {
		name    string
		limiter *stream.Limiter
		method  string
		path    string
		body    string
		headers map[string]string
		want    grant
	}{
		{
			name: "bulk evaluation", method: http.MethodPost, path: bulkPath, body: contextTargetingKeyUserOne,
			headers: keyed,
			want:    grant{status: http.StatusOK, allowOrigin: "*", expose: wantExposeList, noSniff: nosniff},
		},
		{
			name: "bulk evaluation without a key", method: http.MethodPost, path: bulkPath, body: contextTargetingKeyUserOne,
			headers: browserHeaders(nil),
			want:    grant{status: http.StatusUnauthorized, allowOrigin: "*", expose: wantExposeList, noSniff: nosniff},
		},
		{
			name: "stream over the cap", limiter: capped, method: http.MethodGet, path: streamV1Sse, headers: keyed,
			want: grant{
				status: http.StatusServiceUnavailable, allowOrigin: "*", expose: wantExposeList, noSniff: nosniff,
				retryAfter: "1",
			},
		},
		{
			name: "stream while draining", limiter: draining, method: http.MethodGet, path: streamV1Sse, headers: keyed,
			want: grant{
				status: http.StatusServiceUnavailable, allowOrigin: "*", expose: wantExposeList, noSniff: nosniff,
				retryAfter: "1",
			},
		},
		{
			name: "readiness, not ready", method: http.MethodGet, path: readyzPath, headers: browserHeaders(nil),
			want: grant{status: http.StatusServiceUnavailable, allowOrigin: "*", expose: wantExposeList, noSniff: nosniff},
		},
		{
			name: "health", method: http.MethodGet, path: healthPath, headers: browserHeaders(nil),
			want: grant{status: http.StatusOK, allowOrigin: "*", expose: wantExposeList, noSniff: nosniff},
		},
		{
			name: "preflight needs no expose list", method: http.MethodOptions, path: bulkPath,
			headers: browserHeaders(map[string]string{
				accessControlRequestMethod: http.MethodPost, accessControlRequestHeaders: corsAskedHeaders,
			}),
			want: grant{status: corsPreflightStatus, allowOrigin: "*", noSniff: nosniff},
		},
		{
			name: "no Origin, no grant", method: http.MethodPost, path: bulkPath, body: contextTargetingKeyUserOne,
			headers: map[string]string{apiKeyHeader: evalKey, protocol.HeaderContentType: protocol.MIMEApplicationJSON},
			want:    grant{status: http.StatusOK, noSniff: nosniff},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := corsServer(t, 1, tt.limiter)
			got := grantOf(serve(t, srv.Handler(), tt.method, tt.path, tt.body, tt.headers))

			if tt.want.retryAfter != "" {
				// the delay is the jittered one of the limiter: any whole number of seconds in its window
				assert.Regexp(t, `^[1-9][0-9]*$`, got.retryAfter)
				got.retryAfter = tt.want.retryAfter
			}

			assert.Equal(t, tt.want, got)
		})
	}
}

// The round trip of a browser client: it reads the ETag of a bulk evaluation, asks permission to send it back as
// If-None-Match, and gets the 304, which it can still read the ETag of.
func TestCORS_BrowserRoundTripOfTheETag(t *testing.T) {
	t.Parallel()

	handler := corsServer(t, 1, nil).Handler()
	keyed := browserHeaders(map[string]string{apiKeyHeader: evalKey, protocol.HeaderContentType: protocol.MIMEApplicationJSON})

	first := serve(t, handler, http.MethodPost, bulkPath, contextTargetingKeyUserOne, keyed)
	tag := first.Header.Get("ETag")
	require.NotEmpty(t, tag)
	assert.Contains(t, first.Header.Get(exposeHeaders), "ETag")

	preflight := serve(t, handler, http.MethodOptions, bulkPath, "", browserHeaders(map[string]string{
		accessControlRequestMethod: http.MethodPost, accessControlRequestHeaders: corsAskedHeaders,
	}))
	assert.Equal(t, corsPreflightStatus, preflight.StatusCode)
	assert.Equal(t, corsAskedHeaders, preflight.Header.Get(allowHeaders))

	again := serve(t, handler, http.MethodPost, bulkPath, contextTargetingKeyUserOne,
		browserHeaders(map[string]string{
			apiKeyHeader: evalKey, protocol.HeaderContentType: protocol.MIMEApplicationJSON, ifNoneMatch: tag,
		}))
	assert.Equal(t,
		grant{status: http.StatusNotModified, allowOrigin: "*", expose: wantExposeList, noSniff: nosniff},
		grantOf(again))
	assert.Equal(t, tag, again.Header.Get("ETag"))
}

// The ops listener has no CORS layer: no route of it answers a page of another origin with a grant, a preflight gets
// what the router gives any OPTIONS request, and a page can not read metrics, info or the profiler.
func TestCORS_OpsListenerGrantsNothing(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		method     string
		path       string
		headers    map[string]string
		wantStatus int
	}{
		{
			name: "admin with the key", method: http.MethodPost, path: adminV1Retriever,
			headers: map[string]string{apiKeyHeader: adminKey}, wantStatus: http.StatusOK,
		},
		{name: "admin without the key", method: http.MethodPost, path: adminV1Retriever, wantStatus: http.StatusUnauthorized},
		{name: "metrics", method: http.MethodGet, path: metricsPath, wantStatus: http.StatusOK},
		{name: "info", method: http.MethodGet, path: info, wantStatus: http.StatusOK},
		{name: "pprof index", method: http.MethodGet, path: debugPprof, wantStatus: http.StatusOK},
		{name: "swagger page", method: http.MethodGet, path: swaggerIndexHTML, wantStatus: http.StatusOK},
		{name: "swagger spec", method: http.MethodGet, path: swaggerOpenapiJSON, wantStatus: http.StatusOK},
		{name: "health", method: http.MethodGet, path: healthPath, wantStatus: http.StatusOK},
		{name: "readiness", method: http.MethodGet, path: readyzPath, wantStatus: http.StatusServiceUnavailable},
		{
			name: "preflight of metrics", method: http.MethodOptions, path: metricsPath,
			headers:    map[string]string{accessControlRequestMethod: http.MethodGet},
			wantStatus: http.StatusNotFound,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			handler := corsServer(t, 1, nil).OpsHandler()
			resp := serve(t, handler, tt.method, tt.path, "", browserHeaders(tt.headers))

			for name := range resp.Header {
				assert.False(t, strings.HasPrefix(name, "Access-Control-"), "header %s", name)
			}

			assert.NotContains(t, resp.Header.Values(vary), protocol.HeaderOrigin)
			assert.Equal(t, nosniff, resp.Header.Get(headerNoSniff))
			assert.Equal(t, tt.wantStatus, resp.StatusCode)
		})
	}
}

// An OPTIONS request with an Origin gets on the ops listener the answer that one without an Origin gets.
func TestCORS_OpsPreflightIsAPlainOptions(t *testing.T) {
	t.Parallel()

	handler := corsServer(t, 1, nil).OpsHandler()
	plain := serve(t, handler, http.MethodOptions, metricsPath, "", nil)
	preflight := serve(t, handler, http.MethodOptions, metricsPath, "", browserHeaders(map[string]string{
		accessControlRequestMethod: http.MethodGet,
	}))

	assert.Equal(t, plain.StatusCode, preflight.StatusCode)
	assert.Equal(t, plain.Header, preflight.Header)
}

// The Swagger UI of the ops listener calls it from its own origin: the spec it loads is a relative URL and the
// document advertises no server.
func TestCORS_SwaggerUIIsSameOrigin(t *testing.T) {
	t.Parallel()

	handler := corsServer(t, 1, nil).OpsHandler()

	page := serve(t, handler, http.MethodGet, swaggerIndexHTML, "", nil)
	require.Equal(t, http.StatusOK, page.StatusCode)

	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, swaggerIndexHTML, http.NoBody)
	handler.ServeHTTP(rec, req)

	html := rec.Body.String()
	assert.Contains(t, html, `"/swagger/openapi.json"`)
	assert.NotContains(t, html, "http://")
	assert.NotContains(t, html, "https://example")

	spec := httptest.NewRecorder()
	handler.ServeHTTP(spec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, swaggerOpenapiJSON, http.NoBody))
	assert.NotContains(t, spec.Body.String(), `"servers"`)
}

// Without an ops port the main listener serves no ops route: each is the unknown path, whatever the Origin, and none
// of them is a route that the grant of the main listener could cover.
func TestCORS_NoOpsPortServesNoOpsRoute(t *testing.T) {
	t.Parallel()

	srv := corsServer(t, 0, nil)
	unknown := serve(t, srv.Handler(), http.MethodGet, "/nope", "", browserHeaders(nil))
	require.Equal(t, http.StatusNotFound, unknown.StatusCode)
	assert.Nil(t, srv.OpsHandler())

	tests := []struct{ method, path string }{
		{http.MethodGet, metricsPath},
		{http.MethodGet, info},
		{http.MethodGet, debugPprof},
		{http.MethodGet, swaggerIndexHTML},
		{http.MethodGet, swaggerOpenapiJSON},
		{http.MethodPost, adminV1Retriever},
	}

	for _, tt := range tests {
		t.Run(tt.method+" "+tt.path, func(t *testing.T) {
			t.Parallel()

			resp := serve(t, srv.Handler(), tt.method, tt.path, "", browserHeaders(map[string]string{apiKeyHeader: adminKey}))
			assert.Equal(t, http.StatusNotFound, resp.StatusCode)
		})
	}
}
