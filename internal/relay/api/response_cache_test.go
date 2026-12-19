package api_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/danielgtaylor/huma/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/internal/relay/testdata/mock"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	noStorePrivate = "private, no-store"
	flagKeyPlace   = "{flagKey}"
)

// cacheServer serves the handlers of a relay proxy (no listener of its own): the main listener and the ops listener.
type cacheServer struct {
	server *api.Server
	main   *httptest.Server
	ops    *httptest.Server
}

func newCacheServer(t *testing.T, keys mock.Keys) cacheServer {
	t.Helper()

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	logger, _ := slogutil.NewObserver(0)
	conf := testConfig(t)
	conf.flags = newDefaultFlags(t, nil)
	conf.keys = keys
	conf.settings.MonitoringPort = 1
	conf.settings.Swagger = true

	sse := stream.NewSSEBroker()
	ws := stream.NewWebsocketBroker()

	t.Cleanup(func() { _ = sse.Close(context.Background()) })
	t.Cleanup(func() { _ = ws.Close(context.Background()) })

	srv := newTestServer(t, conf, &service.Services{Metrics: metrics, SSEService: sse, WebsocketService: ws}, logger)

	main := httptest.NewServer(srv.Handler())
	t.Cleanup(main.Close)

	ops := httptest.NewServer(srv.OpsHandler())
	t.Cleanup(ops.Close)

	return cacheServer{server: &srv, main: main, ops: ops}
}

// keyedPaths are the paths of the operations that the OpenAPI document gives a security requirement: the routes that a
// key may protect. The document is generated from the registered operations, so a new route is in it.
func keyedPaths(t *testing.T) map[string]bool {
	t.Helper()

	doc, err := api.OpenAPI()
	require.NoError(t, err)

	paths := map[string]bool{}

	for path, item := range doc.Paths {
		for _, op := range []*huma.Operation{item.Get, item.Post} {
			if op != nil && len(op.Security) > 0 {
				paths[shape(path)] = true
			}
		}
	}

	return paths
}

// request sends the request of a route, with the credential of the form, and returns the answer with its body read
// (a stream: the headers only).
func request(t *testing.T, base, pattern, body string, headers map[string]string) *http.Response {
	t.Helper()

	method, path := splitPattern(pattern)
	path = strings.ReplaceAll(strings.ReplaceAll(path, flagKeyPlace, "test-flag"), "{$}", "")

	var reader io.Reader
	if method == http.MethodPost {
		reader = strings.NewReader(body)
	}

	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)

	req, err := http.NewRequestWithContext(ctx, method, base+path, reader)
	require.NoError(t, err)

	req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

	for k, v := range headers {
		req.Header.Set(k, v)
	}

	resp, err := testclient.New(t).Do(req)
	require.NoError(t, err)

	t.Cleanup(func() { _ = resp.Body.Close() })

	return resp
}

// splitPattern splits the pattern of a route into its method (GET for a route of any method) and its path.
func splitPattern(pattern string) (string, string) {
	method, path, found := strings.Cut(pattern, " ")
	if !found {
		return http.MethodGet, pattern
	}

	return method, path
}

var pathParameter = regexp.MustCompile(`\{[^}]*\}`)

// shape is a path without the names of its parameters: the router and the OpenAPI document name them differently.
func shape(path string) string { return pathParameter.ReplaceAllString(path, "{}") }

// varyTokens are the header names that Vary lists, in the lower case.
func varyTokens(h http.Header) []string {
	var out []string

	for _, line := range h.Values("Vary") {
		for token := range strings.SplitSeq(line, ",") {
			out = append(out, strings.ToLower(strings.TrimSpace(token)))
		}
	}

	return out
}

// TestServer_ProtectedAnswersCarryCacheHeaders walks every route that the relay serves (the routes of the routers, not a
// list of the test) and checks the cache headers of the answer, whatever its status, for each way to send a key. A
// route that a key protects (it has a security requirement in the OpenAPI document) that serves an answer without them
// fails the walk, and so does a route that a key protects and no listener serves.
func TestServer_ProtectedAnswersCarryCacheHeaders(t *testing.T) {
	t.Parallel()

	keyed := mock.Keys{Evaluation: []string{fixtureEvalKey}, Admin: []string{fixtureAdminKey}}
	type form struct {
		headers map[string]string
		// adminHeaders are the credential of the admin API, which has its own keys.
		adminHeaders map[string]string
	}

	forms := map[string]form{
		"X-API-Key": {
			headers:      map[string]string{"X-API-Key": fixtureEvalKey},
			adminHeaders: map[string]string{"X-API-Key": fixtureAdminKey},
		},
		"bearer": {
			headers:      map[string]string{protocol.HeaderAuthorization: protocol.BearerPrefix + fixtureEvalKey},
			adminHeaders: map[string]string{protocol.HeaderAuthorization: protocol.BearerPrefix + fixtureAdminKey},
		},
		"a wrong key": {
			headers:      map[string]string{"X-API-Key": fixtureAdminKey},
			adminHeaders: map[string]string{"X-API-Key": fixtureEvalKey},
		},
		"no key": {},
	}

	tests := []struct {
		name string
		keys mock.Keys
		form string
		// wantStore is whether an answer of the main listener is "private, no-store": a request that carries a key always,
		// a request without one when keys are required; no key at all and no key sent is a public answer. The routes
		// of the ops listener that a key protects are always "private, no-store".
		wantStore bool
	}{
		{name: "keys required, X-API-Key", keys: keyed, form: "X-API-Key", wantStore: true},
		{name: "keys required, bearer", keys: keyed, form: "bearer", wantStore: true},
		{name: "keys required, a wrong key", keys: keyed, form: "a wrong key", wantStore: true},
		{name: "keys required, no key", keys: keyed, form: "no key", wantStore: true},
		{name: "no keys, X-API-Key", keys: mock.Keys{}, form: "X-API-Key", wantStore: true},
		{name: "no keys, bearer", keys: mock.Keys{}, form: "bearer", wantStore: true},
		{name: "no keys, no key: a public answer", keys: mock.Keys{}, form: "no key", wantStore: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := newCacheServer(t, tt.keys)
			protected := keyedPaths(t)
			routes := srv.server.Routes()
			f := forms[tt.form]

			// every route that a key protects is served by a listener
			served := map[string]bool{}

			for _, pattern := range slices.Concat(routes.Main, routes.Ops) {
				_, path := splitPattern(pattern)
				served[shape(path)] = true
			}

			for path := range protected {
				assert.True(t, served[path], "the route %s is protected by a key and no listener serves it", path)
			}

			check := func(t *testing.T, base string, patterns []string, headersOf func(string) map[string]string, onlyProtected, wantStore bool) {
				t.Helper()

				for _, pattern := range patterns {
					_, path := splitPattern(pattern)
					if onlyProtected && !protected[shape(path)] {
						continue
					}

					resp := request(t, base, pattern, flagBody, headersOf(path))
					got := resp.Header
					label := pattern + " -> " + resp.Status

					assert.Contains(t, varyTokens(got), "authorization", label)
					assert.Contains(t, varyTokens(got), "x-api-key", label)

					cacheControl := got.Get("Cache-Control")

					switch {
					case path == streamV1Sse && resp.StatusCode == http.StatusOK:
						// the event stream keeps what the protocol asks for
						assert.Equal(t, "no-cache", cacheControl, label)
					case wantStore:
						assert.Contains(t, cacheControl, "no-store", label)
					case slices.Contains([]string{"/livez", "/readyz", "/startupz"}, path):
						// the probes send no-store whoever asks
					default:
						assert.Empty(t, cacheControl, "a public answer stays cacheable: "+label)
					}
				}
			}

			t.Run("main listener", func(t *testing.T) {
				check(t, srv.main.URL, routes.Main, func(string) map[string]string { return f.headers }, false, tt.wantStore)
			})

			t.Run("ops listener", func(t *testing.T) {
				check(t, srv.ops.URL, routes.Ops, func(path string) map[string]string {
					if api.IsAdminPath(path) {
						return f.adminHeaders
					}

					return f.headers
				}, true, true)
			})
		})
	}
}

// TestServer_NotModifiedKeepsTheValidatorAndCarriesCacheHeaders: the 304 of a conditional route carries the cache
// headers like the 200 it stands for, and the ETag and If-None-Match behaviour is what it was.
func TestServer_NotModifiedKeepsTheValidatorAndCarriesCacheHeaders(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		method string
		path   string
		body   string
	}{
		{name: "flag change", method: http.MethodGet, path: v1FlagChange},
		{name: "flag configuration", method: http.MethodPost, path: v1FlagConfiguration, body: "{}"},
		{
			name: "OFREP bulk evaluation", method: http.MethodPost, path: "/ofrep/v1/evaluate/flags",
			body: `{"context":{"targetingKey":"user-1"}}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := newCacheServer(t, mock.Keys{Evaluation: []string{fixtureEvalKey}, Admin: []string{fixtureAdminKey}})
			headers := map[string]string{"X-API-Key": fixtureEvalKey}
			pattern := tt.method + " " + tt.path

			first := request(t, srv.main.URL, pattern, tt.body, headers)
			require.Equal(t, http.StatusOK, first.StatusCode)

			etag := first.Header.Get("ETag")
			require.NotEmpty(t, etag)
			assert.Equal(t, noStorePrivate, first.Header.Get("Cache-Control"))

			headers[protocol.HeaderIfNoneMatch] = etag
			second := request(t, srv.main.URL, pattern, tt.body, headers)

			assert.Equal(t, http.StatusNotModified, second.StatusCode)
			assert.Equal(t, etag, second.Header.Get("ETag"))
			assert.Equal(t, noStorePrivate, second.Header.Get("Cache-Control"))
			// the CORS layer adds Origin to the answers of the main listener
			assert.Subset(t, varyTokens(second.Header), []string{"authorization", "x-api-key"})
		})
	}
}
