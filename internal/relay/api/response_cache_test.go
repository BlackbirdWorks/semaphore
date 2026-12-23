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
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	privateNoStore = "private, no-store"
	flagKeyParam   = "{flagKey}"
)

// varyKeyed is the Vary of the answers of the main listener: the credential headers, then the Origin that its CORS
// layer adds to every answer.
const varyKeyed = "Authorization, X-API-Key, Origin"

var pathParameter = regexp.MustCompile(`\{[^}]*\}`)

// cacheServer serves the handlers of a relay proxy with no listener of its own: the main and the ops listener.
type cacheServer struct {
	main   *httptest.Server
	ops    *httptest.Server
	server api.Server
}

// cacheAnswer is what a route answered: the status and the headers (the body is read and closed).
type cacheAnswer struct {
	header http.Header
	status string
	code   int
}

// walk is one pass over the routes of a listener with the credential of a request.
type walk struct {
	headersOf func(path string) map[string]string
	// protected are the routes that a key protects (a security entry in the OpenAPI document)
	protected map[string]bool
	base      string
	patterns  []string
	// only limits the pass to the protected routes
	only bool
	// wantStore is whether an answer is "private, no-store"; false: a public answer, with no Cache-Control
	wantStore bool
}

func newCacheServer(t *testing.T, keys relaymock.Keys) cacheServer {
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
	wsBroker := stream.NewWebsocketBroker()

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = sse.Close(context.Background()) })
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = wsBroker.Close(context.Background()) })

	srv := newTestServer(
		t,
		conf,
		&service.Services{Metrics: metrics, SSEService: sse, WebsocketService: wsBroker},
		logger,
	)

	main := httptest.NewServer(srv.Handler())
	t.Cleanup(main.Close)

	ops := httptest.NewServer(srv.OpsHandler())
	t.Cleanup(ops.Close)

	return cacheServer{server: srv, main: main, ops: ops}
}

// shape is a path without the names of its parameters: the router and the OpenAPI document name them differently.
func shape(path string) string { return pathParameter.ReplaceAllString(path, "{}") }

// splitPattern splits the pattern of a route into its method (GET for a route of any method) and its path.
func splitPattern(pattern string) (string, string) {
	method, path, found := strings.Cut(pattern, " ")
	if !found {
		return http.MethodGet, pattern
	}

	return method, path
}

// protectedPaths are the paths of the operations that the OpenAPI document gives a security requirement: the routes
// that a key may protect. The document is generated from the registered operations, so a new route is in it.
func protectedPaths(t *testing.T) map[string]bool {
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

// askCache sends the request of a route and reads the answer (a stream: the headers only).
func askCache(t *testing.T, base, pattern, body string, headers map[string]string) cacheAnswer {
	t.Helper()

	method, path := splitPattern(pattern)
	path = strings.ReplaceAll(strings.ReplaceAll(path, flagKeyParam, "test-flag"), "{$}", "")

	var reader io.Reader
	if method == http.MethodPost {
		reader = strings.NewReader(body)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, method, base+path, reader)
	require.NoError(t, err)

	req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

	for k, v := range headers {
		req.Header.Set(k, v)
	}

	resp, err := testclient.New(t).Do(req)
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = resp.Body.Close() }()

	return cacheAnswer{header: resp.Header, status: resp.Status, code: resp.StatusCode}
}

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

// run asks every route of the pass and checks the cache headers of its answer, whatever its status.
func (w walk) run(t *testing.T) {
	t.Helper()

	for _, pattern := range w.patterns {
		_, path := splitPattern(pattern)
		if w.only && !w.protected[shape(path)] {
			continue
		}

		got := askCache(t, w.base, pattern, flagBody, w.headersOf(path))
		label := pattern + " -> " + got.status
		cacheControl := got.header.Get("Cache-Control")

		if api.IsHealthPath(path) {
			// no key protects the health and the probes (no security entry in the document): their answers are what
			// they were: no credential header in Vary (the CORS layer adds Origin), and the Cache-Control that the
			// probe itself sends (no-store for a probe, none for the health)
			assert.False(t, w.protected[shape(path)], label)
			assert.NotContains(t, varyTokens(got.header), "authorization", label)
			assert.NotContains(t, varyTokens(got.header), strings.ToLower(apiKeyHeader), label)
			assert.NotContains(t, cacheControl, "private", label)

			if path == "/health" {
				assert.Empty(t, cacheControl, label)
			}

			continue
		}

		assert.Contains(t, varyTokens(got.header), "authorization", label)
		assert.Contains(t, varyTokens(got.header), strings.ToLower(apiKeyHeader), label)

		switch {
		case path == streamV1Sse && got.code == http.StatusOK:
			// the event stream keeps no-cache and preserves private, no-store on protected responses
			if w.wantStore {
				assert.Contains(t, cacheControl, "private", label)
				assert.Contains(t, cacheControl, "no-store", label)
				assert.Contains(t, cacheControl, "no-cache", label)
			} else {
				assert.Equal(t, "no-cache", cacheControl, label)
			}
		case w.wantStore:
			assert.Contains(t, cacheControl, "no-store", label)
		default:
			assert.Empty(t, cacheControl, "a public answer stays cacheable: "+label)
		}
	}
}

// TestServer_ProtectedAnswersCarryCacheHeaders walks every route that the relay serves (the routes of the routers, not
// a list of the test) and checks the cache headers of the answer, whatever its status, for each way to send a key. A
// route that a key protects (it has a security requirement in the OpenAPI document) that serves an answer without
// them fails the walk, and so does a route that a key protects and no listener serves.
func TestServer_ProtectedAnswersCarryCacheHeaders(t *testing.T) {
	t.Parallel()

	keyed := relaymock.Keys{Evaluation: []string{fixtureEvalKey}, Admin: []string{fixtureAdminKey}}
	evalKey := map[string]string{apiKeyHeader: fixtureEvalKey}
	adminKey := map[string]string{apiKeyHeader: fixtureAdminKey}
	evalBearer := map[string]string{protocol.HeaderAuthorization: protocol.BearerPrefix + fixtureEvalKey}
	adminBearer := map[string]string{protocol.HeaderAuthorization: protocol.BearerPrefix + fixtureAdminKey}

	tests := []struct {
		client map[string]string
		admin  map[string]string
		name   string
		keys   relaymock.Keys
		// wantStore is whether an answer of the main listener is "private, no-store": a request that carries a key
		// always, a request without one when keys are required; no key at all and no key sent is a public answer. The
		// routes of the ops listener that a key protects are always "private, no-store".
		wantStore bool
	}{
		{name: "keys required, X-API-Key", keys: keyed, client: evalKey, admin: adminKey, wantStore: true},
		{name: "keys required, bearer", keys: keyed, client: evalBearer, admin: adminBearer, wantStore: true},
		{name: "keys required, a wrong key", keys: keyed, client: adminKey, admin: evalKey, wantStore: true},
		{name: "keys required, nothing sent", keys: keyed, wantStore: true},
		{name: "no keys, X-API-Key", keys: relaymock.Keys{}, client: evalKey, admin: adminKey, wantStore: true},
		{name: "no keys, bearer", keys: relaymock.Keys{}, client: evalBearer, admin: adminBearer, wantStore: true},
		{name: "no keys, nothing sent: a public answer", keys: relaymock.Keys{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := newCacheServer(t, tt.keys)
			protected := protectedPaths(t)
			routes := srv.server.Routes()
			served := map[string]bool{}

			for _, pattern := range slices.Concat(routes.Main, routes.Ops) {
				_, path := splitPattern(pattern)
				served[shape(path)] = true
			}

			for path := range protected {
				assert.True(t, served[path], "the route %s is protected by a key and no listener serves it", path)
			}

			main := walk{
				base: srv.main.URL, patterns: routes.Main, protected: protected, wantStore: tt.wantStore,
				headersOf: func(string) map[string]string { return tt.client },
			}
			ops := walk{
				base: srv.ops.URL, patterns: routes.Ops, protected: protected, only: true, wantStore: true,
				headersOf: func(path string) map[string]string {
					if api.IsAdminPath(path) {
						return tt.admin
					}

					return tt.client
				},
			}

			main.run(t)
			ops.run(t)
		})
	}
}

// TestServer_NotModifiedKeepsTheValidatorAndCarriesCacheHeaders: the 304 of a conditional route carries the cache
// headers like the 200 it stands for, and the ETag and If-None-Match behaviour is what it was.
func TestServer_NotModifiedKeepsTheValidatorAndCarriesCacheHeaders(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		pattern string
		body    string
	}{
		{name: "the flag change", pattern: http.MethodGet + " " + v1FlagChange},
		{name: "the flag configuration", pattern: http.MethodPost + " " + v1FlagConfiguration, body: "{}"},
		{
			name: "the OFREP bulk evaluation", pattern: http.MethodPost + " /ofrep/v1/evaluate/flags",
			body: `{"context":{"targetingKey":"user-1"}}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := newCacheServer(
				t,
				relaymock.Keys{Evaluation: []string{fixtureEvalKey}, Admin: []string{fixtureAdminKey}},
			)
			headers := map[string]string{apiKeyHeader: fixtureEvalKey}

			first := askCache(t, srv.main.URL, tt.pattern, tt.body, headers)
			require.Equal(t, http.StatusOK, first.code)

			etag := first.header.Get("ETag")
			require.NotEmpty(t, etag)
			assert.Equal(t, privateNoStore, first.header.Get("Cache-Control"))

			headers[protocol.HeaderIfNoneMatch] = etag
			second := askCache(t, srv.main.URL, tt.pattern, tt.body, headers)

			assert.Equal(t, http.StatusNotModified, second.code)
			assert.Equal(t, etag, second.header.Get("ETag"))
			assert.Equal(t, privateNoStore, second.header.Get("Cache-Control"))
			// the CORS layer adds Origin to the answers of the main listener
			assert.Subset(t, varyTokens(second.header), []string{"authorization", strings.ToLower(apiKeyHeader)})
		})
	}
}
