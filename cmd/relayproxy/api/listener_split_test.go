package api_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/api"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/model"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service/stream"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/testdata/mock"
	"github.com/blackbirdworks/semaphore/testhelpers"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	requestIDHeader  = "X-Request-ID"
	livezPath        = "/livez"
	readyzPath       = "/readyz"
	startupzPath     = "/startupz"
	routeFlagChange  = "GET /v1/flag/change"
	notServedMessage = "The ops listener is not configured: the main listener serves the client APIs only, the ops " +
		"endpoints are not served (define a listener with the role ops to serve them)"
	settingNeedsOps   = "A setting needs the ops listener and none is configured, so it has no effect"
	decideOwnerOfPath = "decide: client SDK API (main port) or ops"
)

// clientRoutes are the routes of the main listener: what a client SDK (GO Feature Flag or OFREP) calls.
func clientRoutes() []string {
	return []string{
		"GET /stream/v1/sse/flag/change",
		"GET /stream/v1/ws/flag/change",
		routeFlagChange,
		"GET /ws/v1/flag/change",
		"POST /ofrep/v1/evaluate/flags",
		"POST /ofrep/v1/evaluate/flags/{key}",
		"POST /v1/allflags",
		"POST /v1/data/collector",
		"POST /v1/feature/{flag_key}/eval",
		"POST /v1/flag/configuration",
	}
}

// opsRoutes are the routes of the ops listener: everything that is not a client SDK call.
func opsRoutes() []string {
	return []string{
		"GET /debug/pprof/",
		"GET /health",
		"GET /info",
		"GET /livez",
		"GET /metrics",
		"GET /openfeature/v0/manifest",
		"GET /readyz",
		"GET /startupz",
		"POST /admin/v1/flags/validate",
		"POST /admin/v1/retriever/refresh",
	}
}

// opsPaths are the paths that only the ops listener serves, one request each.
func opsPaths() []string {
	return []string{
		"/admin/v1/retriever/refresh",
		"/admin/v1/flags/validate",
		healthPath,
		info,
		metricsPath,
		livezPath,
		readyzPath,
		startupzPath,
		"/debug/pprof/",
		"/debug/pprof/heap",
		"/swagger/index.html",
		"/swagger/openapi.json",
		"/openfeature/v0/manifest",
	}
}

// listenerServer is a server that has every optional endpoint on: the keys make the endpoints that need one answer
// 401, so that no request opens a stream.
func listenerServer(t *testing.T, opsPort int, logger *slog.Logger) api.Server {
	t.Helper()

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	conf := testConfig(t)
	conf.settings.MonitoringPort = opsPort
	conf.settings.Pprof = true
	conf.settings.Swagger = true
	conf.keys = mock.Keys{Evaluation: []string{"eval-key"}, Admin: []string{"admin-key"}}
	conf.flags = newDefaultFlags(t, nil)

	return newTestServer(t, conf, &service.Services{
		Metrics:          metrics,
		WebsocketService: stream.NewWebsocketService(),
		MonitoringService: &probeService{
			mock.MockMonitoringService{HealthResponse: model.HealthResponse{Initialized: true}},
		},
	}, logger)
}

// answer is what a handler says to a request.
type answer struct {
	headers http.Header
	body    string
	status  int
}

func ask(t *testing.T, handler http.Handler, method, target string) answer {
	t.Helper()

	req := httptest.NewRequestWithContext(t.Context(), method, target, http.NoBody)
	req.Header.Set("Content-Type", "application/json")

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	body, err := io.ReadAll(rec.Body)
	require.NoError(t, err)

	headers := rec.Header().Clone()
	headers.Del(requestIDHeader)

	return answer{status: rec.Code, body: string(body), headers: headers}
}

// concretePath gives a value to the parameters of a path template.
func concretePath(route string) string {
	out := route

	for {
		start := strings.IndexByte(out, '{')
		if start < 0 {
			return out
		}

		end := strings.IndexByte(out, '}')
		out = out[:start] + "some-key" + out[end+1:]
	}
}

// served is the set of the documented routes (method and path template) that the handler serves: the routes whose
// answer is not the answer to an unknown path.
func served(t *testing.T, handler http.Handler) []string {
	t.Helper()

	unknown := ask(t, handler, http.MethodGet, "/nope")

	var out []string

	for path, item := range api.OpenAPI().Paths {
		for method, op := range map[string]*huma.Operation{
			http.MethodGet: item.Get, http.MethodPost: item.Post, http.MethodPut: item.Put,
			http.MethodDelete: item.Delete, http.MethodPatch: item.Patch,
		} {
			if op == nil {
				continue
			}

			got := ask(t, handler, method, concretePath(path))
			if got.status != unknown.status || got.body != unknown.body {
				out = append(out, method+" "+path)
			}
		}
	}

	slices.Sort(out)

	return out
}

// TestServer_ListenerRoutes is the guard of the split: the main listener serves the client SDK APIs and nothing
// else, the ops listener serves the rest, and no route is served by both. A route that is added without a place
// fails here: decide whether it is a client SDK API (main port) or an ops endpoint.
func TestServer_ListenerRoutes(t *testing.T) {
	t.Parallel()

	srv := listenerServer(t, 1, newTestLogger(t).Slog)
	mainServed := served(t, srv.Handler())
	opsServed := served(t, srv.OpsHandler())

	tests := []struct {
		name   string
		served []string
		want   []string
	}{
		{name: "main listener", served: mainServed, want: clientRoutes()},
		{name: "ops listener", served: opsServed, want: opsRoutes()},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.served, decideOwnerOfPath)
		})
	}

	t.Run("no route is on both listeners", func(t *testing.T) {
		t.Parallel()

		for _, route := range mainServed {
			assert.NotContains(t, opsServed, route, decideOwnerOfPath)
		}
	})

	t.Run("every documented route has a listener", func(t *testing.T) {
		t.Parallel()

		documented := len(mainServed) + len(opsServed)

		count := 0

		for _, item := range api.OpenAPI().Paths {
			for _, op := range []*huma.Operation{item.Get, item.Post, item.Put, item.Delete, item.Patch} {
				if op != nil {
					count++
				}
			}
		}

		assert.Equal(t, count, documented, decideOwnerOfPath)
	})
}

// TestServer_NoOpsListener checks that a relay without an ops port serves none of the ops endpoints: each answers
// like a path nobody serves.
func TestServer_NoOpsListener(t *testing.T) {
	t.Parallel()

	srv := listenerServer(t, 0, newTestLogger(t).Slog)
	require.Nil(t, srv.OpsHandler())

	unknown := ask(t, srv.Handler(), http.MethodGet, "/nope")
	require.Equal(t, http.StatusNotFound, unknown.status)

	for _, path := range opsPaths() {
		for _, method := range []string{http.MethodGet, http.MethodPost} {
			t.Run(method+" "+path, func(t *testing.T) {
				t.Parallel()

				got := ask(t, srv.Handler(), method, path)
				assert.Equal(t, unknown.status, got.status)
				assert.Equal(t, unknown.body, got.body)
				assert.Equal(t, unknown.headers, got.headers)
			})
		}
	}
}

// TestServer_OpsListener checks the split of a relay with both listeners: an ops endpoint is served by the ops
// listener and unknown on the main one, a client endpoint is served by the main listener and unknown on the ops one.
func TestServer_OpsListener(t *testing.T) {
	t.Parallel()

	srv := listenerServer(t, 1, newTestLogger(t).Slog)
	mainUnknown := ask(t, srv.Handler(), http.MethodGet, "/nope")
	opsUnknown := ask(t, srv.OpsHandler(), http.MethodGet, "/nope")

	tests := []struct {
		name       string
		method     string
		path       string
		wantStatus int
		// onOps says that the ops listener serves the path.
		onOps bool
	}{
		{name: "health", method: http.MethodGet, path: healthPath, wantStatus: http.StatusOK, onOps: true},
		{name: "info", method: http.MethodGet, path: "/info", wantStatus: http.StatusOK, onOps: true},
		{name: "metrics", method: http.MethodGet, path: "/metrics", wantStatus: http.StatusOK, onOps: true},
		{name: "livez", method: http.MethodGet, path: livezPath, wantStatus: http.StatusOK, onOps: true},
		{
			name: "readyz", method: http.MethodGet, path: readyzPath, wantStatus: http.StatusServiceUnavailable,
			onOps: true,
		},
		{name: "startupz", method: http.MethodGet, path: startupzPath, wantStatus: http.StatusOK, onOps: true},
		{name: "pprof", method: http.MethodGet, path: "/debug/pprof/heap", wantStatus: http.StatusOK, onOps: true},
		{name: "swagger", method: http.MethodGet, path: swaggerOpenapiJSON, wantStatus: http.StatusOK, onOps: true},
		{
			name: "admin refresh needs the admin key", method: http.MethodPost, path: adminV1Retriever,
			wantStatus: http.StatusUnauthorized, onOps: true,
		},
		{
			name: "admin validate needs the admin key", method: http.MethodPost, path: adminV1Flags,
			wantStatus: http.StatusUnauthorized, onOps: true,
		},
		{
			name: "manifest needs a key", method: http.MethodGet, path: openfeatureV0Manifest,
			wantStatus: http.StatusUnauthorized, onOps: true,
		},
		{
			name: "ofrep bulk", method: http.MethodPost, path: "/ofrep/v1/evaluate/flags",
			wantStatus: http.StatusUnauthorized,
		},
		{
			name: "ofrep single", method: http.MethodPost, path: ofrepEvaluateTestFlag,
			wantStatus: http.StatusUnauthorized,
		},
		{name: "allflags", method: http.MethodPost, path: v1Allflags, wantStatus: http.StatusUnauthorized},
		{name: "eval", method: http.MethodPost, path: v1FeatureTest, wantStatus: http.StatusUnauthorized},
		{name: "flag change", method: http.MethodGet, path: v1FlagChange, wantStatus: http.StatusUnauthorized},
		{
			name: "flag configuration", method: http.MethodPost, path: v1FlagConfiguration,
			wantStatus: http.StatusUnauthorized,
		},
		{name: "collector", method: http.MethodPost, path: v1DataCollector, wantStatus: http.StatusUnauthorized},
		{name: "sse", method: http.MethodGet, path: streamV1Sse, wantStatus: http.StatusUnauthorized},
		{name: "websocket", method: http.MethodGet, path: streamV1Ws, wantStatus: http.StatusUnauthorized},
		{
			name:       "legacy websocket",
			method:     http.MethodGet,
			path:       "/ws/v1/flag/change",
			wantStatus: http.StatusUnauthorized,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			owner, owned, other, otherUnknown := srv.Handler(), mainUnknown, srv.OpsHandler(), opsUnknown
			if tt.onOps {
				owner, owned, other, otherUnknown = srv.OpsHandler(), opsUnknown, srv.Handler(), mainUnknown
			}

			got := ask(t, owner, tt.method, tt.path)
			assert.Equal(t, tt.wantStatus, got.status, got.body)
			assert.NotEqual(t, owned.body, got.body, "the owner serves the path")

			elsewhere := ask(t, other, tt.method, tt.path)
			assert.Equal(t, otherUnknown.status, elsewhere.status)
			assert.Equal(t, otherUnknown.body, elsewhere.body)
		})
	}
}

// TestServer_StartLog checks what the start says about the ops listener: one INFO line naming what is not served when
// there is none, and a warning for a setting that needs it.
func TestServer_StartLog(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		wantWarnings []string
		wantNotice   int
		opsPort      bool
	}{
		{
			name: "no ops listener", wantNotice: 1,
			wantWarnings: []string{"the profiler (server.ops.pprof.enabled)", "the API documents (swagger)"},
		},
		{name: "an ops listener", opsPort: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logger, logs := slogutil.NewObserver(slog.LevelInfo)
			listener, port := testhelpers.ListenLocal(t)
			conf := testConfig(t)
			conf.settings.Port = port
			conf.settings.Pprof = true
			conf.settings.Swagger = true
			conf.flags = newDefaultFlags(t, nil)

			opts := []api.Option{api.WithListener(listener)}

			if tt.opsPort {
				opsOption, _ := withOps(t, conf)
				opts = append(opts, opsOption)
			}

			srv := newTestServer(t, conf, &service.Services{Metrics: &metric.Metrics{}}, logger, opts...)
			go srv.StartWithContext(context.Background())

			t.Cleanup(func() { srv.Stop(context.Background()) })

			require.Eventually(t, func() bool {
				return logs.FilterMessage("Starting semaphore relay proxy ...").Len() == 1
			}, 10*time.Second, 20*time.Millisecond)

			notices := logs.FilterMessage(notServedMessage)
			assert.Equal(t, tt.wantNotice, notices.Len())

			if tt.wantNotice > 0 {
				entry := notices.All()[0]
				assert.Equal(t, slog.LevelInfo, entry.Level)

				for _, endpoint := range []string{"/admin/v1/*", healthPath, "/info", "/metrics", readyzPath, "/swagger/*"} {
					assert.Contains(t, entry.ContextMap()["notServed"], endpoint)
				}
			}

			warned := make([]string, 0, len(tt.wantWarnings))

			for _, entry := range logs.FilterMessage(settingNeedsOps).All() {
				assert.Equal(t, slog.LevelWarn, entry.Level)

				warned = append(warned, fmt.Sprint(entry.ContextMap()["setting"]))
			}

			assert.ElementsMatch(t, tt.wantWarnings, warned)
		})
	}
}
