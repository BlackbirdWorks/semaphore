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
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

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
	notServedMessage = "The ops listener is not configured: the main listener serves the client APIs, the health and " +
		"the probes only, the other ops endpoints are not served (define a listener with the role ops to serve them)"
	settingNeedsOps   = "A setting needs the ops listener and none is configured, so it has no effect"
	decideOwnerOfPath = "decide: client SDK API (main port) or ops"
	catchAll          = "/"
	heapPath          = "/debug/pprof/heap"
)

// clientRoutes are the routes of the main listener: what a client SDK (GO Feature Flag or OFREP) calls, the health
// and the probes (probes: the probe endpoints are served), and the route that answers 404 to everything else.
func clientRoutes(probes bool) []string {
	out := append(healthRoutes(probes), []string{
		catchAll,
		"GET /stream/v1/sse/flag/change",
		"GET /stream/v1/ws/flag/change",
		routeFlagChange,
		"GET /ws/v1/flag/change",
		"POST /ofrep/v1/evaluate/flags",
		"POST /ofrep/v1/evaluate/flags/{flagKey}",
		"POST /v1/allflags",
		"POST /v1/data/collector",
		"POST /v1/feature/{flagKey}/eval",
		"POST /v1/flag/configuration",
	}...)

	slices.Sort(out)

	return out
}

// healthRoutes are the routes that both listeners serve: the health, and the probes when they are served.
func healthRoutes(probes bool) []string {
	out := []string{"GET /health"}

	if probes {
		out = append(out, "GET /livez", "GET /readyz", "GET /startupz")
	}

	return out
}

// opsConfig is a configuration of the ops listener.
type opsConfig struct {
	pprof, swagger, probes, metrics bool
}

// opsRoutes are the routes of the ops listener for a configuration: everything that is not a client SDK call.
func opsRoutes(conf opsConfig) []string {
	out := []string{
		catchAll,
		"GET /info",
		"GET /openfeature/v0/manifest",
		"POST /admin/v1/flags/validate",
		"POST /admin/v1/retriever/refresh",
	}

	if conf.metrics {
		out = append(out, "GET /metrics")
	}

	out = append(out, healthRoutes(conf.probes)...)

	if conf.pprof {
		for _, name := range []string{
			"allocs", "block", "cmdline", "goroutine", "heap", "mutex", "profile", "symbol", "threadcreate", "trace",
		} {
			out = append(out, "GET /debug/pprof/"+name)
		}

		out = append(out, "GET /debug/pprof/{$}", "POST /debug/pprof/symbol")
	}

	if conf.swagger {
		out = append(out,
			"GET /swagger/{$}", "GET /swagger/index.html", "GET /swagger/openapi.json",
			"GET /swagger/openapi-3.0.json", "GET /swagger/openapi.yaml", "GET /swagger/openapi-3.0.yaml")
	}

	slices.Sort(out)

	return out
}

// opsPaths are the paths that only the ops listener serves, one request each: the health and the probes are not
// among them, the main listener serves them.
func opsPaths() []string {
	return []string{
		"/admin/v1/retriever/refresh",
		"/admin/v1/flags/validate",
		info,
		metricsPath,
		"/debug/pprof/",
		heapPath,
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

// routesServer is a server with an ops listener in a configuration.
func routesServer(t *testing.T, conf opsConfig) api.Server {
	t.Helper()

	metrics := &metric.Metrics{}
	if conf.metrics {
		var err error

		metrics, err = metric.NewMetrics()
		require.NoError(t, err)
	}

	var monitoring service.Monitoring = okMonitoring{}
	if conf.probes {
		monitoring = &probeService{mock.MockMonitoringService{HealthResponse: model.HealthResponse{Initialized: true}}}
	}

	cfg := testConfig(t)
	cfg.settings.MonitoringPort = 1
	cfg.settings.Pprof = conf.pprof
	cfg.settings.Swagger = conf.swagger
	cfg.flags = newDefaultFlags(t, nil)

	return newTestServer(t, cfg, &service.Services{
		Metrics: metrics, WebsocketService: stream.NewWebsocketService(), MonitoringService: monitoring,
	}, newTestLogger(t).Slog)
}

// documentedRoutes are the operations of the OpenAPI document, as routes of a mux with the names of the parameters
// and the end of a directory pattern removed.
func documentedRoutes() []string {
	var out []string

	for path, item := range api.OpenAPI().Paths {
		for method, op := range map[string]*huma.Operation{
			http.MethodGet: item.Get, http.MethodPost: item.Post, http.MethodPut: item.Put,
			http.MethodDelete: item.Delete, http.MethodPatch: item.Patch,
		} {
			if op != nil {
				out = append(out, method+" "+normalizeRoute(path))
			}
		}
	}

	slices.Sort(out)

	return out
}

// normalizeRoute drops the names of the parameters of a path, and the end of a pattern that matches a directory only.
func normalizeRoute(route string) string {
	var out strings.Builder

	for rest := strings.ReplaceAll(route, "/{$}", "/"); rest != ""; {
		start := strings.IndexByte(rest, '{')
		if start < 0 {
			out.WriteString(rest)

			break
		}

		end := strings.IndexByte(rest, '}')
		out.WriteString(rest[:start])
		out.WriteString("{}")

		rest = rest[end+1:]
	}

	return out.String()
}

// TestServer_ListenerRoutes is the guard of the split. Every route of a listener is recorded where it is registered
// (the ones that huma registers included), so the guard reads what the routers hold, not a list of documents: the main
// listener holds the client SDK APIs and nothing else, the ops listener the rest for its configuration, and no route
// is on both. A route that is added without a place fails here: decide whether it is a client SDK API (main port) or
// an ops endpoint.
func TestServer_ListenerRoutes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		conf opsConfig
	}{
		{name: "everything on", conf: opsConfig{pprof: true, swagger: true, probes: true, metrics: true}},
		{name: "nothing optional", conf: opsConfig{}},
		{name: "pprof only", conf: opsConfig{pprof: true}},
		{name: "swagger only", conf: opsConfig{swagger: true}},
		{name: "probes only", conf: opsConfig{probes: true}},
		{name: "metrics only", conf: opsConfig{metrics: true}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := routesServer(t, tt.conf)
			got := srv.Routes()

			assert.Equal(t, clientRoutes(tt.conf.probes), got.Main, decideOwnerOfPath)
			assert.Equal(t, opsRoutes(tt.conf), got.Ops, decideOwnerOfPath)

			// the routes of both listeners are the catch-all and the health and the probes, nothing else: any other
			// route that both hold has no owner.
			var shared []string

			for _, route := range got.Main {
				if slices.Contains(got.Ops, route) {
					shared = append(shared, route)
				}
			}

			allowed := append([]string{catchAll}, healthRoutes(tt.conf.probes)...)
			assert.ElementsMatch(t, allowed, shared, decideOwnerOfPath)
		})
	}

	t.Run("every documented operation has a listener", func(t *testing.T) {
		t.Parallel()

		srv := routesServer(t, opsConfig{pprof: true, swagger: true, probes: true, metrics: true})
		got := srv.Routes()

		held := make([]string, 0, len(got.Main)+len(got.Ops))

		for _, route := range append(got.Main, got.Ops...) {
			held = append(held, normalizeRoute(route))
		}

		for _, route := range documentedRoutes() {
			assert.Contains(t, held, route, decideOwnerOfPath)
		}
	})

	t.Run("no ops listener holds no ops route", func(t *testing.T) {
		t.Parallel()

		srv := listenerServer(t, 0, newTestLogger(t).Slog)
		got := srv.Routes()

		assert.Equal(t, clientRoutes(true), got.Main, decideOwnerOfPath)
		assert.Empty(t, got.Ops)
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

// TestServer_NoOpsListenerHealth checks that a relay without an ops port still serves the health and the probes on the
// main listener.
func TestServer_NoOpsListenerHealth(t *testing.T) {
	t.Parallel()

	srv := listenerServer(t, 0, newTestLogger(t).Slog)
	unknown := ask(t, srv.Handler(), http.MethodGet, "/nope")

	tests := []struct {
		path       string
		wantStatus int
	}{
		{path: healthPath, wantStatus: http.StatusOK},
		{path: livezPath, wantStatus: http.StatusOK},
		{path: readyzPath, wantStatus: http.StatusServiceUnavailable},
		{path: startupzPath, wantStatus: http.StatusOK},
	}

	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) {
			t.Parallel()

			got := ask(t, srv.Handler(), http.MethodGet, tt.path)
			assert.Equal(t, tt.wantStatus, got.status, got.body)
			assert.NotEqual(t, unknown.body, got.body)
		})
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
		// both says that the main listener serves it too, with the same answer.
		both bool
	}{
		{
			name:       "health check",
			method:     http.MethodGet,
			path:       healthPath,
			wantStatus: http.StatusOK,
			onOps:      true,
			both:       true,
		},
		{name: "info", method: http.MethodGet, path: "/info", wantStatus: http.StatusOK, onOps: true},
		{name: "metrics", method: http.MethodGet, path: "/metrics", wantStatus: http.StatusOK, onOps: true},
		{
			name:       "live probe",
			method:     http.MethodGet,
			path:       livezPath,
			wantStatus: http.StatusOK,
			onOps:      true,
			both:       true,
		},
		{
			name: "ready probe", method: http.MethodGet, path: readyzPath, wantStatus: http.StatusServiceUnavailable,
			onOps: true, both: true,
		},
		{
			name:       "startupz",
			method:     http.MethodGet,
			path:       startupzPath,
			wantStatus: http.StatusOK,
			onOps:      true,
			both:       true,
		},
		{name: "pprof", method: http.MethodGet, path: heapPath, wantStatus: http.StatusOK, onOps: true},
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

			if tt.both {
				onMain := ask(t, srv.Handler(), tt.method, tt.path)
				assert.Equal(t, got.status, onMain.status, onMain.body)
				assert.Equal(t, got.body, onMain.body)

				return
			}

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

				for _, endpoint := range []string{"/admin/v1/*", "/info", "/metrics", "/swagger/*"} {
					assert.Contains(t, entry.ContextMap()["notServed"], endpoint)
				}

				for _, endpoint := range []string{healthPath, livezPath, readyzPath, startupzPath} {
					assert.NotContains(t, entry.ContextMap()["notServed"], endpoint)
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

// listenerServerTraced is listenerServer with the spans going to the provider.
func listenerServerTraced(t *testing.T, provider *sdktrace.TracerProvider) api.Server {
	t.Helper()

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	conf := testConfig(t)
	conf.settings.MonitoringPort = 1
	conf.settings.Pprof = true
	conf.keys = mock.Keys{Evaluation: []string{"eval-key"}, Admin: []string{"admin-key"}}
	conf.flags = newDefaultFlags(t, nil)

	return newTestServer(t, conf, &service.Services{
		Metrics: metrics,
		MonitoringService: &probeService{
			mock.MockMonitoringService{HealthResponse: model.HealthResponse{Initialized: true}},
		},
	}, newTestLogger(t).Slog, api.WithTracing(provider, propagation.TraceContext{}))
}

// TestServer_OpsPanic checks that a panic of a handler of the ops listener is recovered: the answer is a 500, and the
// listener serves the next request.
func TestServer_OpsPanic(t *testing.T) {
	t.Parallel()

	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	conf := testConfig(t)
	conf.settings.MonitoringPort = 1
	srv := newTestServer(t, conf, &service.Services{MonitoringService: panicMonitoring{}}, logger)

	tests := []struct {
		name       string
		path       string
		wantStatus int
	}{
		{name: "the handler panics", path: healthPath, wantStatus: http.StatusInternalServerError},
		{name: "the next request is served", path: info, wantStatus: http.StatusOK},
		{name: "the handler panics again", path: healthPath, wantStatus: http.StatusInternalServerError},
	}

	for _, tt := range tests {
		got := ask(t, srv.OpsHandler(), http.MethodGet, tt.path)
		assert.Equal(t, tt.wantStatus, got.status, tt.name)
	}

	assert.Equal(t, 2, logs.FilterMessage("panic recovered").Len())
}
