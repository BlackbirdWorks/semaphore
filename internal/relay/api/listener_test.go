package api_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/api/opentelemetry"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/testhelpers"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	acceptFailed    = "accept failed"
	loopbackAddress = "127.0.0.1"
	msgStartFailed  = "Error starting relay proxy"
)

var errAcceptFailed = errors.New(acceptFailed)

// failingListener is a listener whose Accept fails at once: the server it is given to cannot serve.
type failingListener struct{}

func (failingListener) Accept() (net.Conn, error) { return nil, errAcceptFailed }

func (failingListener) Close() error { return nil }

func (failingListener) Addr() net.Addr { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)} }

// Test_Listener checks that a listener that cannot be bound, or that fails while serving, is a
// fatal error of the process (as it is on main), whatever the listener, and promptly: the failing server must not
// wait for a shutdown that nobody asks for.
func Test_Listener(t *testing.T) {
	t.Parallel()

	tests := []struct {
		setup       func(t *testing.T, conf *testConf) []api.Option
		wantMessage string
		wantCause   string
		name        string
	}{
		{
			name:        "api accept fails",
			wantMessage: msgStartFailed,
			wantCause:   acceptFailed,
			setup: func(*testing.T, *testConf) []api.Option {
				return []api.Option{api.WithListener(failingListener{})}
			},
		},
		{
			name:        "monitoring accept fails",
			wantMessage: "Error starting monitoring",
			wantCause:   acceptFailed,
			setup: func(t *testing.T, conf *testConf) []api.Option {
				t.Helper()
				ln, port := testhelpers.ListenLocal(t)
				conf.settings.MonitoringPort = port + 1

				return []api.Option{api.WithListener(ln), api.WithMonitoringListener(failingListener{})}
			},
		},
		{
			name:        "api port bound",
			wantMessage: msgStartFailed,
			wantCause:   "address already in use",
			setup: func(t *testing.T, conf *testConf) []api.Option {
				t.Helper()
				_, port := testhelpers.ListenLocal(t)
				conf.settings.Host = loopbackAddress
				conf.settings.Port = port

				return nil
			},
		},
		{
			name:        "monitoring port bound",
			wantMessage: "Error starting monitoring",
			wantCause:   "address already in use",
			setup: func(t *testing.T, conf *testConf) []api.Option {
				t.Helper()
				ln, _ := testhelpers.ListenLocal(t)
				_, monitoringPort := testhelpers.ListenLocal(t)
				conf.settings.Host = loopbackAddress
				conf.settings.MonitoringPort = monitoringPort

				return []api.Option{api.WithListener(ln)}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			conf := testConfig(t)
			opts := tt.setup(t, conf)
			flagsetManager := newDefaultFlags(t, nil)
			conf.flags = flagsetManager

			exited := make(chan struct{}, 1)

			opts = append(opts, api.WithExit(func() {
				select {
				case exited <- struct{}{}:
				default:
				}

				runtime.Goexit()
			}))
			logger, logs := slogutil.NewObserver(slog.LevelDebug)

			srv := newTestServer(t, conf, &service.Services{}, logger, opts...)
			go func() { srv.StartWithContext(context.Background()) }()

			t.Cleanup(func() {
				stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()

				srv.Stop(stopCtx)
			})

			select {
			case <-exited:
			case <-time.After(10 * time.Second):
				require.Fail(t, "the failure of the listener never reached the fatal handler")
			}

			// the fatal handler was reached for the failure that was provoked, not for another one
			var fatal []map[string]any

			for _, entry := range logs.All() {
				if entry.Level == slogkit.LevelFatal {
					fields := entry.ContextMap()
					fields["message"] = entry.Message
					fatal = append(fatal, fields)
				}
			}

			require.Len(t, fatal, 1)
			assert.Equal(t, tt.wantMessage, fatal[0]["message"])
			assert.Contains(t, fmt.Sprint(fatal[0]["error"]), tt.wantCause)
		})
	}
}

// TestServer_WithListener checks that the server serves on the listener it is given, which stays bound from
// the moment the caller reserved its port.
func TestServer_WithListener(t *testing.T) {
	t.Parallel()

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), protocol.NetworkTCP, "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })

	tcpAddr, ok := listener.Addr().(*net.TCPAddr)
	require.True(t, ok)

	port := tcpAddr.Port

	proxyConf := &testConf{
		settings: api.Settings{
			Mode:                     api.ServerModeHTTP,
			Host:                     loopbackAddress,
			Port:                     port,
			Version:                  "",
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
			InProcessEvaluation:      false,
			AllowContextDateTime:     false,
			DisableSSE:               false,
			DisableWebsocket:         false,
			WebsocketPingInterval:    0,
			MonitoringPort:           0,
			EnableH2C:                false,
			Debug:                    false,
			Swagger:                  false,
			Pprof:                    false,
			ExposeLegacyMetrics:      false,
			DisableVersionHeader:     false,
			DisableSemaphoreMetadata: false,
		},
	}
	log := newTestLogger(t)
	manager := newDefaultFlags(t, nil)
	proxyConf.flags = manager
	t.Cleanup(manager.Close)

	srv := newTestServer(t, proxyConf, &service.Services{
		Metrics: &metric.Metrics{},
	}, log.Slog, api.WithListener(listener))
	go srv.StartWithContext(context.Background())

	t.Cleanup(func() { srv.Stop(context.Background()) })

	baseURL := fmt.Sprintf(localhostURLFormat, port)
	waitForServer(t, baseURL)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, baseURL+v1FlagChange, http.NoBody)
	require.NoError(t, err)
	resp, err := testclient.New(t).Do(req)
	require.NoError(t, err)

	defer func() { _ = resp.Body.Close() }()

	assert.Equal(t, http.StatusOK, resp.StatusCode)
}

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
		"GET /admin/v1/usage/{flagSet}/flags",
		"GET /admin/v1/usage/{flagSet}/flags/{flagKey}",
		"GET /admin/v1/usage/{flagSet}/last-used",
		"GET /admin/v1/usage/{flagSet}/unused",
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
		"/admin/v1/usage/main/flags",
		"/admin/v1/usage/main/flags/f",
		"/admin/v1/usage/main/last-used",
		"/admin/v1/usage/main/unused",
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
	conf.keys = relaymock.Keys{Evaluation: []string{evalKey}, Admin: []string{adminKey}}
	conf.flags = newDefaultFlags(t, nil)

	return newTestServer(t, conf, &service.Services{
		Metrics:          metrics,
		WebsocketService: stream.NewWebsocketBroker(stream.WithFlagDetails(true)),
		MonitoringService: &probeService{
			HealthResponse: model.HealthResponse{Initialized: true},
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
		monitoring = &probeService{HealthResponse: model.HealthResponse{Initialized: true}}
	}

	cfg := testConfig(t)
	cfg.settings.MonitoringPort = 1
	cfg.settings.Pprof = conf.pprof
	cfg.settings.Swagger = conf.swagger
	cfg.flags = newDefaultFlags(t, nil)

	return newTestServer(t, cfg, &service.Services{
		Metrics:           metrics,
		WebsocketService:  stream.NewWebsocketBroker(stream.WithFlagDetails(true)),
		MonitoringService: monitoring,
	}, newTestLogger(t).Slog)
}

// documentedRoutes are the operations of the OpenAPI document, as routes of a mux with the names of the parameters
// and the end of a directory pattern removed.
func documentedRoutes(t *testing.T) []string {
	t.Helper()

	document, err := api.OpenAPI()
	require.NoError(t, err)

	var out []string

	for path, item := range document.Paths {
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
			_, _ = out.WriteString(rest)

			break
		}

		end := strings.IndexByte(rest, '}')
		_, _ = out.WriteString(rest[:start])
		_, _ = out.WriteString("{}")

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

		for _, route := range documentedRoutes(t) {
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
			name: "ofrep bulk", method: http.MethodPost, path: bulkPath,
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
	conf.keys = relaymock.Keys{Evaluation: []string{evalKey}, Admin: []string{adminKey}}
	conf.flags = newDefaultFlags(t, nil)

	return newTestServer(t, conf, &service.Services{
		Metrics: metrics,
		MonitoringService: &probeService{
			HealthResponse: model.HealthResponse{Initialized: true},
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

const (
	socketName    = "api.sock"
	existingBytes = "do not remove me"
	hello         = "hello over the socket"

	waitSocket = 10 * time.Second
	pollSocket = 20 * time.Millisecond
)

func unixServices() *service.Services { return &service.Services{Metrics: &metric.Metrics{}} }

// leaveStaleSocket binds a socket at path and closes it without removing the file, as a killed process does.
func leaveStaleSocket(t *testing.T, path string) {
	t.Helper()

	l, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", path)
	require.NoError(t, err)

	unixListener, ok := l.(*net.UnixListener)
	require.True(t, ok)

	unixListener.SetUnlinkOnClose(false)
	require.NoError(t, unixListener.Close())

	info, err := os.Lstat(path)
	require.NoError(t, err)
	require.Equal(t, fs.ModeSocket, info.Mode().Type(), "the fixture is a socket file")
}

// entries lists the names in dir.
func entries(t *testing.T, dir string) []string {
	t.Helper()

	list, err := os.ReadDir(dir)
	require.NoError(t, err)

	names := make([]string, 0, len(list))
	for _, e := range list {
		names = append(names, e.Name())
	}

	return names
}

// listenCase is a row of TestListenUnix: what is on the path before, and what the listener must be after.
type listenCase struct {
	wantErr     error
	prepare     func(t *testing.T, dir, path string)
	name        string
	wantErrText string
	wantFile    string
	wantEntries []string
	wantMode    fs.FileMode
	mode        fs.FileMode
	wantServed  bool
}

// assertRefused checks the refusal: the listener is nil, the error is the one that the case wants, no staging
// directory is left, and the file on the path is kept.
func (tt *listenCase) assertRefused(t *testing.T, listener net.Listener, err error, dir, path string) {
	t.Helper()

	require.Error(t, err)
	assert.Nil(t, listener)

	if tt.wantErr != nil {
		require.ErrorIs(t, err, tt.wantErr)
	}

	if tt.wantErrText != "" {
		require.ErrorContains(t, err, tt.wantErrText)
	}

	assert.ElementsMatch(t, tt.wantEntries, entries(t, dir), "no staging directory is left")

	if tt.wantFile != "" {
		got, readErr := os.ReadFile(path)
		require.NoError(t, readErr)
		assert.Equal(t, tt.wantFile, string(got))
	}
}

func TestListenUnix(t *testing.T) {
	t.Parallel()

	skipUnixSocketOnWindows(t)

	tests := []listenCase{
		{
			name: "a free path", mode: 0o660, wantMode: 0o660, wantServed: true,
			wantEntries: []string{socketName},
		},
		{
			name: "an owner only mode", mode: 0o600, wantMode: 0o600, wantServed: true,
			wantEntries: []string{socketName},
		},
		{
			name: "a wide mode is applied as given, whatever the umask", mode: 0o777, wantMode: 0o777, wantServed: true,
			wantEntries: []string{socketName},
		},
		{
			name: "a stale socket is replaced", mode: 0o640, wantMode: 0o640, wantServed: true,
			prepare: func(t *testing.T, _, path string) {
				t.Helper()
				leaveStaleSocket(t, path)
			},
			wantEntries: []string{socketName},
		},
		{
			name: "a socket that another listener still holds is replaced", mode: 0o660, wantMode: 0o660,
			wantServed: true, wantEntries: []string{socketName},
			prepare: func(t *testing.T, _, path string) {
				t.Helper()

				l, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", path)
				require.NoError(t, err)

				ul, ok := l.(*net.UnixListener)
				require.True(t, ok)

				ul.SetUnlinkOnClose(false)
				t.Cleanup(func() { _ = ul.Close() })
			},
		},
		{
			name: "a regular file is refused and kept", mode: 0o660, wantErr: api.ErrNotASocket,
			prepare: func(t *testing.T, _, path string) {
				t.Helper()

				require.NoError(t, os.WriteFile(path, []byte(existingBytes), 0o600))
			},
			wantEntries: []string{socketName}, wantFile: existingBytes,
		},
		{
			name: "a directory is refused and kept", mode: 0o660, wantErr: api.ErrNotASocket,
			prepare: func(t *testing.T, _, path string) {
				t.Helper()

				require.NoError(t, os.Mkdir(path, 0o700))
				require.NoError(t, os.WriteFile(filepath.Join(path, "inner"), []byte(existingBytes), 0o600))
			},
			wantEntries: []string{socketName},
		},
		{
			name: "a link to a socket is refused and kept", mode: 0o660, wantErr: api.ErrNotASocket,
			prepare: func(t *testing.T, dir, path string) {
				t.Helper()

				target := filepath.Join(dir, "real.sock")
				leaveStaleSocket(t, target)
				require.NoError(t, os.Symlink(target, path))
			},
			wantEntries: []string{socketName, "real.sock"},
		},
		{
			name:        "a directory that does not exist",
			mode:        0o660,
			wantErrText: "create the directory of the unix socket",
			prepare:     func(_ *testing.T, _, _ string) {},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := shortSocketDir(t)
			path := filepath.Join(dir, socketName)

			if tt.wantErrText != "" {
				path = filepath.Join(dir, "missing", socketName)
			}

			if tt.prepare != nil {
				tt.prepare(t, dir, path)
			}

			listener, err := api.ListenUnix(t.Context(), path, tt.mode)

			if tt.wantErr != nil || tt.wantErrText != "" {
				tt.assertRefused(t, listener, err, dir, path)

				return
			}

			require.NoError(t, err)

			info, err := os.Lstat(path)
			require.NoError(t, err)
			assert.Equal(t, fs.ModeSocket, info.Mode().Type())
			assert.Equal(t, tt.wantMode, info.Mode().Perm())
			assert.ElementsMatch(t, tt.wantEntries, entries(t, dir), "no staging directory is left")

			if tt.wantServed {
				got := serveOnce(t, listener, path)
				assert.Equal(t, hello, got)
			}

			require.NoError(t, listener.Close())

			assert.NoFileExists(t, path, "closing the listener removes the socket file")
			assert.Empty(t, entries(t, dir))
		})
	}
}

// serveOnce answers one request over the socket and returns the body.
func serveOnce(t *testing.T, listener net.Listener, path string) string {
	t.Helper()

	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, hello)
		}),
		ReadHeaderTimeout: time.Minute,
	}

	done := make(chan struct{})

	go func() {
		defer close(done)

		_ = srv.Serve(listener)
	}()

	t.Cleanup(func() {
		_ = srv.Close()

		<-done
	})

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://unix/", http.NoBody)
	require.NoError(t, err)

	resp, err := newUnixSocketHTTPClient(path).Do(req)
	require.NoError(t, err)

	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	return string(body)
}

// A file that took the place of the socket while the relay ran is not the relay's to remove.
func TestListenUnix_CloseKeepsWhatReplacedTheSocket(t *testing.T) {
	t.Parallel()

	skipUnixSocketOnWindows(t)

	dir := shortSocketDir(t)
	path := filepath.Join(dir, socketName)

	listener, err := api.ListenUnix(t.Context(), path, 0o660)
	require.NoError(t, err)

	require.NoError(t, os.Remove(path))
	require.NoError(t, os.WriteFile(path, []byte(existingBytes), 0o600))

	require.NoError(t, listener.Close())

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, existingBytes, string(got))
}

// A socket that another listener bound at the same path is not removed when the first listener closes.
func TestListenUnix_CloseKeepsTheSocketOfAnotherListener(t *testing.T) {
	t.Parallel()

	skipUnixSocketOnWindows(t)

	path := filepath.Join(shortSocketDir(t), socketName)

	first, err := api.ListenUnix(t.Context(), path, 0o660)
	require.NoError(t, err)

	second, err := api.ListenUnix(t.Context(), path, 0o660)
	require.NoError(t, err)

	require.NoError(t, first.Close())

	assert.Equal(t, hello, serveOnce(t, second, path), "the second listener still serves")

	require.NoError(t, second.Close())
	assert.NoFileExists(t, path)
}

// The server serves the API on the socket, with the mode of the settings, and removes the file when its context ends.
func TestServer_UnixSocket(t *testing.T) {
	t.Parallel()

	skipUnixSocketOnWindows(t)

	tests := []struct {
		prepare  func(t *testing.T, path string)
		mode     *fs.FileMode
		name     string
		wantMode fs.FileMode
		// noClient: the mode keeps the test client out, so only the file is checked
		noClient bool
	}{
		{name: "no mode is the default mode", wantMode: api.DefaultUnixSocketMode},
		{name: "an owner only mode", mode: new(fs.FileMode(0o600)), wantMode: 0o600},
		{name: "mode zero stays zero", mode: new(fs.FileMode(0)), wantMode: 0, noClient: true},
		{
			name: "a stale socket is replaced at start", mode: new(fs.FileMode(0o640)), wantMode: 0o640,
			prepare: func(t *testing.T, path string) { t.Helper(); leaveStaleSocket(t, path) },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			path := filepath.Join(shortSocketDir(t), socketName)
			if tt.prepare != nil {
				tt.prepare(t, path)
			}

			conf := &testConf{
				settings: api.Settings{
					Mode:                     api.ServerModeUnixSocket,
					UnixSocketPath:           path,
					UnixSocketMode:           tt.mode,
					Version:                  "",
					Host:                     "",
					MonitoringHost:           nil,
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
					InProcessEvaluation:      false,
					AllowContextDateTime:     false,
					DisableSSE:               false,
					DisableWebsocket:         false,
					WebsocketPingInterval:    0,
					Port:                     0,
					MonitoringPort:           0,
					EnableH2C:                false,
					Debug:                    false,
					Swagger:                  false,
					Pprof:                    false,
					ExposeLegacyMetrics:      false,
					DisableVersionHeader:     false,
					DisableSemaphoreMetadata: false,
				},
			}
			conf.flags = newDefaultFlags(t, nil)

			t.Cleanup(conf.flags.Close)

			srv := newTestServer(t, conf, unixServices(), newTestLogger(t).Slog)

			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)

			done := make(chan struct{})

			go func() {
				defer close(done)

				srv.StartWithContext(ctx)
			}()

			client := newUnixSocketHTTPClient(path)

			req, reqErr := http.NewRequestWithContext(
				t.Context(),
				http.MethodGet,
				"http://unix"+v1FlagChange,
				http.NoBody,
			)
			require.NoError(t, reqErr)

			require.Eventually(t, func() bool {
				if tt.noClient {
					info, statErr := os.Lstat(path)

					return statErr == nil && info.Mode().Type() == fs.ModeSocket
				}

				resp, err := client.Do(req)
				if err != nil {
					return false
				}

				_ = resp.Body.Close()

				return resp.StatusCode == http.StatusOK
			}, waitSocket, pollSocket, unixSocketFileWas)

			info, err := os.Lstat(path)
			require.NoError(t, err)
			assert.Equal(t, fs.ModeSocket, info.Mode().Type())
			assert.Equal(t, tt.wantMode, info.Mode().Perm())

			cancel()
			<-done

			assert.NoFileExists(t, path, "the shutdown removes the socket file")
		})
	}
}

// A path that holds something other than a socket stops the start with the error, and the file stays.
func TestServer_UnixSocketNotASocket(t *testing.T) {
	t.Parallel()

	skipUnixSocketOnWindows(t)

	path := filepath.Join(shortSocketDir(t), socketName)
	require.NoError(t, os.WriteFile(path, []byte(existingBytes), 0o600))

	conf := &testConf{settings: api.Settings{
		Mode:                     api.ServerModeUnixSocket,
		UnixSocketPath:           path,
		Version:                  "",
		Host:                     "",
		MonitoringHost:           nil,
		UnixSocketMode:           nil,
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
		InProcessEvaluation:      false,
		AllowContextDateTime:     false,
		DisableSSE:               false,
		DisableWebsocket:         false,
		WebsocketPingInterval:    0,
		Port:                     0,
		MonitoringPort:           0,
		EnableH2C:                false,
		Debug:                    false,
		Swagger:                  false,
		Pprof:                    false,
		ExposeLegacyMetrics:      false,
		DisableVersionHeader:     false,
		DisableSemaphoreMetadata: false,
	}}
	conf.flags = newDefaultFlags(t, nil)

	t.Cleanup(conf.flags.Close)

	exited := make(chan struct{})
	exit := func() {
		close(exited)
		runtime.Goexit()
	}

	var logs strings.Builder

	logger := slog.New(slog.NewTextHandler(&logs, nil))
	srv := newTestServer(t, conf, unixServices(), logger, api.WithExit(exit))

	done := make(chan struct{})

	go func() {
		defer close(done)

		srv.StartWithContext(t.Context())
	}()

	// the exit callback closes exited before it ends the goroutine, so once the start has ended exited is closed if
	// the callback ran (a select on both would pick one of two ready channels at random)
	<-done

	select {
	case <-exited:
	default:
		require.FailNow(t, "the start returned without calling the exit callback")
	}

	assert.Contains(t, logs.String(), api.ErrNotASocket.Error())

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, existingBytes, string(got))
}
