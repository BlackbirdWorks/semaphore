package api_test

import (
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// servedDocument is what the route tests read of the OpenAPI document of the ops listener.
type servedDocument struct {
	Paths map[string]map[string]struct {
		Description string `json:"description"`
		Servers     []struct {
			URL string `json:"url"`
		} `json:"servers"`
	} `json:"paths"`
	Servers []struct {
		URL string `json:"url"`
	} `json:"servers"`
}

type modeRoute struct {
	method, request, documented string
}

func modeRoutes() []modeRoute {
	const post, get = http.MethodPost, http.MethodGet

	return []modeRoute{
		{post, "/ofrep/v1/evaluate/flags", "/ofrep/v1/evaluate/flags"},
		{post, "/ofrep/v1/evaluate/flags/a-flag", "/ofrep/v1/evaluate/flags/{key}"},
		{post, "/v1/allflags", "/v1/allflags"},
		{post, "/v1/feature/a-flag/eval", "/v1/feature/{flag_key}/eval"},
		{post, "/v1/data/collector", "/v1/data/collector"},
		{get, "/v1/flag/change", "/v1/flag/change"},
		{post, v1FlagConfiguration, v1FlagConfiguration},
		{get, pathSSE, pathSSE},
		{get, pathWebsocket, pathWebsocket},
		{get, pathLegacyWS, pathLegacyWS},
	}
}

func swaggerPaths() []string {
	return []string{
		"/swagger", "/swagger/", "/swagger/index.html", swaggerOpenapiJSON, "/swagger/openapi-3.0.json",
		"/swagger/openapi.yaml", "/swagger/openapi-3.0.yaml", "/swagger/schemas/Error.json",
	}
}

func newModeMetrics(t *testing.T) *metric.Metrics {
	t.Helper()

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	return metrics
}

func serveStatus(t *testing.T, handler http.Handler, method, path string) int {
	t.Helper()

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), method, path, http.NoBody))

	return rec.Code
}

func opsDocument(t *testing.T, handler http.Handler) servedDocument {
	t.Helper()

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, swaggerOpenapiJSON, nil))
	require.Equal(t, http.StatusOK, rec.Code)

	var doc servedDocument

	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &doc, jsonkit.Lenient()))

	return doc
}

// The main listener serves OFREP, and each switch adds exactly its routes. A route that is off is a 404 and is in no
// served document; no client route is on the ops listener, and no swagger path is on the main listener.
func TestServer_ClientRouteModes(t *testing.T) {
	t.Parallel()

	ofrep := []string{"/ofrep/v1/evaluate/flags", "/ofrep/v1/evaluate/flags/{key}"}
	goff := []string{
		"/v1/allflags", "/v1/feature/{flag_key}/eval", "/v1/data/collector", "/v1/flag/change", v1FlagConfiguration,
	}

	tests := []struct {
		name      string
		inProcess bool
		sse       bool
		websocket bool
		swagger   bool
		onePort   bool
		wantOn    []string
	}{
		{name: "default", swagger: true, wantOn: ofrep},
		{name: "default, no swagger", wantOn: ofrep},
		{name: "default, one port", swagger: true, onePort: true, wantOn: ofrep},
		{name: "in-process", inProcess: true, swagger: true, wantOn: slices.Concat(ofrep, goff)},
		{name: "in-process, one port", inProcess: true, swagger: true, onePort: true, wantOn: slices.Concat(ofrep, goff)},
		{name: "sse", sse: true, swagger: true, wantOn: slices.Concat(ofrep, []string{pathSSE})},
		{name: "websocket", websocket: true, swagger: true, wantOn: slices.Concat(ofrep, []string{pathWebsocket, pathLegacyWS})},
		{
			name: "everything", inProcess: true, sse: true, websocket: true, swagger: true,
			wantOn: slices.Concat(ofrep, goff, []string{pathSSE, pathWebsocket, pathLegacyWS}),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			conf := testConfig(t)
			conf.settings.Swagger = tt.swagger
			conf.settings.Port = 1031
			conf.withoutInProcess = !tt.inProcess
			conf.settings.DisableSSE = !tt.sse
			conf.settings.DisableWebsocket = !tt.websocket

			if !tt.onePort {
				conf.settings.MonitoringPort = 18080
			}

			flags := newDefaultFlags(t, nil)
			conf.flags = flags
			t.Cleanup(flags.Close)

			srv := newTestServer(t, conf, &service.Services{Metrics: newModeMetrics(t)}, newTestLogger(t).Slog)

			for _, path := range swaggerPaths() {
				assert.Equal(t, http.StatusNotFound, serveStatus(t, srv.Handler(), http.MethodGet, path), path)
			}

			for _, route := range modeRoutes() {
				status := serveStatus(t, srv.Handler(), route.method, route.request)
				if slices.Contains(tt.wantOn, route.documented) {
					assert.NotEqual(t, http.StatusNotFound, status, route.request)
				} else {
					assert.Equal(t, http.StatusNotFound, status, route.request)
				}
			}

			if tt.onePort {
				assert.Nil(t, srv.OpsHandler())

				return
			}

			for _, route := range modeRoutes() {
				status := serveStatus(t, srv.OpsHandler(), route.method, route.request)
				assert.Equal(t, http.StatusNotFound, status, "ops %s", route.request)
			}

			if !tt.swagger {
				assert.Equal(t, http.StatusNotFound,
					serveStatus(t, srv.OpsHandler(), http.MethodGet, swaggerOpenapiJSON))

				return
			}

			doc := opsDocument(t, srv.OpsHandler())

			for _, route := range modeRoutes() {
				_, listed := doc.Paths[route.documented]
				assert.Equal(t, slices.Contains(tt.wantOn, route.documented), listed, route.documented)
			}
		})
	}
}

// The document of the ops listener says where each client operation is served: the public URL of the main listener as
// its server, or a line in its description that names the main listener. No ops operation has either.
func TestServer_OpsDocumentServers(t *testing.T) {
	t.Parallel()

	const public = "https://flags.example.com"

	tests := []struct {
		name       string
		publicURL  string
		socket     bool
		wantServer []string
		wantLine   string
	}{
		{name: "public URL", publicURL: public, wantServer: []string{public}},
		{name: "no public URL", wantLine: "Served by the main listener (port 1031), not by the ops listener."},
		{name: "unix socket", socket: true, wantLine: "Served by the main listener (unix socket), not by the ops listener."},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			conf := testConfig(t)
			conf.settings.Swagger = true
			conf.settings.Port = 1031
			conf.settings.MonitoringPort = 18080
			conf.settings.MainPublicURL = tt.publicURL

			if tt.socket {
				conf.settings.Mode = api.ServerModeUnixSocket
				conf.settings.Port = 0
			}

			flags := newDefaultFlags(t, nil)
			conf.flags = flags
			t.Cleanup(flags.Close)

			srv := newTestServer(t, conf, &service.Services{Metrics: newModeMetrics(t)}, newTestLogger(t).Slog)
			doc := opsDocument(t, srv.OpsHandler())

			assert.Empty(t, doc.Servers)

			// the health and the probes are served by the ops listener too: they are ops operations here
			client := []string{}
			for _, route := range modeRoutes() {
				client = append(client, route.documented)
			}

			seen := 0

			for path, operations := range doc.Paths {
				for method, operation := range operations {
					var servers []string
					for _, server := range operation.Servers {
						servers = append(servers, server.URL)
					}

					if !slices.Contains(client, path) {
						assert.Empty(t, servers, "%s %s", method, path)
						assert.NotContains(t, operation.Description, "main listener (", "%s %s", method, path)

						continue
					}

					seen++

					assert.Equal(t, tt.wantServer, servers, "%s %s", method, path)

					if tt.wantLine == "" {
						assert.NotContains(t, operation.Description, "main listener (", "%s %s", method, path)
					} else {
						assert.Contains(t, operation.Description, tt.wantLine, "%s %s", method, path)
					}
				}
			}

			assert.Equal(t, len(client), seen)
		})
	}
}
