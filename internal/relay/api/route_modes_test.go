package api_test

import (
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"regexp"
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
		{post, bulkPath, bulkPath},
		{post, "/ofrep/v1/evaluate/flags/a-flag", "/ofrep/v1/evaluate/flags/{key}"},
		{post, v1Allflags, v1Allflags},
		{post, "/v1/feature/a-flag/eval", "/v1/feature/{flag_key}/eval"},
		{post, v1DataCollector, v1DataCollector},
		{get, v1FlagChange, v1FlagChange},
		{post, v1FlagConfiguration, v1FlagConfiguration},
		{get, pathSSE, pathSSE},
		{get, pathWebsocket, pathWebsocket},
		{get, pathLegacyWS, pathLegacyWS},
	}
}

func swaggerPaths() []string {
	const root = "/swagger"

	suffixes := []string{
		"", "/", "/index.html", "/openapi-3.0.json", "/openapi.yaml", "/openapi-3.0.yaml", "/schemas/Error.json",
	}
	paths := make([]string, 0, len(suffixes)+1)
	paths = append(paths, swaggerOpenapiJSON)

	for _, suffix := range suffixes {
		paths = append(paths, root+suffix)
	}

	return paths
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

	ofrep := []string{bulkPath, "/ofrep/v1/evaluate/flags/{key}"}
	goff := []string{
		v1Allflags, "/v1/feature/{flag_key}/eval", v1DataCollector, v1FlagChange, v1FlagConfiguration,
	}

	tests := []struct {
		name      string
		wantOn    []string
		inProcess bool
		sse       bool
		websocket bool
		swagger   bool
		onePort   bool
	}{
		{name: "nothing on", swagger: true, wantOn: ofrep},
		{name: "nothing on, no swagger", wantOn: ofrep},
		{name: "nothing on, one port", swagger: true, onePort: true, wantOn: ofrep},
		{name: "in-process", inProcess: true, swagger: true, wantOn: slices.Concat(ofrep, goff)},
		{
			name:      "in-process, one port",
			inProcess: true,
			swagger:   true,
			onePort:   true,
			wantOn:    slices.Concat(ofrep, goff),
		},
		{name: "sse on", sse: true, swagger: true, wantOn: slices.Concat(ofrep, []string{pathSSE})},
		{
			name:      "websocket on",
			websocket: true,
			swagger:   true,
			wantOn:    slices.Concat(ofrep, []string{pathWebsocket, pathLegacyWS}),
		},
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

			assertMainListener(t, srv.Handler(), tt.wantOn)

			if tt.onePort {
				assert.Nil(t, srv.OpsHandler())

				return
			}

			assertOpsListener(t, srv.OpsHandler(), tt.swagger, tt.wantOn)
		})
	}
}

// assertMainListener checks that the main listener serves the routes of wantOn, no other client route and no swagger.
func assertMainListener(t *testing.T, handler http.Handler, wantOn []string) {
	t.Helper()

	for _, path := range swaggerPaths() {
		assert.Equal(t, http.StatusNotFound, serveStatus(t, handler, http.MethodGet, path), path)
	}

	for _, route := range modeRoutes() {
		status := serveStatus(t, handler, route.method, route.request)
		if slices.Contains(wantOn, route.documented) {
			assert.NotEqual(t, http.StatusNotFound, status, route.request)
		} else {
			assert.Equal(t, http.StatusNotFound, status, route.request)
		}
	}
}

// assertOpsListener checks that the ops listener serves no client route and that its document lists those of wantOn.
func assertOpsListener(t *testing.T, handler http.Handler, swagger bool, wantOn []string) {
	t.Helper()

	for _, route := range modeRoutes() {
		status := serveStatus(t, handler, route.method, route.request)
		assert.Equal(t, http.StatusNotFound, status, "ops %s", route.request)
	}

	if !swagger {
		assert.Equal(t, http.StatusNotFound, serveStatus(t, handler, http.MethodGet, swaggerOpenapiJSON))

		return
	}

	doc := opsDocument(t, handler)

	for _, route := range modeRoutes() {
		_, listed := doc.Paths[route.documented]
		assert.Equal(t, slices.Contains(wantOn, route.documented), listed, route.documented)
	}
}

// assertValidDocument checks that the served document is an OpenAPI 3.1 document whose references all resolve.
func assertValidDocument(t *testing.T, handler http.Handler) {
	t.Helper()

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, swaggerOpenapiJSON, nil))

	var doc struct {
		Components struct {
			Schemas map[string]any `json:"schemas"`
		} `json:"components"`
		OpenAPI string `json:"openapi"`
	}

	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &doc, jsonkit.Lenient()))
	assert.Equal(t, openAPIVersion, doc.OpenAPI)

	refs := regexp.MustCompile(`"\$ref":\s*"#/components/schemas/([^"]+)"`).FindAllStringSubmatch(rec.Body.String(), -1)
	require.NotEmpty(t, refs)

	for _, ref := range refs {
		assert.Contains(t, doc.Components.Schemas, ref[1])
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
		wantLine   string
		wantServer []string
		socket     bool
	}{
		{name: "public URL", publicURL: public, wantServer: []string{public}},
		{name: "no public URL", wantLine: "Served by the main listener (port 1031), not by the ops listener."},
		{
			name:     "unix socket",
			socket:   true,
			wantLine: "Served by the main listener (unix socket), not by the ops listener.",
		},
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
			assertValidDocument(t, srv.OpsHandler())

			assertLocated(t, doc, tt.wantServer, tt.wantLine)
		})
	}
}

// assertLocated checks that every client operation has the servers or the description line, and no other one. The
// health and the probes are served by the ops listener too: they are ops operations here.
func assertLocated(t *testing.T, doc servedDocument, wantServer []string, wantLine string) {
	t.Helper()

	routes := modeRoutes()
	client := make([]string, 0, len(routes))

	for _, route := range routes {
		client = append(client, route.documented)
	}

	seen := 0

	for path, operations := range doc.Paths {
		isClient := slices.Contains(client, path)

		for method, operation := range operations {
			servers := make([]string, 0, len(operation.Servers))

			for i := range operation.Servers {
				servers = append(servers, operation.Servers[i].URL)
			}

			wantServers, line := []string(nil), ""

			if isClient {
				seen++
				wantServers, line = wantServer, wantLine
			}

			assert.Equal(t, append([]string{}, wantServers...), servers, "%s %s", method, path)

			if line == "" {
				assert.NotContains(t, operation.Description, "main listener (", "%s %s", method, path)
			} else {
				assert.Contains(t, operation.Description, line, "%s %s", method, path)
			}
		}
	}

	assert.Len(t, client, seen)
}
