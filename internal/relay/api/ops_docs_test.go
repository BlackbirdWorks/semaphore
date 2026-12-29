package api_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

// The Swagger UI page of the ops listener may call its own origin and the origin of the public URL, nothing else.
func TestServer_SwaggerPagePolicy(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		publicURL   string
		wantConnect string
	}{
		{name: "no public URL", wantConnect: "connect-src 'self'"},
		{
			name:        "public URL",
			publicURL:   "https://flags.example.com",
			wantConnect: "connect-src 'self' https://flags.example.com",
		},
		{
			name:        "public URL with a port and a path",
			publicURL:   "http://flags.example.com:8443/base/",
			wantConnect: "connect-src 'self' http://flags.example.com:8443",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			conf := testConfig(t)
			conf.settings.Swagger = true
			conf.settings.MonitoringPort = 18080
			conf.settings.MainPublicURL = tt.publicURL

			flags := newDefaultFlags(t, nil)
			conf.flags = flags
			t.Cleanup(flags.Close)

			srv := newTestServer(t, conf, &service.Services{Metrics: newModeMetrics(t)}, newTestLogger(t).Slog)

			rec := httptest.NewRecorder()
			srv.OpsHandler().ServeHTTP(rec,
				httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/swagger/index.html", http.NoBody))
			assert.Equal(t, http.StatusOK, rec.Code)

			var connect []string

			for directive := range strings.SplitSeq(rec.Header().Get("Content-Security-Policy"), ";") {
				if directive = strings.TrimSpace(directive); strings.HasPrefix(directive, "connect-src") {
					connect = append(connect, directive)
				}
			}

			assert.Equal(t, []string{tt.wantConnect}, connect)
		})
	}
}

// A page of the ops listener calls the main listener from another origin: the preflight grants the method and every
// header that the Swagger UI sends with an OFREP evaluation, and the evaluation carries the grant.
func TestServer_MainListenerAnswersTheSwaggerPage(t *testing.T) {
	t.Parallel()

	const origin = "http://ops.example.com:18080"

	tests := []struct {
		name       string
		keyHeader  string
		keyValue   string
		wantOrigin string
		wantStatus int
	}{
		{
			name: "key in X-API-Key", keyHeader: apiKeyHeader, keyValue: evalKey,
			wantOrigin: "*", wantStatus: http.StatusOK,
		},
		{
			name: "key in Authorization", keyHeader: "Authorization", keyValue: "Bearer " + evalKey,
			wantOrigin: "*", wantStatus: http.StatusOK,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			handler := corsServer(t, 18080, nil).Handler()
			asked := strings.ToLower(tt.keyHeader) + ",content-type"

			preflight := serve(t, handler, http.MethodOptions, bulkPath, "", map[string]string{
				protocol.HeaderOrigin:      origin,
				accessControlRequestMethod: http.MethodPost, accessControlRequestHeaders: asked,
			})
			assert.Equal(t, corsPreflightStatus, preflight.status)
			assert.Equal(t, tt.wantOrigin, preflight.header.Get(accessControlAllowOrigin))
			assert.Contains(t, preflight.header.Get("Access-Control-Allow-Methods"), http.MethodPost)

			// "*" does not stand for Authorization in a browser: the headers have to be named
			allowed := strings.ToLower(preflight.header.Get("Access-Control-Allow-Headers"))
			for name := range strings.SplitSeq(asked, ",") {
				assert.Contains(t, allowed, name)
			}

			answer := serve(t, handler, http.MethodPost, bulkPath, contextTargetingKeyUserOne, map[string]string{
				protocol.HeaderOrigin: origin, protocol.HeaderContentType: protocol.MIMEApplicationJSON,
				tt.keyHeader: tt.keyValue,
			})
			assert.Equal(t, tt.wantStatus, answer.status)
			assert.Equal(t, tt.wantOrigin, answer.header.Get(accessControlAllowOrigin))
		})
	}
}

// The document of the ops listener lists the metrics and the profiler only when their routes are served.
func TestServer_OpsDocumentOpsRoutes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		pprof       bool
		metrics     bool
		wantPprof   bool
		wantMetrics bool
	}{
		{name: "both off"},
		{name: "metrics on", metrics: true, wantMetrics: true},
		{name: "pprof on", pprof: true, wantPprof: true},
		{name: "both on", pprof: true, metrics: true, wantPprof: true, wantMetrics: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			conf := testConfig(t)
			conf.settings.Swagger = true
			conf.settings.Pprof = tt.pprof
			conf.settings.MonitoringPort = 18080

			flags := newDefaultFlags(t, nil)
			conf.flags = flags
			t.Cleanup(flags.Close)

			metrics := &metric.Metrics{}
			if tt.metrics {
				metrics = newModeMetrics(t)
			}

			srv := newTestServer(t, conf, &service.Services{Metrics: metrics}, newTestLogger(t).Slog)
			doc := opsDocument(t, srv.OpsHandler())

			_, listsPprof := doc.Paths["/debug/pprof/"]
			_, listsMetrics := doc.Paths[metricsPath]

			assert.Equal(t, tt.wantPprof, listsPprof)
			assert.Equal(t, tt.wantMetrics, listsMetrics)
			assert.Equal(
				t,
				tt.wantPprof,
				serveStatus(t, srv.OpsHandler(), http.MethodGet, "/debug/pprof/") == http.StatusOK,
			)
			assert.Equal(
				t,
				tt.wantMetrics,
				serveStatus(t, srv.OpsHandler(), http.MethodGet, metricsPath) == http.StatusOK,
			)
		})
	}
}
