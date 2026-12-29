package api_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/pkgs/weborigin"
)

// The Swagger UI page of the ops listener may call its own origin and the origin of the public URL, nothing else.
func TestServer_SwaggerPagePolicy(t *testing.T) {
	t.Parallel()

	// the whole policy of the page, %s being the sources of connect-src
	const policy = "default-src 'none'; " +
		"base-uri 'none'; " +
		"connect-src %s; " +
		"form-action 'none'; " +
		"frame-ancestors 'none'; " +
		"img-src data:; " +
		"sandbox allow-same-origin allow-scripts allow-popups allow-popups-to-escape-sandbox allow-forms allow-downloads; " +
		"script-src https://unpkg.com/swagger-ui-dist@5.34.0/swagger-ui-bundle.js " +
		"'sha256-gRya58TMnKTH/Tne/zBInjBwFUxL66aMDYvPuAX0lNY='; " +
		"style-src https://unpkg.com/swagger-ui-dist@5.34.0/swagger-ui.css"

	tests := []struct {
		name      string
		publicURL string
		want      string
	}{
		{name: "no public URL", want: fmt.Sprintf(policy, "'self'")},
		{
			name: "default port left out", publicURL: "https://flags.example.com",
			want: fmt.Sprintf(policy, "'self' https://flags.example.com"),
		},
		{
			name: "default port written", publicURL: "https://flags.example.com:443",
			want: fmt.Sprintf(policy, "'self' https://flags.example.com:443"),
		},
		{
			name: "explicit port and a path", publicURL: "http://flags.example.com:8443/base",
			want: fmt.Sprintf(policy, "'self' http://flags.example.com:8443"),
		},
		{
			name: "upper case is lowered", publicURL: "HTTPS://Flags.Example.COM",
			want: fmt.Sprintf(policy, "'self' https://flags.example.com"),
		},
		{
			name: "slash at the end", publicURL: "https://flags.example.com/",
			want: fmt.Sprintf(policy, "'self' https://flags.example.com"),
		},
		{
			name: "IPv4 address", publicURL: "http://192.0.2.10:1031",
			want: fmt.Sprintf(policy, "'self' http://192.0.2.10:1031"),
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

			res := rec.Result()
			require.NoError(t, res.Body.Close())

			assert.Equal(t, http.StatusOK, res.StatusCode)
			assert.Equal(t, []string{tt.want}, res.Header.Values("Content-Security-Policy"))
		})
	}
}

// A public URL that the policy of the page cannot carry stops the server from being built.
func TestNew_SwaggerPublicURL(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr   error
		name      string
		publicURL string
	}{
		{name: "zone with sources", publicURL: "http://[::1%25%20https:%20]", wantErr: weborigin.ErrIPv6},
		{name: "separator in the host", publicURL: "https://a;b", wantErr: weborigin.ErrHost},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			conf := testConfig(t)
			conf.settings.Swagger = true
			conf.settings.MonitoringPort = 18080
			conf.settings.MainPublicURL = tt.publicURL

			_, err := api.New(&conf.settings, service.NewAPIKeysFrom(conf.keys),
				&service.Services{Metrics: newModeMetrics(t)}, newTestLogger(t).Slog)
			require.ErrorIs(t, err, tt.wantErr)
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
