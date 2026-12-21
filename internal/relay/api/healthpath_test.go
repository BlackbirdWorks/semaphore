package api_test

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// decodedBefore is the decision of the code that cleaned the DECODED path with [path.Clean] before the router
// (the private copy of the cleaning rule that the relay had): the reference of the rows that say what changed.
const (
	doubledSlashHealth = "//health"
	healthSlash        = "/health/"
)

func decodedBefore(t *testing.T, escaped string) bool {
	t.Helper()

	decoded, err := url.PathUnescape(escaped)
	require.NoError(t, err)

	return slices.Contains([]string{healthPath, "/livez", "/readyz", startupzPath}, path.Clean("/"+decoded))
}

func TestIsHealthPath(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		path        string
		want        bool
		wantChanged bool
	}{
		{name: "health", path: healthPath, want: true},
		{name: "livez", path: "/livez", want: true},
		{name: "readyz", path: strings.TrimPrefix(readyzPath, "/"), want: true},
		{name: "startup probe", path: startupzPath, want: true},
		{name: "doubled slash", path: doubledSlashHealth, want: true},
		{name: "dot segment", path: "/./readyz", want: true},
		{name: "parent segment", path: "/x/../livez", want: true},
		{name: "encoded dot", path: "/%2e/health", want: true},
		{name: "encoded dot upper case", path: "/%2E/health", want: true},
		{name: "encoded parent", path: "/x/%2e%2e/health", want: true},
		{name: "encoded parent upper case", path: "/x/%2E%2E/health", want: true},
		{name: "encoded slash is data", path: "/x%2f../health", want: false, wantChanged: true},
		{name: "encoded slash in the name", path: "/health%2fx", want: false},
		{name: "encoded slash and dots are one segment", path: "/x%2f%2e%2e/health", want: false, wantChanged: true},
		{name: "encoded slash before the name", path: "/%2fhealth", want: false, wantChanged: true},
		{name: "trailing slash", path: healthSlash, want: false, wantChanged: true},
		{name: "other name", path: "/healthz", want: false},
		{name: "below the name", path: "/health/x", want: false},
		{name: "encoded letter", path: "/%68ealth", want: true},
		{name: "root", path: "/", want: false},
		{name: "empty", path: "", want: false},
		{name: "evaluation", path: "/ofrep/v1/evaluate/flags/flag-0", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, api.IsHealthPath(tt.path))
			assert.Equal(t, tt.wantChanged, decodedBefore(t, tt.path) != tt.want)
		})
	}
}

func TestIsAdminPath(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		path string
		want bool
	}{
		{name: "admin", path: "/admin/v1/flags", want: true},
		{name: "admin doubled slash", path: "//admin//v1", want: true},
		{name: "admin encoded dot", path: "/%2e/admin/v1", want: true},
		{name: "admin encoded parent", path: "/x/%2E%2E/admin/v1", want: true},
		{name: "admin encoded letter", path: "/%61dmin/v1/flags/validate", want: true},
		{name: "admin encoded upper", path: "/%41dmin/v1", want: false},
		{name: "admin encoded slash after", path: "/%61dmin%2fv1", want: false},
		{name: "admin alone", path: "/admin", want: false},
		{name: "encoded slash is data", path: "/admin%2fv1", want: false},
		{name: "other", path: "/v1/admin", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, api.IsAdminPath(tt.path))
		})
	}
}

// TestServer_HealthPathRouting: for each target the router, the tracing filter, the access log skip and IsHealthPath
// make one decision: the router serves the health endpoint, no span is made and no access log line is written, or
// none of them is true (a 404 that is traced and logged).
func TestServer_HealthPathRouting(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		target     string
		wantHealth bool
	}{
		{name: "plain", target: healthPath, wantHealth: true},
		{name: "doubled slash", target: doubledSlashHealth, wantHealth: true},
		{name: "target encoded dot", target: "/%2e/health", wantHealth: true},
		{name: "encoded dot upper case", target: "/%2E/health", wantHealth: true},
		{name: "target encoded parent", target: "/x/%2e%2e/health", wantHealth: true},
		{name: "encoded slash", target: "/health%2fx", wantHealth: false},
		{name: "encoded slash as data", target: "/x%2f../health", wantHealth: false},
		{name: "trailing slash", target: healthSlash, wantHealth: false},
		{name: "encoded letter", target: "/%68ealth", wantHealth: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			unescaped, err := url.Parse("http://localhost" + tt.target)
			require.NoError(t, err)

			recorder := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = provider.Shutdown(context.WithoutCancel(t.Context())) })

			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			conf := testConfig(t)
			conf.flags = newDefaultFlags(t, nil)
			srv := newTestServer(t, conf, &service.Services{}, logger,
				api.WithTracing(provider, propagation.TraceContext{}))

			rec := httptest.NewRecorder()
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "http://localhost"+tt.target, nil)
			srv.Handler().ServeHTTP(rec, req)

			wantLines, wantSpans := 1, 1
			if tt.wantHealth {
				wantLines, wantSpans = 0, 0
			}

			accessLines := logs.FilterMessage("Success").Len() + logs.FilterMessage("Client error").Len() +
				logs.FilterMessage("Redirection").Len()

			assert.Equal(t, tt.wantHealth, rec.Code != http.StatusNotFound, "router: status %d", rec.Code)
			assert.Equal(t, tt.wantHealth, api.IsHealthPath(unescaped.EscapedPath()))
			assert.Equal(t, tt.wantHealth, api.IsQuietPath(unescaped.EscapedPath()))
			assert.Equal(t, wantLines, accessLines, "access log lines")
			assert.Len(t, serverSpans(recorder), wantSpans, "server spans")
		})
	}
}

func TestIsQuietPath(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		path string
		want bool
	}{
		{name: "health endpoint", path: healthPath, want: true},
		{name: "probe", path: readyzPath, want: true},
		{name: "info endpoint", path: info, want: true},
		{name: "metrics endpoint", path: metricsPath, want: true},
		{name: "metrics encoded letter", path: "/%6detrics", want: true},
		{name: "info encoded parent", path: "/x/%2e%2e/info", want: true},
		{name: "slash after metrics", path: "/metrics/", want: false},
		{name: "a broken escape stays as written, it is no endpoint", path: "/metrics%zz", want: false},
		{name: "root", path: "/", want: false},
		{name: "an evaluation", path: "/v1/allflags", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, api.IsQuietPath(tt.path))
		})
	}
}
