package api_test

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/api"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/testdata/mock"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	// bulkPath reads the body of its request, which the dump keeps.
	bulkPath        = "/ofrep/v1/evaluate/flags"
	smallBody       = "small body"
	requestInfoLog  = "Request info"
	truncatedMarker = "... truncated ..."
)

// bodyDumpLogs sends one POST with body to path of a server whose logger has level, and returns the bodies that the
// server logged.
func bodyDumpLogs(t *testing.T, level slog.Level, path, body string) []string {
	t.Helper()

	logger, logs := slogutil.NewObserver(level)
	conf := testConfig(t)
	conf.flags = newDefaultFlags(t, nil)
	conf.keys = mock.Keys{Admin: []string{adminKey}}
	srv := newTestServer(t, conf, &service.Services{Metrics: &metric.Metrics{}}, logger)

	t.Cleanup(conf.flags.Close)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Api-Key", adminKey)
	srv.Handler().ServeHTTP(httptest.NewRecorder(), req)

	var dumped []string

	for _, entry := range logs.All() {
		if entry.Message != requestInfoLog {
			continue
		}

		logged, ok := entry.ContextMap()["request_body"].(string)
		require.True(t, ok)

		dumped = append(dumped, logged)
	}

	return dumped
}

// The body that a handler read is logged at the debug level, cut at 8 KiB; never on the validation of flag files, never
// when the debug level is off.
func TestServer_BodyDump(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		path       string
		body       string
		wantLogged []string
		level      slog.Level
	}{
		{
			name: "small body", level: slog.LevelDebug, path: bulkPath, body: smallBody,
			wantLogged: []string{smallBody},
		},
		{
			name: "large body", level: slog.LevelDebug, path: bulkPath, body: strings.Repeat("x", 20*1024),
			wantLogged: []string{strings.Repeat("x", 8192) + truncatedMarker},
		},
		{
			name: "body of 8 KiB is not cut", level: slog.LevelDebug, path: bulkPath,
			body: strings.Repeat("y", 8192), wantLogged: []string{strings.Repeat("y", 8192)},
		},
		{name: "validate endpoint", level: slog.LevelDebug, path: "/admin/v1/flags/validate", body: smallBody},
		{name: "info level", level: slog.LevelInfo, path: bulkPath, body: smallBody},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.wantLogged, bodyDumpLogs(t, tt.level, tt.path, tt.body))
		})
	}
}

func BenchmarkServer_BodyDump(b *testing.B) {
	logger, _ := slogutil.NewObserver(slog.LevelDebug)
	flags := newDefaultFlags(b, nil)

	b.Cleanup(flags.Close)

	srv := api.New(&api.Settings{Mode: api.ServerModeHTTP}, service.NewAPIKeysFrom(mock.Keys{}),
		&service.Services{MonitoringService: mock.NewMonitoring(flags), Metrics: &metric.Metrics{}}, logger,
		api.WithFlagSetResolver(flags))
	handler := srv.Handler()

	for name, size := range map[string]int{smallBody: 100, "large body": 1024 * 1024} {
		body := strings.Repeat("x", size)

		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				req := httptest.NewRequestWithContext(b.Context(), http.MethodPost, bulkPath, strings.NewReader(body))
				req.Header.Set("Content-Type", "application/json")
				handler.ServeHTTP(httptest.NewRecorder(), req)
			}
		})
	}
}
