package relayapp_test

import (
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

const (
	noteCollectorOff = "server.collector is not applied"
	noteExporters    = "the data collector is off"
	noteCap          = "server.streams.maxConnections"
	noteReconnectMin = "server.streams.reconnectMin"
	noteReconnectMax = "server.streams.reconnectMax"
	noteOrigins      = "server.streams.allowedOrigins"
	noteDelay        = "server.streams.sse.inactivityDelaySec"
	noteTracking     = "tracking exporters are configured and receive nothing"
	seriesCollector  = "semaphore_collect_eval_data_total"
	seriesConfig     = "semaphore_flag_configuration_total"
)

// With in-process evaluation off the start log says which settings are not applied, and the series of the routes that
// are off are not made.
func TestRunClientModeNotes(t *testing.T) {
	t.Parallel()

	const (
		collector = "  collector: {maxEvents: 5}\n"
		exporter  = "exporters:\n  audit: {kind: log}\n"
		tracking  = "exporters:\n  actions: {kind: log, eventType: tracking}\n"
	)

	tests := []struct {
		name          string
		extra         string
		inProcess     bool
		wantCollector bool
		wantExporters bool
		wantTracking  bool
		wantSeries    bool
	}{
		{name: "tracking exporter while off", extra: tracking, wantTracking: true},
		{name: "tracking exporter while on", extra: tracking, inProcess: true, wantSeries: true},
		{name: "nothing set"},
		{name: "collector set while off", extra: collector, wantCollector: true},
		{name: "collector set while on", extra: collector, inProcess: true, wantSeries: true},
		{name: "exporter while off", extra: exporter, wantExporters: true},
		{name: "exporter while on", extra: exporter, inProcess: true, wantSeries: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig, opsURL := startWithOpsMode(t, tt.extra, tt.inProcess)

			wantCount := func(want bool) int {
				if want {
					return 1
				}

				return 0
			}
			logged := rig.stderr.String()
			assert.Equal(t, wantCount(tt.wantCollector), strings.Count(logged, noteCollectorOff), logged)
			assert.Equal(t, wantCount(tt.wantExporters), strings.Count(logged, noteExporters), logged)
			assert.Equal(t, wantCount(tt.wantTracking), strings.Count(logged, noteTracking), logged)
			assertGoFeatureFlagRoutes(t, rig.url, tt.inProcess)

			metrics := scrape(t, opsURL)
			assert.Equal(t, tt.wantSeries, strings.Contains(metrics, seriesCollector))
			assert.Equal(t, tt.wantSeries, strings.Contains(metrics, seriesConfig))

			status, _ := get(t, rig.url+"/swagger/openapi.json", nil)
			assert.Equal(t, http.StatusNotFound, status)
		})
	}
}

// assertGoFeatureFlagRoutes checks over HTTP that a relay started from a file serves the routes of GO Feature Flag
// only when the file turns in-process evaluation on.
func assertGoFeatureFlagRoutes(t *testing.T, url string, wantServed bool) {
	t.Helper()

	for _, route := range []struct{ method, path string }{
		{http.MethodPost, "/v1/allflags"},
		{http.MethodPost, "/v1/feature/x/eval"},
		{http.MethodPost, "/v1/data/collector"},
		{http.MethodGet, "/v1/flag/change"},
	} {
		status, _ := doRequest(t, route.method, url+route.path, `{}`, http.Header{
			"Authorization": {"Bearer " + tenantKey}, headerContentType: {mimeJSON},
		})
		// a flag that does not exist is a 404 too: the evaluation of one flag is judged by the status of the others
		if route.path != "/v1/feature/x/eval" || !wantServed {
			assert.Equal(t, wantServed, status != http.StatusNotFound, "%s: %d", route.path, status)
		}
	}
}

// The start log names the stream settings of the file that nothing uses.
func TestRunStreamSettingNotes(t *testing.T) {
	t.Parallel()

	const (
		given = "    maxConnectionsPerKey: 2\n    maxAnonymousConnections: 3\n" +
			"    allowedOrigins: [\"https://app.example.com\"]\n"
		delay = "    sse: {enabled: true, inactivityDelaySec: 30}\n"
	)

	tests := []struct {
		name        string
		streams     string
		wantIgnored []string
	}{
		{
			name:    "both off",
			streams: given + "    sse: {inactivityDelaySec: 30}\n",
			wantIgnored: []string{
				"server.streams.maxConnectionsPerKey", "server.streams.maxAnonymousConnections",
				noteOrigins, noteDelay,
			},
		},
		{
			name:    "sse only without a public URL",
			streams: given + delay,
			wantIgnored: []string{
				noteOrigins, noteDelay,
			},
		},
		{
			name:        "cap and reconnect window with both off",
			streams:     "    maxConnections: 5\n    reconnectMin: 1s\n    reconnectMax: 2s\n",
			wantIgnored: []string{noteCap, noteReconnectMin, noteReconnectMax},
		},
		{
			name:    "sse with a public URL uses the inactivity delay",
			streams: "    sse: {enabled: true, inactivityDelaySec: 30, publicUrl: \"https://flags.example.com\"}\n",
		},
		{name: "websocket uses them all", streams: given + "    websocket: {enabled: true}\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := startRelay(t, &rigOptions{extra: "server:\n  streams:\n" + tt.streams, streamsOff: true})
			rig.awaitGeneration(1)

			logged := rig.stderr.String()

			for _, name := range []string{
				noteCap, noteReconnectMin, noteReconnectMax,
				"server.streams.maxConnectionsPerKey", "server.streams.maxAnonymousConnections",
				noteOrigins, noteDelay,
			} {
				assert.Equal(t, slices.Contains(tt.wantIgnored, name), strings.Contains(logged, `"`+name+`"`),
					"%s: %s", name, logged)
			}
		})
	}
}

// server.ops.swagger serves the API document on the ops listener, and never on the main one; with one listener nothing
// serves it (the file is refused).
func TestRunSwagger(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		ops        string
		wantStatus int
		wantServer bool
	}{
		{name: "off by default", wantStatus: http.StatusNotFound},
		{name: "on", ops: "  ops:\n    swagger: {enabled: true}\n", wantStatus: http.StatusOK},
		{
			name:       "with a public URL",
			ops:        "  ops:\n    swagger: {enabled: true, publicUrl: \"https://flags.example.com\"}\n",
			wantStatus: http.StatusOK, wantServer: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig, opsURL := startWithOpsMode(t, tt.ops, false)

			status, _ := get(t, rig.url+"/swagger/openapi.json", nil)
			assert.Equal(t, http.StatusNotFound, status)

			status, body := get(t, opsURL+"/swagger/openapi.json", nil)
			assert.Equal(t, tt.wantStatus, status)
			assert.Equal(t, tt.wantServer, strings.Contains(body, `"url":"https://flags.example.com"`))
		})
	}
}
