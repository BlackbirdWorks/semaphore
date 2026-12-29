package relayapp_test

import (
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

const (
	noteCollectorOff = "server.collector is not applied"
	noteExporters    = "the data collector is off"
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
	)

	tests := []struct {
		name          string
		extra         string
		inProcess     bool
		wantCollector bool
		wantExporters bool
		wantSeries    bool
	}{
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

			metrics := scrape(t, opsURL)
			assert.Equal(t, tt.wantSeries, strings.Contains(metrics, seriesCollector))
			assert.Equal(t, tt.wantSeries, strings.Contains(metrics, seriesConfig))

			status, _ := get(t, rig.url+"/swagger/openapi.json", nil)
			assert.Equal(t, http.StatusNotFound, status)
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
