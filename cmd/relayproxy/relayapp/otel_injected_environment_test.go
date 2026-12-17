package relayapp_test

import (
	"net/http"
	"testing"

	jsonv2 "encoding/json/v2"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// Two relays run side by side in one process, each with an environment of its own that Main is given. Each one sees only
// its own variables for OpenTelemetry: the variables of the process (a third set, which would switch OpenTelemetry off
// for both) are not read.
func TestRun_OpenTelemetryReadsTheInjectedEnvironment(t *testing.T) {
	for _, name := range otlpVariables() {
		t.Setenv(name, "")
	}

	t.Setenv(envDisabled, "true")
	t.Setenv("OTEL_TRACES_EXPORTER", "none")

	tests := []struct {
		env          map[string]string
		name         string
		wantExporter string
		wantEndpoint string
	}{
		{
			name:         "console traces",
			env:          map[string]string{"OTEL_TRACES_EXPORTER": "console", "OTEL_METRICS_EXPORTER": "none"},
			wantExporter: "console",
		},
		{
			name: "traces endpoint",
			env: map[string]string{
				"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": "http://127.0.0.1:9/v1/traces", "OTEL_METRICS_EXPORTER": "none",
			},
			wantExporter: "otlp", wantEndpoint: "127.0.0.1:9",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := startRelay(t, &rigOptions{lookupEnv: func(name string) (string, bool) {
				value, ok := tt.env[name]

				return value, ok
			}})
			rig.awaitGeneration(1)

			status, body := get(t, rig.opsURL+"/info", nil)
			require.Equal(t, http.StatusOK, status)

			var info struct {
				OpenTelemetry struct {
					Traces  map[string]any `json:"traces"`
					Metrics map[string]any `json:"metrics"`
					Enabled bool           `json:"enabled"`
				} `json:"openTelemetry"`
			}

			require.NoError(t, jsonv2.Unmarshal([]byte(body), &info, jsonkit.Lenient()))

			assert.True(t, info.OpenTelemetry.Enabled, "the variables of the process switch it off: they are not read")
			assert.Nil(t, info.OpenTelemetry.Metrics)
			assert.Equal(t, tt.wantExporter, text(info.OpenTelemetry.Traces["exporter"]))
			assert.Equal(t, tt.wantEndpoint, text(info.OpenTelemetry.Traces["endpoint"]))
		})
	}
}
