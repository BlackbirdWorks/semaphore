package relayapp_test

import (
	jsonv2 "encoding/json/v2"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// Two relays run side by side in one process, each with an environment of its own that Main is given. Each one
// sees only its own variables for OpenTelemetry: the variables of the process (a third set, which would switch
// OpenTelemetry off for both) are not read.
func TestRun_OpenTelemetryReadsTheInjectedEnvironment(t *testing.T) {
	for _, name := range otlpVariables() {
		t.Setenv(name, "")
	}

	t.Setenv(envDisabled, "true")
	t.Setenv(envTracesEx, "none")

	tests := []struct {
		env          map[string]string
		name         string
		wantExporter string
		wantEndpoint string
	}{
		{
			name:         "console traces",
			env:          map[string]string{envTracesEx: exporterCons, envMetricsEx: exporterNone},
			wantExporter: exporterCons,
		},
		{
			name:         "traces endpoint",
			env:          map[string]string{envTracesURL: "http://127.0.0.1:9/v1/traces", envMetricsEx: exporterNone},
			wantExporter: "otlp", wantEndpoint: "127.0.0.1:9",
		},
	}

	rigs := make([]*relayRig, len(tests))

	// both relays are running when either is asked
	for i := range tests {
		env := tests[i].env
		rigs[i] = startRelay(t, &rigOptions{lookupEnv: func(name string) (string, bool) {
			value, ok := env[name]

			return value, ok
		}})
	}

	for i, tt := range tests {
		rigs[i].awaitGeneration(1)

		status, body := get(t, rigs[i].opsURL+"/info", nil)
		require.Equal(t, http.StatusOK, status, tt.name)

		var info struct {
			OpenTelemetry struct {
				Traces  map[string]any `json:"traces"`
				Metrics map[string]any `json:"metrics"`
				Enabled bool           `json:"enabled"`
			} `json:"openTelemetry"`
		}

		require.NoError(t, jsonv2.Unmarshal([]byte(body), &info, jsonkit.Lenient()))

		assert.True(t, info.OpenTelemetry.Enabled, "%s: the variables of the process switch it off: not read", tt.name)
		assert.Nil(t, info.OpenTelemetry.Metrics, tt.name)
		assert.Equal(t, tt.wantExporter, text(info.OpenTelemetry.Traces["exporter"]), tt.name)
		assert.Equal(t, tt.wantEndpoint, text(info.OpenTelemetry.Traces["endpoint"]), tt.name)
	}
}
