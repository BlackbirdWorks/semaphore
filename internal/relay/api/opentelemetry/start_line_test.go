package opentelemetry_test

import (
	"bytes"
	jsonv2 "encoding/json/v2"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/api/opentelemetry"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// The start line says whether tracing is on, the protocol, the host and port of the endpoint, the sampler and
// trustedCaller, and the names of the OTLP headers: never their values, which carry API keys, and never the userinfo
// of the endpoint. A warning follows when tracing was asked for and no span can leave.
func TestLogStart(t *testing.T) {
	// the value is built from base64 so that no secret literal is in the source
	apiKey := testsecret.Decode("c2VjcmV0LWFwaS1rZXktdmFsdWU=")

	tests := []struct {
		name     string
		env      map[string]string
		settings opentelemetry.Settings
		want     map[string]any
		wantWarn string
	}{
		{
			name: "on with headers and a trusted caller",
			env: map[string]string{
				"OTEL_EXPORTER_OTLP_ENDPOINT": "https://user:" + apiKey + "@agent.example:4318/v1/traces",
				"OTEL_EXPORTER_OTLP_HEADERS":  "api-key=" + apiKey + ",x-team=" + apiKey,
				"OTEL_TRACES_SAMPLER":         "parentbased_traceidratio",
				"OTEL_TRACES_SAMPLER_ARG":     "0.25",
			},
			settings: opentelemetry.Settings{TrustedCaller: true},
			want: map[string]any{
				"msg": "OpenTelemetry", "enabled": true, "trusted_caller": true,
				"otlp_header_names": []any{"api-key", "x-team"},
				"traces": map[string]any{
					"exporter": "otlp", "protocol": "http/protobuf", "endpoint": "agent.example:4318",
					"source": "environment", "sampler": "parentbased_traceidratio(0.25)", "sampler_source": "environment",
				},
			},
		},
		{
			name:     "sampler zero keeps nothing",
			env:      map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": "http://agent.example:4318", "OTEL_TRACES_SAMPLER": "always_off"},
			wantWarn: "the sampler always_off keeps no trace",
		},
		{
			name:     "no endpoint, an exporter only",
			env:      map[string]string{"OTEL_TRACES_EXPORTER": "otlp"},
			wantWarn: "no endpoint is set: the OTLP exporter sends to the default localhost:4318",
		},
		{
			name:     "endpoint set but the SDK disabled",
			env:      map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": "http://agent.example:4318", "OTEL_SDK_DISABLED": "true"},
			wantWarn: "an endpoint is set but OTEL_SDK_DISABLED=true: no span is exported",
		},
		{
			name: "endpoint set but the exporter none",
			env: map[string]string{
				"OTEL_EXPORTER_OTLP_ENDPOINT": "http://agent.example:4318", "OTEL_TRACES_EXPORTER": "none",
				"OTEL_METRICS_EXPORTER": "none",
			},
			wantWarn: "an endpoint is set but the exporters of the traces and of the metrics are none: no span is exported",
		},
		{
			name: "off with nothing set",
			want: map[string]any{
				"msg": "OpenTelemetry", "enabled": false, "reason": "no endpoint or exporter configured",
				"trusted_caller": false,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, name := range []string{
				"OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_EXPORTER_OTLP_HEADERS", "OTEL_TRACES_SAMPLER", "OTEL_TRACES_SAMPLER_ARG",
				"OTEL_TRACES_EXPORTER", "OTEL_METRICS_EXPORTER", "OTEL_SDK_DISABLED",
			} {
				t.Setenv(name, tt.env[name])
			}

			svc := opentelemetry.NewOtelService(opentelemetry.WithSpanExporter(&recordingExporter{}))
			require.NoError(t, svc.Init(t.Context(), &tt.settings))
			require.NoError(t, svc.InitMetrics(t.Context(), &tt.settings))

			t.Cleanup(func() { _ = svc.Stop(t.Context()) })

			var out bytes.Buffer

			svc.LogStart(t.Context(), slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{
				ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
					if a.Key == slog.TimeKey {
						return slog.Attr{}
					}

					return a
				},
			})), &tt.settings)

			text := out.String()
			assert.NotContains(t, text, apiKey)
			assert.NotContains(t, text, "user:")
			assert.NotContains(t, text, "/v1/traces")

			lines := strings.Split(strings.TrimSpace(text), "\n")

			var line map[string]any

			require.NoError(t, jsonv2.Unmarshal([]byte(lines[0]), &line, jsonkit.Lenient()))
			delete(line, "level")

			if tt.want != nil {
				for key, want := range tt.want {
					assert.Equal(t, want, line[key], key)
				}
			}

			if tt.wantWarn == "" {
				assert.Len(t, lines, 1, "no warning")

				return
			}

			require.Len(t, lines, 2)

			var warn map[string]any

			require.NoError(t, jsonv2.Unmarshal([]byte(lines[1]), &warn, jsonkit.Lenient()))
			assert.Equal(t, "WARN", warn["level"])
			assert.Equal(t, tt.wantWarn, warn["reason"])
		})
	}
}
