//go:build bench

package corehttp_test

import (
	"log/slog"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/api/opentelemetry"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// BenchmarkRelayChainSingleEvaluation serves one single-flag OFREP evaluation through the handler chain that
// api.Server builds (tracing, request logger, access log, clean path, metrics, CORS, recovery), with the access log
// on (debug level, written to a discarding writer) and the tracing off, and on with a provider that never samples.
// It reports allocations and bytes per operation; there is no assertion on the numbers.
func BenchmarkRelayChainSingleEvaluation(b *testing.B) {
	for _, traced := range []bool{false, true} {
		name := "tracing-off"
		if traced {
			name = "tracing-on-never-sample"
		}

		b.Run(name, func(b *testing.B) {
			discard := func(string, exporter.Config, *slog.Logger) events.EventManager { return discardEvents{} }

			opts := &v2Options{flags: singleRowsFlagsYAML}
			if traced {
				opts.tracer = sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.NeverSample()))
			}

			rig := buildV2(b, opts, discard)
			rig.segments = map[string][]byte{paritySegments: []byte(parityBetaSegments)}
			rig.sets = []flagspec.FlagSet{{
				Name: setName, Sources: []string{flagsObject}, SegmentSources: []string{paritySegments},
				APIKeys: []string{tenantKey},
			}}

			rig.publish(b)
			rig.poll(b)

			metrics, err := metric.NewMetrics()
			require.NoError(b, err)

			var serverOpts []api.Option

			if opts.tracer != nil {
				propagator := tracing.New(opts.tracer, nil, nil).Propagator

				serverOpts = append(serverOpts, api.WithTracing(opts.tracer, propagator))
			}

			srv, err := corehttp.New(rig.source, &corehttp.Config{
				Settings: &api.Settings{
					MonitoringPort: opsPort,
					// telemetry off whatever the environment says (OTEL_TRACES_EXPORTER, OTEL_EXPORTER_OTLP_ENDPOINT):
					// only the tracer provider of the traced row turns the tracing on
					Telemetry:                opentelemetry.Settings{SDKDisabled: true},
					Version:                  "",
					Mode:                     "",
					Host:                     "",
					MonitoringHost:           nil,
					UnixSocketMode:           nil,
					UnixSocketPath:           "",
					WebsocketAllowedOrigins:  nil,
					TLS:                      nil,
					MonitoringTLS:            nil,
					OfrepEventStream:         ofrep.EventStream{},
					ValidateFlags:            semaphore.ValidateFlagsLimits{},
					EvaluationMaxBodyBytes:   0,
					CollectorMaxBodyBytes:    0,
					ConfigSyncMinInterval:    0,
					CollectorMaxEvents:       0,
					InProcessEvaluation:      false,
					AllowContextDateTime:     false,
					DisableSSE:               false,
					DisableWebsocket:         false,
					WebsocketPingInterval:    0,
					Port:                     0,
					EnableH2C:                false,
					Debug:                    false,
					Swagger:                  false,
					Pprof:                    false,
					ExposeLegacyMetrics:      false,
					DisableVersionHeader:     false,
					DisableSemaphoreMetadata: false,
				}, Streams: rig.streams, Metrics: metrics,
				Readiness: rig.ready,
				Logger:    slog.New(slog.NewJSONHandler(nopWriter{}, &slog.HandlerOptions{Level: slog.LevelDebug})),
			}, serverOpts...)
			require.NoError(b, err)

			handler := srv.Handler()
			lean := newLeanRequest(b, http.MethodPost, "/ofrep/v1/evaluate/flags/row-rules", singleRowsBody, "")
			require.Equal(b, http.StatusOK, lean.serve(handler))

			b.ReportAllocs()

			var status int

			for b.Loop() {
				status = lean.serve(handler)
			}

			require.Equal(b, http.StatusOK, status)
		})
	}
}
