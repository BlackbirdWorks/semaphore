package api_test

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/api/opentelemetry"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

// BenchmarkServer_FlagSetKeyAuth measures one request that authenticates with the API key of a flag set, through the
// handler of the server in flag set mode. It includes the evaluation of the endpoint, which the old benchmark of the
// middleware alone did not; allocations per operation must not increase.
func BenchmarkServer_FlagSetKeyAuth(b *testing.B) {
	apiKey := testsecret.Decode("dGVuYW50LWtleQ==")

	flags := relaymock.NewNamed(b, relaymock.Named{
		Name: "tenant", APIKeys: []string{apiKey}, Config: relaymock.FileConfig(fixtures.FlagConfigYAMLParentPath),
	})

	b.Cleanup(flags.Close)

	srv, err := api.New(&api.Settings{
		Mode:                     api.ServerModeHTTP,
		Version:                  "",
		Host:                     "",
		MonitoringHost:           nil,
		UnixSocketMode:           nil,
		UnixSocketPath:           "",
		WebsocketAllowedOrigins:  nil,
		TLS:                      nil,
		MonitoringTLS:            nil,
		OfrepEventStream:         ofrep.EventStream{},
		Telemetry:                opentelemetry.Settings{},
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
		MonitoringPort:           0,
		EnableH2C:                false,
		Debug:                    false,
		Swagger:                  false,
		Pprof:                    false,
		ExposeLegacyMetrics:      false,
		DisableVersionHeader:     false,
		DisableSemaphoreMetadata: false,
	},
		service.NewAPIKeysFrom(relaymock.Keys{Evaluation: []string{apiKey}}),
		&service.Services{MonitoringService: relaymock.NewMonitoring(flags), Metrics: &metric.Metrics{}},
		slog.New(slog.DiscardHandler), api.WithFlagSetResolver(flags))
	require.NoError(b, err)

	handler := srv.Handler()

	b.ReportAllocs()

	for b.Loop() {
		req := httptest.NewRequestWithContext(b.Context(), http.MethodPost, "/v1/allflags",
			http.NoBody)
		req.Header.Set("X-Api-Key", apiKey)
		req.Header.Set("Content-Type", "application/json")

		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		if rec.Code == http.StatusUnauthorized {
			require.NotEqual(b, http.StatusUnauthorized, rec.Code)
		}
	}
}
