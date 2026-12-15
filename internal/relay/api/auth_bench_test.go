package api_test

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testdata/mock"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

// BenchmarkServer_FlagSetKeyAuth measures one request that authenticates with the API key of a flag set, through the
// handler of the server in flag set mode. It includes the evaluation of the endpoint, which the old benchmark of the
// middleware alone did not; allocations per operation must not increase.
func BenchmarkServer_FlagSetKeyAuth(b *testing.B) {
	apiKey := testsecret.Decode("dGVuYW50LWtleQ==")

	flags := mock.NewNamed(b, mock.Named{
		Name: "tenant", APIKeys: []string{apiKey}, Config: mock.FileConfig(fixtures.FlagConfigYAMLParentPath),
	})

	b.Cleanup(flags.Close)

	srv, err := api.New(&api.Settings{Mode: api.ServerModeHTTP},
		service.NewAPIKeysFrom(mock.Keys{Evaluation: []string{apiKey}}),
		&service.Services{MonitoringService: mock.NewMonitoring(flags), Metrics: &metric.Metrics{}},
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
