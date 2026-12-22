package api_test

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/testhelpers"
)

func TestServer_ShutdownBeforeStartClosesInjectedListeners(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		withMonitoring bool
		wantMainClosed bool
		wantMonClosed  bool
	}{
		{name: "main listener only", withMonitoring: false, wantMainClosed: true, wantMonClosed: false},
		{name: "main and monitoring listeners", withMonitoring: true, wantMainClosed: true, wantMonClosed: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mainLn, mainPort := testhelpers.ListenLocal(t)
			settings := api.Settings{Mode: api.ServerModeHTTP, Host: loopbackAddress, Port: mainPort}
			opts := []api.Option{api.WithListener(mainLn)}

			var monCloser interface{ Close() error }

			if tt.withMonitoring {
				ln, monPort := testhelpers.ListenLocal(t)
				settings.MonitoringPort = monPort

				opts = append(opts, api.WithMonitoringListener(ln))
				monCloser = ln
			}

			srv, err := api.New(
				&settings, service.APIKeys{}, &service.Services{}, slog.New(slog.DiscardHandler), opts...,
			)
			require.NoError(t, err)
			require.NoError(t, srv.Shutdown(t.Context()))

			_, acceptErr := mainLn.Accept()
			assert.Equal(t, tt.wantMainClosed, acceptErr != nil, "main listener close state mismatch")

			if monCloser != nil {
				assert.Equal(t, tt.wantMonClosed, monCloser.Close() != nil, "monitoring listener close state mismatch")
			}
		})
	}
}
