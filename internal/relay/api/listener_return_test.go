package api_test

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/testhelpers"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// Test_ListenerFailureReturns checks that a listener that cannot be bound ends the start when the exit handler
// returns (the default): no panic, no wait for the ops server for ever, the failure logged once.
func Test_ListenerFailureReturns(t *testing.T) {
	t.Parallel()

	tests := []struct {
		setup       func(t *testing.T, conf *testConf) []api.Option
		name        string
		wantMessage string
	}{
		{
			name:        "unix socket path is not a socket, no ops port",
			wantMessage: "Error creating Unix listener",
			setup: func(t *testing.T, conf *testConf) []api.Option {
				t.Helper()
				skipUnixSocketOnWindows(t)

				path := filepath.Join(t.TempDir(), "relay.sock")
				require.NoError(t, os.WriteFile(path, nil, 0o600))

				conf.settings.Mode = api.ServerModeUnixSocket
				conf.settings.UnixSocketPath = path

				return nil
			},
		},
		{
			name:        "unix socket path is not a socket, ops listener running",
			wantMessage: "Error creating Unix listener",
			setup: func(t *testing.T, conf *testConf) []api.Option {
				t.Helper()
				skipUnixSocketOnWindows(t)

				path := filepath.Join(t.TempDir(), "relay.sock")
				require.NoError(t, os.WriteFile(path, nil, 0o600))

				ln, port := testhelpers.ListenLocal(t)
				conf.settings.Mode = api.ServerModeUnixSocket
				conf.settings.UnixSocketPath = path
				conf.settings.MonitoringPort = port

				return []api.Option{api.WithMonitoringListener(ln)}
			},
		},
		{
			name:        "tcp port bound, ops listener running",
			wantMessage: "Error starting relay proxy",
			setup: func(t *testing.T, conf *testConf) []api.Option {
				t.Helper()

				_, port := testhelpers.ListenLocal(t)
				ln, monitoringPort := testhelpers.ListenLocal(t)
				conf.settings.Host = loopbackAddress
				conf.settings.Port = port
				conf.settings.MonitoringPort = monitoringPort

				return []api.Option{api.WithMonitoringListener(ln)}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			conf := testConfig(t)
			opts := tt.setup(t, conf)
			conf.flags = newDefaultFlags(t, nil)

			var exits atomic.Int32

			opts = append(opts, api.WithExit(func() { exits.Add(1) }))
			logger, logs := slogutil.NewObserver(slog.LevelDebug)

			srv := newTestServer(t, conf, &service.Services{}, logger, opts...)
			done := make(chan struct{})

			go func() {
				defer close(done)

				srv.StartWithContext(context.Background())
			}()

			t.Cleanup(func() {
				stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()

				srv.Stop(stopCtx)
			})

			select {
			case <-done:
			case <-time.After(10 * time.Second):
				require.Fail(t, "the start did not return after the listener failed")
			}

			var fatal []string

			for _, entry := range logs.All() {
				if entry.Level == slogkit.LevelFatal {
					fatal = append(fatal, entry.Message)
				}
			}

			assert.Equal(t, []string{tt.wantMessage}, fatal)
			assert.Equal(t, int32(1), exits.Load())
		})
	}
}

