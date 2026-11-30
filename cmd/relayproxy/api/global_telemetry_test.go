package api_test

import (
	"context"
	"fmt"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/api"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
	"github.com/blackbirdworks/semaphore/testhelpers"
)

// WithGlobalTelemetry makes the server install its tracer provider (a no-op one when OpenTelemetry is off) as the
// process-wide one when it starts; without the option the global provider is left alone. The tracer provider of the
// process is global state: the rows run one after the other and put back what they found.
//
//nolint:paralleltest // the global tracer provider of the process is the thing under test
func TestWithGlobalTelemetry(t *testing.T) {
	tests := []struct {
		name          string
		opts          []api.Option
		wantInstalled bool
	}{
		{name: "no option", wantInstalled: false},
		{name: "with the option", opts: []api.Option{api.WithGlobalTelemetry()}, wantInstalled: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := otel.GetTracerProvider()
			sentinel := sdktrace.NewTracerProvider()

			otel.SetTracerProvider(sentinel)
			t.Cleanup(func() {
				otel.SetTracerProvider(before)
				require.NoError(t, sentinel.Shutdown(context.Background()))
			})

			listener, port := testhelpers.ListenLocal(t)
			conf := &testConf{settings: api.Settings{Mode: api.ServerModeHTTP, Port: port}}
			conf.flags = newDefaultFlags(t, nil)

			t.Cleanup(conf.flags.Close)

			srv := newTestServer(t, conf, &service.Services{}, slog.New(slog.DiscardHandler),
				append([]api.Option{api.WithListener(listener)}, tt.opts...)...)

			go srv.StartWithContext(context.Background())

			t.Cleanup(func() { srv.Stop(context.Background()) })

			waitForServer(t, fmt.Sprintf(httpLocalhostD, port))

			_, isNoop := otel.GetTracerProvider().(noop.TracerProvider)
			assert.Equal(t, tt.wantInstalled, isNoop)
			assert.Equal(t, !tt.wantInstalled, otel.GetTracerProvider() == trace.TracerProvider(sentinel))
		})
	}
}
