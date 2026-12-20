//go:build docker

package valkeydial_test

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/valkeydial"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/pkgs/valkeyerr"
)

// A command of the client of valkeyotel, run on a real server below a request that observability.tracing.skipPaths
// skips, exports no span; the same command on a normal context exports its client span. The provider has the
// suppress filter of the relay in front of an in-memory recorder, and the client is dialled as the relay dials it.
func TestDialer_SkippedRequestExportsNoValkeySpan(t *testing.T) {
	t.Parallel()

	srv := segmenttest.StartServer(t, segmenttest.ValkeyImage)

	tests := []struct {
		name      string
		skipped   bool
		member    bool // SMISMEMBER on a set, else GET on a key
		wantSpans bool
	}{
		{name: "skipped get", skipped: true, member: false, wantSpans: false},
		{name: "skipped set membership", skipped: true, member: true, wantSpans: false},
		{name: "normal get", skipped: false, member: false, wantSpans: true},
		{name: "normal set membership", skipped: false, member: true, wantSpans: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			recorder := tracetest.NewInMemoryExporter()
			provider := sdktrace.NewTracerProvider(
				sdktrace.WithSpanProcessor(tracing.NewSuppressFilter(sdktrace.NewSimpleSpanProcessor(recorder))),
			)

			t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

			conn := valkeyConn(t, `addresses: ["`+srv.Addrs[0]+`"], forceSingleClient: true`)

			client, err := valkeydial.Dialer(
				conn.Valkey, bootstrap.LoadOptions{
					LookupEnv:          nil,
					ReadFile:           nil,
					AllowInlineSecrets: false,
					SkipRelayChecks:    false,
				}, tracing.Providers{TracerProvider: provider},
			)()
			require.NoError(t, err)
			t.Cleanup(client.Close)

			// the spans of the connection are not the subject
			recorder.Reset()

			ctx := t.Context()
			if tt.skipped {
				ctx = tracing.Suppress(ctx)
			}

			cmd := client.B().Get().Key("k").Build()
			if tt.member {
				cmd = client.B().Smismember().Key("s").Member("m").Build()
			}

			// a key that is not there answers with a nil message, which is a valid answer
			err = client.Do(ctx, cmd).Error()
			require.True(t, err == nil || valkeyerr.IsNil(err), "command failed: %v", err)

			spans := recorder.GetSpans()
			names := make([]string, 0, len(spans))

			for _, span := range spans {
				names = append(names, strings.ToUpper(span.Name))
			}

			if !tt.wantSpans {
				assert.Empty(t, names)

				return
			}

			require.NotEmpty(t, names)

			want := "GET"
			if tt.member {
				want = "SMISMEMBER"
			}

			assert.Contains(t, strings.Join(names, " "), want)
		})
	}
}
