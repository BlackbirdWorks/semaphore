package tracing_test

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"testing"

	"github.com/aws/smithy-go/tracing/smithyoteltracing"
	"github.com/redis/go-redis/extra/redisotel/v9"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// Below a suppressed context no instrumentation of a client exports a span, whatever the sampler of the provider is
// (also one that ignores the parent); on a context that is not suppressed the same calls export their spans.
// valkey-go is not in the rows: valkeyotel starts its spans with the tracer of the provider it is given
// (tracer.Start(ctx, ...) in valkeyotel/valkey.go), the same call as the raw row.
func TestSuppressedClientsExportNothing(t *testing.T) {
	t.Parallel()

	samplers := map[string]sdktrace.Sampler{
		"always_on":             sdktrace.AlwaysSample(),
		"ratio 1":               sdktrace.TraceIDRatioBased(1),
		"parentbased_always_on": sdktrace.ParentBased(sdktrace.AlwaysSample()),
	}
	clients := map[string]func(t *testing.T, ctx context.Context, providers tracing.Providers){
		"raw tracer": func(_ *testing.T, ctx context.Context, providers tracing.Providers) {
			_, span := providers.TracerProvider.Tracer("raw").Start(ctx, "raw")
			span.End()
		},
		"go-redis": func(t *testing.T, ctx context.Context, providers tracing.Providers) {
			t.Helper()

			rdb := redis.NewClient(&redis.Options{
				Addr:       "unreachable.invalid:6379",
				MaxRetries: -1,
				Dialer: func(context.Context, string, string) (net.Conn, error) {
					return nil, net.ErrClosed
				},
			})

			t.Cleanup(func() { assert.NoError(t, rdb.Close()) })
			require.NoError(t, redisotel.InstrumentTracing(rdb, redisotel.WithTracerProvider(providers.TracerProvider)))

			assert.Error(t, rdb.Ping(ctx).Err())
		},
		"aws sdk": func(_ *testing.T, ctx context.Context, providers tracing.Providers) {
			_, span := smithyoteltracing.Adapt(providers.TracerProvider).Tracer("aws").StartSpan(ctx, "GetObject")
			span.End()
		},
		"http transport": func(t *testing.T, ctx context.Context, providers tracing.Providers) {
			t.Helper()

			req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://example.test/x", http.NoBody)
			require.NoError(t, err)

			resp, err := providers.Transport(&recordingTransport{status: http.StatusOK}).RoundTrip(req)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())
		},
	}

	for samplerName, sampler := range samplers {
		for clientName, call := range clients {
			for _, suppressed := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s/%s/suppressed=%t", samplerName, clientName, suppressed), func(t *testing.T) {
					t.Parallel()

					sink := tracetest.NewSpanRecorder()
					provider := sdktrace.NewTracerProvider(
						sdktrace.WithSampler(sampler),
						sdktrace.WithSpanProcessor(tracing.NewSuppressFilter(sink)),
					)

					t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

					ctx := t.Context()
					if suppressed {
						ctx = tracing.Suppress(ctx)
					}

					call(t, ctx, tracing.New(provider, nil, nil))

					if suppressed {
						assert.Empty(t, calledSpans(sink))
					} else {
						assert.NotEmpty(t, calledSpans(sink))
					}
				})
			}
		}
	}
}

// calledSpans are the spans of the calls of the test. The "redis.dial" spans are left out: go-redis opens its pooled
// connections on a goroutine with a context of its own (context.Background in internal/pool/pool.go, queuedNewConn),
// so the context of the request, and the mark, never reach the dial; it is the background work of the pool, whichever
// path asked for the connection.
func calledSpans(sink *tracetest.SpanRecorder) []string {
	var names []string

	for _, span := range sink.Ended() {
		if span.Name() != "redis.dial" {
			names = append(names, span.Name())
		}
	}

	return names
}
