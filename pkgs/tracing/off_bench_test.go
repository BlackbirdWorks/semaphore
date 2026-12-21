package tracing_test

import (
	"context"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// BenchmarkSpanStartTracingOff reports the allocations of a span start and end when tracing is off, with an empty
// context and with a context that holds a recording span of the caller.
func BenchmarkSpanStartTracingOff(b *testing.B) {
	tracer := tracing.Providers{}.Tracer()

	provider := sdktrace.NewTracerProvider()

	//nolint:errcheck // benchmark measures steady-state call
	b.Cleanup(func() { _ = provider.Shutdown(context.Background()) })

	recording, parent := provider.Tracer("bench").Start(context.Background(), "parent")
	defer parent.End()

	for name, ctx := range map[string]context.Context{
		"empty":     context.Background(),
		"recording": recording,
	} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				_, span := tracer.Start(ctx, "work")
				span.End()
			}
		})
	}
}
