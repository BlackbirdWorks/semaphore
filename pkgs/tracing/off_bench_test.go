package tracing_test

import (
	"context"
	"testing"

	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// BenchmarkSpanStartTracingOff reports the allocations of a span start and end when tracing is off.
func BenchmarkSpanStartTracingOff(b *testing.B) {
	tracer := tracing.Providers{}.Tracer()
	ctx := context.Background()

	b.ReportAllocs()

	for b.Loop() {
		_, span := tracer.Start(ctx, "work")
		span.End()
	}
}
