package stream_test

import (
	"context"
	"testing"
	"time"
)

// boundedContext is a context that ends after d, or with the test.
func boundedContext(tb testing.TB, d time.Duration) context.Context {
	tb.Helper()

	ctx, cancel := context.WithTimeout(tb.Context(), d)
	tb.Cleanup(cancel)

	return ctx
}

// endedContext is a context that has ended.
func endedContext() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	return ctx
}
