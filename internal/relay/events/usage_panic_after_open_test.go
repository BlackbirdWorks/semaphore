package events_test

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/sdk/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
)

// panicEndProcessor is a span processor that panics when a span ends: a failure after the Open of the source returned.
type panicEndProcessor struct{}

func (panicEndProcessor) OnStart(context.Context, trace.ReadWriteSpan) {}
func (panicEndProcessor) OnEnd(trace.ReadOnlySpan)                     { panic("end of span") }
func (panicEndProcessor) Shutdown(context.Context) error               { return nil }
func (panicEndProcessor) ForceFlush(context.Context) error             { return nil }

// signalCloser reports each close on a channel.
type signalCloser struct{ closed chan struct{} }

func (c *signalCloser) Close() error {
	c.closed <- struct{}{}

	return nil
}

// A panic after the Open of the source returned (here the end of the span of the open) is an error of that open, and
// the store that the Open acquired is closed exactly once: the panic must not leak it.
func TestRuntime_UsageReader_PanicAfterOpenClosesTheAcquiredStore(t *testing.T) {
	t.Parallel()

	closer := &signalCloser{closed: make(chan struct{}, 4)}

	def := lazyDef("a", func(context.Context) (usage.Store, io.Closer, error) { return nil, closer, nil })
	def.Usage.Tracing = tracing.New(trace.NewTracerProvider(trace.WithSpanProcessor(panicEndProcessor{})), nil, nil)

	runtime := events.NewRuntime(&events.RuntimeConfig{})
	require.NoError(t, runtime.Start(t.Context(), make(chan flagruntime.Change)))
	shutdownOnCleanup(t, runtime)

	_, err := runtime.Apply(t.Context(), []events.ExporterDef{def}, nil)
	require.NoError(t, err)

	_, _, err = runtime.UsageReader(t.Context(), "u")
	require.ErrorIs(t, err, events.ErrUsageOpenPanic)
	require.ErrorIs(t, err, usage.ErrStore)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	select {
	case <-closer.closed:
	case <-ctx.Done():
		require.Fail(t, "the store acquired by the open was not closed")
	}

	_, err = runtime.Shutdown(ctx)
	require.NoError(t, err)
	require.Empty(t, closer.closed, "the store closes exactly once")
}
