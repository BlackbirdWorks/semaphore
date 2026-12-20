package events_test

import (
	"context"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
)

// countCloser counts its closes.
type countCloser struct{ closes atomic.Int32 }

type readResult struct {
	reader *usage.Client
	err    error
}

// gateCloser is a closer that waits for its gate, as the close of a store waits for the network.
type gateCloser struct {
	gate    chan struct{}
	closing chan struct{}
}

// panicTracerProvider is a tracer provider whose tracer panics (the embedded provider is nil): a failure in the code
// around the Open of the source.
type panicTracerProvider struct{ trace.TracerProvider }

func (c *countCloser) Close() error {
	c.closes.Add(1)

	return nil
}

// lazyDef is an entry of usage records named "u" whose reader opens through open.
func lazyDef(identity string, open func(context.Context) (usage.Store, io.Closer, error)) events.ExporterDef {
	return lazyDefKind("valkey", identity, open)
}

// lazyDefKind is [lazyDef] for an exporter of the kind.
func lazyDefKind(kind, identity string, open func(context.Context) (usage.Store, io.Closer, error)) events.ExporterDef {
	def := events.NewExporterDef(&events.ExporterDefParams{
		Name:     "u",
		Kind:     kind,
		Identity: identity,
		Exporter: echoExporter{},
		Closer:   &closeFlag{},
		Config: exporter.Config{
			Exporter:         nil,
			Now:              nil,
			FlushInterval:    0,
			MaxEventInMemory: 0,
			MaxQueuedEvents:  0,
			MaxBytes:         0,
			MaxFlushBackoff:  0,
			RetryMaxElapsed:  0,
		},
	})
	def.EventType = events.EventTypeUsage
	def.Usage = &events.UsageSource{Open: open}

	return def
}

// lazyRuntime is a started runtime that holds the entry.
func lazyRuntime(t *testing.T, defs ...events.ExporterDef) *events.Runtime {
	t.Helper()

	runtime := events.NewRuntime(&events.RuntimeConfig{})

	require.NoError(t, runtime.Start(context.Background(), make(chan flagruntime.Change)))
	shutdownOnCleanup(t, runtime)

	_, err := runtime.Apply(context.Background(), defs, nil)
	require.NoError(t, err)

	return runtime
}

func readAsync(ctx context.Context, runtime *events.Runtime) <-chan readResult {
	out := make(chan readResult, 1)

	go func() {
		reader, _, err := runtime.UsageReader(ctx, "u")
		out <- readResult{reader: reader, err: err}
	}()

	return out
}

// The first request leaves during a slow open: the open goes on, it does not see the end of that request, and the
// second request gets the reader of the one open.
func TestRuntime_UsageReader_FirstRequestCancelledDuringOpen(t *testing.T) {
	t.Parallel()

	var opens atomic.Int32

	started, release := make(chan struct{}), make(chan struct{})
	openCtxErr := make(chan error, 1)

	runtime := lazyRuntime(t, lazyDef("a", func(ctx context.Context) (usage.Store, io.Closer, error) {
		opens.Add(1)
		close(started)
		<-release

		openCtxErr <- ctx.Err()

		return nil, &countCloser{}, nil
	}))

	ctx, cancel := context.WithCancel(context.Background())
	first := readAsync(ctx, runtime)

	<-started
	cancel()

	got := <-first
	require.ErrorIs(t, got.err, context.Canceled)
	require.ErrorIs(t, got.err, usage.ErrStore)

	second := readAsync(context.Background(), runtime)

	close(release)

	got = <-second
	require.NoError(t, got.err)
	assert.NotNil(t, got.reader)
	require.NoError(t, <-openCtxErr, "the open does not end with the request that started it")
	assert.Equal(t, int32(1), opens.Load())
}

// A request that waits for an open in flight leaves when its own context ends, and the open is not disturbed.
func TestRuntime_UsageReader_WaiterLeavesWhenItsContextEnds(t *testing.T) {
	t.Parallel()

	var opens atomic.Int32

	started, release := make(chan struct{}), make(chan struct{})

	runtime := lazyRuntime(t, lazyDef("a", func(context.Context) (usage.Store, io.Closer, error) {
		opens.Add(1)
		close(started)
		<-release

		return nil, &countCloser{}, nil
	}))

	opener := readAsync(context.Background(), runtime)

	<-started

	ctx, cancel := context.WithCancel(context.Background())
	waiter := readAsync(ctx, runtime)

	cancel()

	got := <-waiter
	require.ErrorIs(t, got.err, context.Canceled)
	assert.Nil(t, got.reader)

	close(release)

	got = <-opener
	require.NoError(t, got.err)
	assert.NotNil(t, got.reader)
	assert.Equal(t, int32(1), opens.Load())
}

// A failed open is not kept: the next read opens again.
func TestRuntime_UsageReader_FailedOpenIsRetried(t *testing.T) {
	t.Parallel()

	var opens atomic.Int32

	closer := &countCloser{}

	runtime := lazyRuntime(t, lazyDef("a", func(context.Context) (usage.Store, io.Closer, error) {
		if opens.Add(1) == 1 {
			return nil, nil, assert.AnError
		}

		return nil, closer, nil
	}))

	_, _, err := runtime.UsageReader(context.Background(), "u")
	require.ErrorIs(t, err, assert.AnError)
	require.ErrorIs(t, err, usage.ErrStore)

	reader, name, err := runtime.UsageReader(context.Background(), "u")
	require.NoError(t, err)
	assert.NotNil(t, reader)
	assert.Equal(t, "u", name)

	again, _, err := runtime.UsageReader(context.Background(), "u")
	require.NoError(t, err)
	assert.Same(t, reader, again)
	assert.Equal(t, int32(2), opens.Load())
	assert.Zero(t, closer.closes.Load())
}

// The open is bounded by the connect timeout of the relay, and a failure is not kept.
func TestRuntime_UsageReader_OpenTimeout(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		var (
			opens    atomic.Int32
			deadline atomic.Value
		)

		begin := time.Now()

		runtime := events.NewRuntime(&events.RuntimeConfig{})
		require.NoError(t, runtime.Start(context.Background(), make(chan flagruntime.Change)))

		_, err := runtime.Apply(context.Background(), []events.ExporterDef{
			lazyDef("a", func(ctx context.Context) (usage.Store, io.Closer, error) {
				opens.Add(1)

				at, _ := ctx.Deadline()
				deadline.Store(at)
				<-ctx.Done()

				return nil, nil, ctx.Err()
			}),
		}, nil)
		require.NoError(t, err)

		_, _, err = runtime.UsageReader(context.Background(), "u")
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorIs(t, err, usage.ErrStore)
		assert.Equal(t, begin.Add(bootstrap.DefaultConnectTimeout), deadline.Load())

		_, _, err = runtime.UsageReader(context.Background(), "u")
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Equal(t, int32(2), opens.Load(), "a timed out open is retried by the next read")

		_, err = runtime.Shutdown(context.Background())
		require.NoError(t, err)
	})
}

// A reader that leaves while its store opens closes that store once and answers the waiting request with a closed
// error; the closed reader never opens again. The reader that took its place opens its own store.
func TestRuntime_UsageReader_ClosedDuringOpenAndAfterClose(t *testing.T) {
	t.Parallel()

	var opens atomic.Int32

	started, release := make(chan struct{}), make(chan struct{})
	closer := &signalCloser{closed: make(chan struct{}, 4)}

	runtime := lazyRuntime(t, lazyDef("a", func(context.Context) (usage.Store, io.Closer, error) {
		opens.Add(1)
		close(started)
		<-release

		return nil, closer, nil
	}))

	pending := readAsync(context.Background(), runtime)

	<-started

	_, err := runtime.Apply(context.Background(), []events.ExporterDef{
		lazyDef("b", func(context.Context) (usage.Store, io.Closer, error) { return nil, &countCloser{}, nil }),
	}, nil)
	require.NoError(t, err)

	close(release)

	got := <-pending
	require.ErrorIs(t, got.err, events.ErrUsageReaderClosed)
	require.ErrorIs(t, got.err, usage.ErrStore)

	// the open closes the orphan after it released the waiter, so the close is awaited, not assumed
	await(t, closer.closed, "the orphan store to be closed")

	reader, _, err := runtime.UsageReader(context.Background(), "u")
	require.NoError(t, err)
	assert.NotNil(t, reader, "the new entry reads through its own store")
	assert.Equal(t, int32(1), opens.Load())

	_, err = runtime.Shutdown(context.Background())
	require.NoError(t, err)
	assert.Empty(t, closer.closed, "the store that opened for a reader that left is closed once")
}

// The closer of an open store is closed once when the reader leaves, however often it is replaced or stopped.
func TestRuntime_UsageReader_CloserClosedOnce(t *testing.T) {
	t.Parallel()

	closer := &countCloser{}

	runtime := lazyRuntime(t, lazyDef("a", func(context.Context) (usage.Store, io.Closer, error) {
		return nil, closer, nil
	}))

	_, _, err := runtime.UsageReader(context.Background(), "u")
	require.NoError(t, err)
	assert.Zero(t, closer.closes.Load())

	_, err = runtime.Apply(context.Background(), nil, nil)
	require.NoError(t, err)
	assert.Equal(t, int32(1), closer.closes.Load())

	_, err = runtime.Shutdown(context.Background())
	require.NoError(t, err)
	assert.Equal(t, int32(1), closer.closes.Load())

	_, _, err = runtime.UsageReader(context.Background(), "u")
	require.ErrorIs(t, err, events.ErrNoUsageStore)
}

// A panic of Open is an error of that open: the waiting request is released with a store error, nothing is kept, and
// the next read opens again.
func TestRuntime_UsageReader_OpenPanicIsAnErrorAndRetried(t *testing.T) {
	t.Parallel()

	var opens atomic.Int32

	runtime := lazyRuntime(t, lazyDef("a", func(context.Context) (usage.Store, io.Closer, error) {
		if opens.Add(1) == 1 {
			panic("boom")
		}

		return nil, &countCloser{}, nil
	}))

	_, _, err := runtime.UsageReader(context.Background(), "u")
	require.ErrorIs(t, err, events.ErrUsageOpenPanic)
	require.ErrorIs(t, err, usage.ErrStore)
	assert.NotContains(t, err.Error(), "boom")

	reader, _, err := runtime.UsageReader(context.Background(), "u")
	require.NoError(t, err)
	assert.NotNil(t, reader)
	assert.Equal(t, int32(2), opens.Load())
}

// A panic in Open releases every concurrent waiter sharing that in-flight open, without leaking the panic value, and
// lets the next read retry.
func TestRuntime_UsageReader_OpenPanicReleasesConcurrentWaiters(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const waiters = 4

		var opens atomic.Int32

		started, release := make(chan struct{}), make(chan struct{})

		runtime := events.NewRuntime(&events.RuntimeConfig{})
		require.NoError(t, runtime.Start(context.Background(), make(chan flagruntime.Change)))

		_, err := runtime.Apply(context.Background(), []events.ExporterDef{
			lazyDef("a", func(context.Context) (usage.Store, io.Closer, error) {
				if opens.Add(1) == 1 {
					close(started)
					<-release
					panic("boom")
				}

				return nil, &countCloser{}, nil
			}),
		}, nil)
		require.NoError(t, err)

		pending := make([]<-chan readResult, waiters)
		for i := range pending {
			pending[i] = readAsync(context.Background(), runtime)
		}

		<-started
		synctest.Wait()
		close(release)

		for i, ch := range pending {
			got := <-ch
			require.ErrorIs(t, got.err, events.ErrUsageOpenPanic, "waiter %d", i)
			require.ErrorIs(t, got.err, usage.ErrStore, "waiter %d", i)
			assert.NotContains(t, got.err.Error(), "boom", "waiter %d", i)
		}

		reader, _, err := runtime.UsageReader(context.Background(), "u")
		require.NoError(t, err)
		assert.NotNil(t, reader)
		assert.Equal(t, int32(2), opens.Load())

		_, err = runtime.Shutdown(context.Background())
		require.NoError(t, err)
	})
}

// The context of the open does not carry the request logger: a line of the open must not get the fields of one request.
func TestRuntime_UsageReader_OpenContextHoldsNoRequestLogger(t *testing.T) {
	t.Parallel()

	logger := slog.New(slog.DiscardHandler)
	seen := make(chan *slog.Logger, 1)

	runtime := lazyRuntime(t, lazyDef("a", func(ctx context.Context) (usage.Store, io.Closer, error) {
		seen <- logctx.From(ctx)

		return nil, &countCloser{}, nil
	}))

	_, _, err := runtime.UsageReader(logctx.With(context.Background(), logger), "u")
	require.NoError(t, err)
	assert.NotSame(t, logger, <-seen)
}

func (c *gateCloser) Close() error {
	close(c.closing)
	<-c.gate

	return nil
}

// The store that opened for a reader that left is closed after the waiting request was answered: the request leaves
// with the closed error while the close of the store still waits. With the close before the answer the request waits
// for it (a bounded failure here).
func TestRuntime_UsageReader_OrphanStoreCloseDoesNotHoldWaiters(t *testing.T) {
	t.Parallel()

	started, release := make(chan struct{}), make(chan struct{})
	closer := &gateCloser{gate: make(chan struct{}), closing: make(chan struct{})}

	runtime := lazyRuntime(t, lazyDef("a", func(context.Context) (usage.Store, io.Closer, error) {
		close(started)
		<-release

		return nil, closer, nil
	}))

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	pending := readAsync(ctx, runtime)

	<-started

	_, err := runtime.Apply(context.Background(), nil, nil)
	require.NoError(t, err)

	close(release)

	select {
	case got := <-pending:
		require.ErrorIs(t, got.err, events.ErrUsageReaderClosed)
	case <-ctx.Done():
		require.Fail(t, "the waiting request waits for the close of the orphan store")
	}

	select {
	case <-closer.closing:
	case <-ctx.Done():
		require.Fail(t, "the orphan store was not closed")
	}

	close(closer.gate)
}

// A panic outside the Open of the source (here in the tracer of the open) is an error of that open: the lock is
// released, every request that waits for the open gets a store error and the process lives.
func TestRuntime_UsageReader_PanicAroundOpenReleasesWaiters(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		waiters int
	}{
		{name: "one waiter", waiters: 1},
		{name: "several waiters", waiters: 4},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			def := lazyDef("a", func(context.Context) (usage.Store, io.Closer, error) {
				return nil, &countCloser{}, nil
			})
			def.Usage.Tracing = tracing.New(panicTracerProvider{}, nil, nil)

			runtime := events.NewRuntime(&events.RuntimeConfig{})
			require.NoError(t, runtime.Start(t.Context(), make(chan flagruntime.Change)))
			shutdownOnCleanup(t, runtime)

			_, err := runtime.Apply(t.Context(), []events.ExporterDef{def}, nil)
			require.NoError(t, err)

			pending := make([]<-chan readResult, tt.waiters)
			for i := range pending {
				pending[i] = readAsync(t.Context(), runtime)
			}

			for i, ch := range pending {
				got := <-ch
				require.ErrorIs(t, got.err, events.ErrUsageOpenPanic, "waiter %d", i)
				require.ErrorIs(t, got.err, usage.ErrStore, "waiter %d", i)
			}

			// the lock is free: another read does not hang
			_, _, err = runtime.UsageReader(t.Context(), "u")
			require.ErrorIs(t, err, usage.ErrStore)
		})
	}
}
