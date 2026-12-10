package events_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/blackbirdworks/semaphore/internal/testsecret"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
)

var (
	errSecret  = errors.New(openSecret())
	errRefused = errors.New("refused")
)

// lockedBuffer is a buffer that the logger of the runtime writes to from another goroutine.
type lockedBuffer struct {
	buf strings.Builder
	mu  sync.Mutex
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	n, err := b.buf.Write(p)
	if err != nil {
		return n, fmt.Errorf("write: %w", err)
	}

	return n, nil
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.String()
}

// textLogger logs as text lines without the time, so that a line is the same in every run.
func textLogger(out *lockedBuffer) *slog.Logger {
	return slog.New(slog.NewTextHandler(out, &slog.HandlerOptions{
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if len(groups) == 0 && a.Key == slog.TimeKey {
				return slog.Attr{}
			}

			return a
		},
	}))
}

// openProviders is a tracer provider with a recorder of the spans it ends.
func openProviders(t *testing.T) (tracing.Providers, *tracetest.SpanRecorder) {
	t.Helper()

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	return tracing.New(provider, nil, nil), sink
}

// assertNoSecretInOpenSpans checks that no name, status, attribute or event of a span holds the planted secret.
func assertNoSecretInOpenSpans(t *testing.T, sink *tracetest.SpanRecorder) {
	t.Helper()

	for _, span := range sink.Ended() {
		texts := []string{span.Name(), span.Status().Description}

		for _, kv := range span.Attributes() {
			texts = append(texts, string(kv.Key), kv.Value.String())
		}

		for _, ev := range span.Events() {
			texts = append(texts, ev.Name)

			for _, kv := range ev.Attributes {
				texts = append(texts, kv.Value.String())
			}
		}

		all := strings.Join(texts, "\n")
		for _, secret := range []string{"hunter2", "10.1.2.3", "s3cret"} {
			assert.NotContains(t, all, secret, "span %s", span.Name())
		}
	}
}

type fakeClient struct{ closed *int }

func (c fakeClient) Close() { *c.closed++ }

// A dial that panics is the open error of a panic, and the panic value is nowhere in it.
func TestDialWithin_PanicIsAnOpenError(t *testing.T) {
	t.Parallel()

	got := events.DialWithin(t.Context(), func() (fakeClient, error) { panic(errSecret) })

	require.ErrorIs(t, got.Err, events.ErrUsageOpenPanic)
	assert.NotContains(t, got.Err.Error(), openSecret())
}

func TestDialWithin_ResultAndContext(t *testing.T) {
	t.Parallel()

	closed := 0
	got := events.DialWithin(t.Context(), func() (fakeClient, error) { return fakeClient{closed: &closed}, nil })
	require.NoError(t, got.Err)
	assert.Equal(t, 0, closed)

	got = events.DialWithin(t.Context(), func() (fakeClient, error) { return fakeClient{}, errRefused })
	require.ErrorIs(t, got.Err, errRefused)

	ctx, cancel := context.WithCancel(t.Context())
	release := make(chan struct{})
	made := make(chan struct{})

	go func() {
		<-made
		cancel()
	}()

	closes := make(chan struct{}, 1)
	late := events.DialWithin(ctx, func() (closeNotifier, error) {
		close(made)
		<-ctx.Done()
		<-release

		return closeNotifier{done: closes}, nil
	})
	require.ErrorIs(t, late.Err, context.Canceled)
	close(release)
	<-closes
}

type closeNotifier struct{ done chan struct{} }

func (c closeNotifier) Close() { c.done <- struct{}{} }

// A dialer that panics inside the open: the read gets the store error, the next read opens again and succeeds.
func TestRuntime_UsageReader_DialPanicIsRetried(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex

	calls := 0
	runtime := lazyRuntime(t, lazyDef("a", func(ctx context.Context) (usage.Store, io.Closer, error) {
		got := events.DialWithin(ctx, func() (closeNotifier, error) {
			mu.Lock()
			defer mu.Unlock()

			calls++
			if calls == 1 {
				panic(errSecret)
			}

			return closeNotifier{}, nil
		})
		if got.Err != nil {
			return nil, nil, fmt.Errorf("dial: %w", got.Err)
		}

		return nil, &countCloser{}, nil
	}))

	_, _, err := runtime.UsageReader(t.Context(), "u")
	require.ErrorIs(t, err, usage.ErrStore)
	require.ErrorIs(t, err, events.ErrUsageOpenPanic)
	assert.NotContains(t, err.Error(), openSecret())

	reader, _, err := runtime.UsageReader(t.Context(), "u")
	require.NoError(t, err)
	assert.NotNil(t, reader)
}

// A failed open logs one error record with the class (and the type of a panic value), marks its span, and puts the
// text of the error and the panic value in neither.
func TestRuntime_UsageReader_FailedOpenIsVisible(t *testing.T) {
	t.Parallel()

	tests := []struct {
		open func(context.Context) (usage.Store, io.Closer, error)
		name string
		line string
	}{
		{
			name: "unavailable", line: "class=unavailable",
			open: func(context.Context) (usage.Store, io.Closer, error) {
				return nil, nil, fmt.Errorf("dial %s: %w", openSecret(), errRefused)
			},
		},
		{
			name: "timeout", line: "class=timeout",
			open: func(context.Context) (usage.Store, io.Closer, error) {
				return nil, nil, fmt.Errorf("dial %s: %w", openSecret(), context.DeadlineExceeded)
			},
		},
		{
			name: "cancelled", line: "class=cancelled",
			open: func(context.Context) (usage.Store, io.Closer, error) {
				return nil, nil, fmt.Errorf("dial %s: %w", openSecret(), context.Canceled)
			},
		},
		{
			name: "panic", line: "class=panic type=*errors.errorString",
			open: func(context.Context) (usage.Store, io.Closer, error) { panic(errSecret) },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			providers, spans := openProviders(t)
			sink := &lockedBuffer{}
			def := lazyDef("a", tt.open)
			def.Usage.Tracing = providers

			runtime := events.NewRuntime(&events.RuntimeConfig{Logger: textLogger(sink)})
			require.NoError(t, runtime.Start(t.Context(), make(chan flagruntime.Change)))
			shutdownOnCleanup(t, runtime)

			_, err := runtime.Apply(t.Context(), []events.ExporterDef{def}, nil)
			require.NoError(t, err)

			_, _, err = runtime.UsageReader(t.Context(), "u")
			require.ErrorIs(t, err, usage.ErrStore)

			want := `level=ERROR msg="the usage store could not be opened" component=exporter exporter=u kind=valkey ` +
				tt.line + "\n"
			assert.Equal(t, want, sink.String(), "exactly one record")
			assert.NotContains(t, sink.String(), "hunter2")
			assert.NotContains(t, sink.String(), "10.1.2.3")

			assertNoSecretInOpenSpans(t, spans)

			var open bool

			for _, span := range spans.Ended() {
				if span.Name() != "exporter usage open" {
					continue
				}

				open = true

				assert.Equal(t, codes.Error, span.Status().Code)
				assert.Equal(t, strings.TrimPrefix(strings.Fields(tt.line)[0], "class="), span.Status().Description)
				require.Len(t, span.Events(), 1)
				assert.Equal(t, "exception", span.Events()[0].Name)
			}

			assert.True(t, open, "the open span is ended")
		})
	}
}

func openSecret() string {
	return testsecret.Decode("czNjcmV0LXJlZGlzOi8vdXNlcjpodW50ZXIyQDEwLjEuMi4zOjYzNzkvcHJlZml4")
}
