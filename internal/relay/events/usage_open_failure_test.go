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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"

	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
)

const openSecret = "s3cret-redis://user:hunter2@10.1.2.3:6379/prefix"

// recordSink keeps the log records it gets.
type recordSink struct {
	records []slog.Record
	mu      sync.Mutex
}

func (s *recordSink) Enabled(context.Context, slog.Level) bool { return true }
func (s *recordSink) WithAttrs([]slog.Attr) slog.Handler       { return s }
func (s *recordSink) WithGroup(string) slog.Handler            { return s }

func (s *recordSink) Handle(_ context.Context, rec slog.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.records = append(s.records, rec)

	return nil
}

// text is every record as one string, for the secret checks.
func (s *recordSink) text() string {
	s.mu.Lock()
	defer s.mu.Unlock()

	var out strings.Builder

	for _, rec := range s.records {
		out.WriteString(rec.Message)
		rec.Attrs(func(a slog.Attr) bool {
			out.WriteString(" " + a.Key + "=" + a.Value.String())

			return true
		})
		out.WriteString("\n")
	}

	return out.String()
}

type fakeClient struct{ closed *int }

func (c fakeClient) Close() { *c.closed++ }

// A dial that panics is the open error of a panic, and the panic value is nowhere in it.
func TestDialWithin_PanicIsAnOpenError(t *testing.T) {
	t.Parallel()

	got := events.DialWithin(t.Context(), func() (fakeClient, error) { panic(errors.New(openSecret)) })

	require.ErrorIs(t, got.Err, events.ErrUsageOpenPanic)
	assert.NotContains(t, got.Err.Error(), openSecret)
}

func TestDialWithin_ResultAndContext(t *testing.T) {
	t.Parallel()

	closed := 0
	got := events.DialWithin(t.Context(), func() (fakeClient, error) { return fakeClient{closed: &closed}, nil })
	require.NoError(t, got.Err)
	assert.Equal(t, 0, closed)

	failure := errors.New("refused")
	got = events.DialWithin(t.Context(), func() (fakeClient, error) { return fakeClient{}, failure })
	require.ErrorIs(t, got.Err, failure)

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
				panic(errors.New(openSecret))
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
	assert.NotContains(t, err.Error(), openSecret)

	reader, _, err := runtime.UsageReader(t.Context(), "u")
	require.NoError(t, err)
	assert.NotNil(t, reader)
}

// A failed open logs one error record with the class (and the type of a panic value), marks its span, and puts the
// text of the error and the panic value in neither.
func TestRuntime_UsageReader_FailedOpenIsVisible(t *testing.T) {
	t.Parallel()

	tests := []struct {
		open      func(context.Context) (usage.Store, io.Closer, error)
		name      string
		class     string
		panicType string
	}{
		{
			name: "unavailable", class: "unavailable",
			open: func(context.Context) (usage.Store, io.Closer, error) {
				return nil, nil, errors.New("dial " + openSecret)
			},
		},
		{
			name: "timeout", class: "timeout",
			open: func(context.Context) (usage.Store, io.Closer, error) {
				return nil, nil, fmt.Errorf("dial %s: %w", openSecret, context.DeadlineExceeded)
			},
		},
		{
			name: "cancelled", class: "cancelled",
			open: func(context.Context) (usage.Store, io.Closer, error) {
				return nil, nil, fmt.Errorf("dial %s: %w", openSecret, context.Canceled)
			},
		},
		{
			name: "panic", class: "panic", panicType: "*errors.errorString",
			open: func(context.Context) (usage.Store, io.Closer, error) { panic(errors.New(openSecret)) },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			providers, spans := tracedProviders(t)
			sink := &recordSink{}
			def := lazyDef("a", tt.open)
			def.Usage.Tracing = providers

			runtime := events.NewRuntime(&events.RuntimeConfig{Logger: slog.New(sink)})
			require.NoError(t, runtime.Start(t.Context(), make(chan flagruntime.Change)))
			shutdownOnCleanup(t, runtime)

			_, err := runtime.Apply(t.Context(), []events.ExporterDef{def}, nil)
			require.NoError(t, err)

			_, _, err = runtime.UsageReader(t.Context(), "u")
			require.ErrorIs(t, err, usage.ErrStore)

			sink.mu.Lock()
			require.Len(t, sink.records, 1)

			rec := sink.records[0]
			sink.mu.Unlock()

			assert.Equal(t, slog.LevelError, rec.Level)

			got := map[string]string{}
			rec.Attrs(func(a slog.Attr) bool {
				got[a.Key] = a.Value.String()

				return true
			})

			want := map[string]string{"exporter": "u", "kind": "valkey", "class": tt.class}
			if tt.panicType != "" {
				want["type"] = tt.panicType
			}

			assert.Equal(t, want, got)
			assert.NotContains(t, sink.text(), "hunter2")
			assert.NotContains(t, sink.text(), "10.1.2.3")

			assertNoSecretInSpans(t, spans, "hunter2", "10.1.2.3", "s3cret")

			var open bool

			for _, span := range spans.Ended() {
				if span.Name() != "exporter usage open" {
					continue
				}

				open = true

				assert.Equal(t, codes.Error, span.Status().Code)
				assert.Equal(t, tt.class, span.Status().Description)
				require.Len(t, span.Events(), 1)
				assert.Equal(t, "exception", span.Events()[0].Name)
			}

			assert.True(t, open, "the open span is ended")
		})
	}
}
