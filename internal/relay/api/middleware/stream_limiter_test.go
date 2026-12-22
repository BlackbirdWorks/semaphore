package middleware_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/api/middleware"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
)

const (
	bodyStreamCap      = `{"message":"Too many open streams, retry later"}` + "\n"
	bodyStreamDraining = `{"message":"Shutting down, retry later"}` + "\n"
)

// sinkWriter keeps the status only: the benchmark measures the middleware, not a recorder.
type sinkWriter struct {
	header http.Header
	status int
}

// prepareLimiter opens streams on the limiter, and starts its drain when drain is set.
func prepareLimiter(t *testing.T, limiter *stream.Limiter, preOpened int, drain bool) {
	t.Helper()

	for range preOpened {
		_, _, ok := limiter.Acquire(t.Context(), stream.TransportSSE)
		require.True(t, ok)
	}

	if drain {
		require.NoError(t, limiter.Drain(t.Context(), 0, nil))
	}
}

func TestStreamLimiter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		wantRetryAfter string
		wantBody       string
		max            int
		preOpened      int
		jitter         float64
		wantStatus     int
		wantOpenInside int
		wantOpenAfter  int
		wantRefused    uint64
		nilLimiter     bool
		drain          bool
		panics         bool
		drainInside    bool
		wantCalled     bool
		wantCtxEnded   bool
	}{
		{
			name: "a stream under the cap is served and gives its slot back", max: 2, wantStatus: http.StatusOK,
			wantCalled: true, wantOpenInside: 1,
		},
		{
			name: "no limiter lets everything through", nilLimiter: true, wantStatus: http.StatusOK, wantCalled: true,
		},
		{
			name: "a stream over the cap is refused with 503 and a Retry-After and no handler", max: 2, preOpened: 2,
			jitter: 0.5, wantStatus: http.StatusServiceUnavailable, wantRetryAfter: "8", wantBody: bodyStreamCap,
			wantOpenAfter: 2, wantRefused: 1,
		},
		{
			name: "the retry after is jittered within the window", max: 1, preOpened: 1, jitter: 0.999,
			wantStatus: http.StatusServiceUnavailable, wantRetryAfter: "15", wantBody: bodyStreamCap, wantOpenAfter: 1,
			wantRefused: 1,
		},
		{
			name:           "a replica that drains refuses new streams",
			max:            2,
			drain:          true,
			wantStatus:     http.StatusServiceUnavailable,
			wantRetryAfter: "1",
			wantBody:       bodyStreamDraining,
			wantRefused:    1,
		},
		{
			name: "the drain of the shutdown ends the context of the stream", max: 1, drainInside: true,
			wantStatus: http.StatusOK, wantCalled: true, wantOpenInside: 1, wantCtxEnded: true,
		},
		{
			name: "a handler that panics gives its slot back", max: 1, panics: true, wantStatus: http.StatusOK,
			wantCalled: true, wantOpenInside: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			limiter := stream.NewLimiter(
				stream.WithMaxStreams(tt.max),
				stream.WithReconnectWindow(time.Second, 15*time.Second),
				stream.WithJitter(func() float64 { return tt.jitter }),
			)

			prepareLimiter(t, limiter, tt.preOpened, tt.drain)

			var (
				called, ctxEnded bool
				openInside       int
				drainErr         error
			)

			handler := http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				called, openInside = true, limiter.Open()

				if tt.drainInside {
					// one stream, so the one wait is the end of the window
					drainErr = limiter.Drain(
						r.Context(),
						time.Second,
						func(context.Context, time.Duration) error { return nil },
					)
					ctxEnded = r.Context().Err() != nil
				}

				if tt.panics {
					panic("the handler failed")
				}
			})

			wrapped := middleware.StreamLimiter(limiter, stream.TransportSSE, service.APIKeys{})(handler)
			if tt.nilLimiter {
				wrapped = middleware.StreamLimiter(nil, stream.TransportSSE, service.APIKeys{})(handler)
			}

			rec := httptest.NewRecorder()
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/stream", nil)

			func() {
				//nolint:errcheck // best-effort cleanup in defer
				defer func() { _ = recover() }()

				wrapped.ServeHTTP(rec, req)
			}()

			require.NoError(t, drainErr)
			assert.Equal(t, tt.wantStatus, rec.Code)
			assert.Equal(t, tt.wantCalled, called)
			assert.Equal(t, tt.wantOpenInside, openInside)
			assert.Equal(t, tt.wantCtxEnded, ctxEnded)
			assert.Equal(t, tt.wantBody, rec.Body.String())
			assert.Equal(t, tt.wantRetryAfter, rec.Header().Get("Retry-After"))

			if tt.nilLimiter {
				return
			}

			stats := limiter.Stats()

			assert.Equal(t, tt.wantOpenAfter, limiter.Open())
			assert.Equal(t, tt.wantRefused, stats.Refused[stream.TransportSSE][stream.ReasonCap]+
				stats.Refused[stream.TransportSSE][stream.ReasonDraining])
		})
	}
}

func (w *sinkWriter) Header() http.Header { return w.header }

func (*sinkWriter) Write(data []byte) (int, error) { return len(data), nil }

func (w *sinkWriter) WriteHeader(status int) { w.status = status }

// BenchmarkStreamLimiter measures a stream that is refused for the cap: the whole cost of the refusal.
func BenchmarkStreamLimiter(b *testing.B) {
	limiter := stream.NewLimiter(stream.WithMaxStreams(1), stream.WithReconnectWindow(time.Second, 15*time.Second))

	slot, _, ok := limiter.Acquire(b.Context(), stream.TransportSSE)
	require.True(b, ok)
	b.Cleanup(slot.Release)

	ran := false
	handler := middleware.StreamLimiter(limiter, stream.TransportSSE, service.APIKeys{})(http.HandlerFunc(
		func(http.ResponseWriter, *http.Request) { ran = true },
	))
	req := httptest.NewRequestWithContext(b.Context(), http.MethodGet, "/stream", nil)
	sink := &sinkWriter{header: http.Header{}}

	b.ReportAllocs()

	for b.Loop() {
		clear(sink.header)

		handler.ServeHTTP(sink, req)

		if sink.status != http.StatusServiceUnavailable {
			require.Equal(b, http.StatusServiceUnavailable, sink.status)
		}
	}

	require.False(b, ran, "the handler ran over the cap")
}
