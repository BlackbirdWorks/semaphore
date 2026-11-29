package middleware_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/api/middleware"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service/stream"
)

func TestStreamLimiter(t *testing.T) {
	t.Parallel()

	const (
		bodyCap      = `{"message":"Too many open streams, retry later"}` + "\n"
		bodyDraining = `{"message":"Shutting down, retry later"}` + "\n"
	)

	tests := []struct {
		name           string
		nilLimiter     bool
		max            int
		preOpened      int
		drain          bool
		panics         bool
		drainInside    bool
		jitter         float64
		wantStatus     int
		wantRetryAfter string
		wantBody       string
		wantCalled     bool
		wantOpenInside int
		wantOpenAfter  int
		wantRefused    uint64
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
			name: "a stream over the cap is refused with 503, a Retry-After and no handler", max: 2, preOpened: 2,
			jitter: 0.5, wantStatus: http.StatusServiceUnavailable, wantRetryAfter: "8", wantBody: bodyCap,
			wantOpenInside: 0, wantOpenAfter: 2, wantRefused: 1,
		},
		{
			name: "the retry after is jittered within the window", max: 1, preOpened: 1, jitter: 0.999,
			wantStatus: http.StatusServiceUnavailable, wantRetryAfter: "15", wantBody: bodyCap, wantOpenAfter: 1,
			wantRefused: 1,
		},
		{
			name: "a replica that drains refuses new streams", max: 2, drain: true,
			wantStatus: http.StatusServiceUnavailable, wantRetryAfter: "1", wantBody: bodyDraining, wantRefused: 1,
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

			for range tt.preOpened {
				_, _, ok := limiter.Acquire(stream.TransportSSE)
				assert.True(t, ok)
			}

			if tt.drain {
				assert.NoError(t, limiter.Drain(t.Context(), 0, nil))
			}

			called, openInside, ctxEnded := false, 0, false
			handler := http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				called, openInside = true, limiter.Open()

				if tt.drainInside {
					// one stream, so the one wait is the end of the window
					assert.NoError(t, limiter.Drain(r.Context(), time.Second, func(context.Context, time.Duration) error { return nil }))

					ctxEnded = r.Context().Err() != nil
				}

				if tt.panics {
					panic("the handler failed")
				}
			})

			var mw middleware.Func = middleware.StreamLimiter(limiter, stream.TransportSSE)
			if tt.nilLimiter {
				mw = middleware.StreamLimiter(nil, stream.TransportSSE)
			}

			rec := httptest.NewRecorder()
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/stream", nil)

			func() {
				defer func() { _ = recover() }()

				mw(handler).ServeHTTP(rec, req)
			}()

			assert.Equal(t, tt.wantStatus, rec.Code)
			assert.Equal(t, tt.wantCalled, called)
			assert.Equal(t, tt.wantOpenInside, openInside)
			assert.Equal(t, tt.wantCtxEnded, ctxEnded)
			assert.Equal(t, tt.wantBody, rec.Body.String())
			assert.Equal(t, tt.wantRetryAfter, rec.Header().Get("Retry-After"))

			if !tt.nilLimiter {
				assert.Equal(t, tt.wantOpenAfter, limiter.Open())
				assert.Equal(t, tt.wantRefused, limiter.Stats().Refused[stream.TransportSSE][stream.ReasonCap]+
					limiter.Stats().Refused[stream.TransportSSE][stream.ReasonDraining])
			}
		})
	}
}

// sinkWriter keeps the status only: the benchmark measures the middleware, not a recorder.
type sinkWriter struct {
	header http.Header
	status int
}

func (w *sinkWriter) Header() http.Header { return w.header }

func (w *sinkWriter) Write(p []byte) (int, error) { return len(p), nil }

func (w *sinkWriter) WriteHeader(status int) { w.status = status }

// BenchmarkStreamLimiter measures a stream that is refused for the cap: the whole cost of the refusal.
func BenchmarkStreamLimiter(b *testing.B) {
	limiter := stream.NewLimiter(stream.WithMaxStreams(1), stream.WithReconnectWindow(time.Second, 15*time.Second))

	slot, _, ok := limiter.Acquire(stream.TransportSSE)
	require.True(b, ok)
	b.Cleanup(slot.Release)

	handler := middleware.StreamLimiter(limiter, stream.TransportSSE)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		require.FailNow(b, "the handler ran over the cap")
	}))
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
}
