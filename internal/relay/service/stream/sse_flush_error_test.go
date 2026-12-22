package stream_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
)

type failFlushWriter struct {
	*httptest.ResponseRecorder

	failAfter atomic.Int32
	flushes   atomic.Int32
}

func (w *failFlushWriter) FlushError() error {
	if w.flushes.Add(1) > w.failAfter.Load() {
		return errBrokenPipe
	}

	return nil
}

func TestSSEFlushErrorEndsTheStream(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		heartbeat     time.Duration
		failAfter     int32
		wantStartErrs uint64
		wantConns     int
	}{
		{name: "initial flush failure counts start write error", failAfter: 0, wantStartErrs: 1, wantConns: 0},
		{
			name:          "heartbeat flush failure ends active stream",
			heartbeat:     15 * time.Millisecond,
			failAfter:     1,
			wantStartErrs: 0,
			wantConns:     0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			limiter := stream.NewLimiter()
			svc := stream.NewSSEBroker(stream.WithLimiter(limiter), stream.WithSSEHeartbeatInterval(tt.heartbeat))

			t.Cleanup(func() {
				//nolint:errcheck // best-effort teardown of test SSE broker
				_ = svc.Close(context.Background())
			})

			w := &failFlushWriter{ResponseRecorder: httptest.NewRecorder()}
			w.failAfter.Store(tt.failAfter)

			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/?stream="+setOne, http.NoBody)
			done := make(chan struct{})

			go func() {
				defer close(done)

				svc.ServeHTTP(w, req)
			}()

			awaitSignal(t, done, "stream did not stop after flush error")
			require.Equal(t, tt.wantConns, svc.Connections())
			assert.Equal(t, tt.wantStartErrs, limiter.Stats().StartWriteErrors)
		})
	}
}
