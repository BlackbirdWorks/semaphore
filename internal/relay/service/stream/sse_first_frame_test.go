package stream_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
)

var errBrokenPipe = errors.New("broken pipe")

// goneClientWriter is a response that fails every write: the client is gone.
type goneClientWriter struct {
	*httptest.ResponseRecorder
}

func (goneClientWriter) Write([]byte) (int, error) { return 0, errBrokenPipe }

func (goneClientWriter) WriteString(string) (int, error) { return 0, errBrokenPipe }

// A stream whose first frame cannot be written ends at once, counted, and leaves no connection behind.
func TestSSEFirstFrameFailureEndsTheStream(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		keyed bool
	}{
		{name: "without a key"},
		{name: "with a key", keyed: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			limiter := stream.NewLimiter()
			svc := stream.NewSSEBroker(stream.WithLimiter(limiter))

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = svc.Close(context.Background()) })

			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/?stream="+setOne, http.NoBody)
			w := goneClientWriter{httptest.NewRecorder()}
			done := make(chan struct{})

			go func() {
				defer close(done)

				if tt.keyed {
					svc.ServeKeyed(w, req, keyOne, func() bool { return true })

					return
				}

				svc.ServeHTTP(w, req)
			}()

			awaitSignal(t, done, "the stream did not end after its first frame failed")

			require.Zero(t, svc.Connections())
			assert.Equal(t, uint64(1), limiter.Stats().StartWriteErrors)
		})
	}
}
