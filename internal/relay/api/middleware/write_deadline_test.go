package middleware_test

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/api/middleware"
)

// deadlineWriter records the write deadlines that the handler chain sets through [http.ResponseController]; it answers
// err to each of them.
type deadlineWriter struct {
	*httptest.ResponseRecorder

	err       error
	deadlines []time.Time
}

func (w *deadlineWriter) SetWriteDeadline(deadline time.Time) error {
	w.deadlines = append(w.deadlines, deadline)

	return w.err
}

const streamPath = "/stream"

func TestWriteDeadline(t *testing.T) {
	t.Parallel()

	skipStreams := func(r *http.Request) bool { return r.URL.Path == streamPath }

	tests := []struct {
		skip         func(*http.Request) bool
		name         string
		path         string
		timeout      time.Duration
		wantDeadline bool
	}{
		{
			name: "a response gets a write deadline", path: "/v1/x", timeout: time.Minute, skip: skipStreams,
			wantDeadline: true,
		},
		{name: "a stream gets none", path: streamPath, timeout: time.Minute, skip: skipStreams},
		{name: "a timeout of zero sets none", path: "/v1/x", timeout: 0, skip: skipStreams},
		{name: "no skip function means every request", path: streamPath, timeout: time.Minute, wantDeadline: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			writer := &deadlineWriter{ResponseRecorder: httptest.NewRecorder()}
			handler := middleware.WriteDeadline(tt.timeout, tt.skip)(
				http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.WriteHeader(http.StatusNoContent)
				}))

			before := time.Now()

			handler.ServeHTTP(writer, httptest.NewRequestWithContext(t.Context(), http.MethodGet, tt.path, http.NoBody))

			assert.Equal(t, http.StatusNoContent, writer.Code)

			if !tt.wantDeadline {
				assert.Empty(t, writer.deadlines)

				return
			}

			if assert.Len(t, writer.deadlines, 1) {
				assert.False(t, writer.deadlines[0].Before(before.Add(tt.timeout)))
				assert.False(t, writer.deadlines[0].After(time.Now().Add(tt.timeout)))
			}
		})
	}
}
