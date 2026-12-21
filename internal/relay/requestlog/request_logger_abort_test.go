package requestlog_test

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/requestlog"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	exampleHost        = "example.com"
	serverErrorMessage = "Server error"
)

// TestRequestLoggerAbortedRequest: a request that ends by the abort of the connection (http.ErrAbortHandler, which the
// recovery raises after a response had started) is logged once, with the status that was sent: 0 when nothing was
// sent (an early hint is not a status), which is a server error and not a success. The whole record is compared.
func TestRequestLoggerAbortedRequest(t *testing.T) {
	t.Parallel()

	longID := strings.Repeat("a", 300)

	type want struct {
		fields  map[string]any
		message string
		level   slog.Level
	}

	tests := []struct {
		handler  http.HandlerFunc
		name     string
		clientID string
		want     want
	}{
		{
			name:    "nothing sent",
			handler: func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) },
			want: want{level: slog.LevelError, message: serverErrorMessage, fields: map[string]any{
				hostKey: exampleHost, fixtures.LogKeyRequest: getSomethingRoute, requestID: "", sizeKey: int64(0),
				statusKey: int64(0), userAgent: "",
			}},
		},
		{
			name: "an early hint is not the status",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusEarlyHints)
				panic(http.ErrAbortHandler)
			},
			want: want{level: slog.LevelError, message: serverErrorMessage, fields: map[string]any{
				hostKey: exampleHost, fixtures.LogKeyRequest: getSomethingRoute, requestID: "", sizeKey: int64(0),
				statusKey: int64(0), userAgent: "",
			}},
		},
		{
			name: "the status that was sent",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusAccepted)
				//nolint:errcheck // best-effort write in test handler or fake
				_, _ = w.Write([]byte("partial"))

				panic(http.ErrAbortHandler)
			},
			want: want{level: slog.LevelDebug, message: "Success", fields: map[string]any{
				hostKey: exampleHost, fixtures.LogKeyRequest: getSomethingRoute, requestID: "", sizeKey: int64(7),
				statusKey: int64(http.StatusAccepted), userAgent: "",
			}},
		},
		{
			name:     "a request ID of the client is cut",
			clientID: longID,
			handler:  func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) },
			want: want{level: slog.LevelError, message: serverErrorMessage, fields: map[string]any{
				hostKey: exampleHost, fixtures.LogKeyRequest: getSomethingRoute, requestID: longID[:256],
				sizeKey: int64(0), statusKey: int64(0), userAgent: "",
			}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, something, http.NoBody)

			if tt.clientID != "" {
				req.Header.Set("X-Request-ID", tt.clientID)
			}

			handler := requestLogger(logger, true)(tt.handler)

			require.PanicsWithValue(t, http.ErrAbortHandler, func() {
				handler.ServeHTTP(httptest.NewRecorder(), req)
			})

			entries := logs.All()
			require.Len(t, entries, 1, "one access record, no second one")

			fields := entries[0].ContextMap()
			assert.NotNil(t, fields[latency])
			assert.NotNil(t, fields[remoteIP])
			delete(fields, latency)
			delete(fields, remoteIP)

			assert.Equal(t, tt.want.level, entries[0].Level)
			assert.Equal(t, tt.want.message, entries[0].Message)
			assert.Equal(t, tt.want.fields, fields)
		})
	}
}

// TestRequestLoggerRequestIDBound: the request ID that the client sent is cut to 256 bytes where the relay reads it
// from the request logger too, so a line of the handler carries the same ID as the access record.
func TestRequestLoggerRequestIDBound(t *testing.T) {
	t.Parallel()

	longID := strings.Repeat("b", 1000)
	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, something, http.NoBody)
	req.Header.Set("X-Request-ID", longID)

	handler := requestLogger(logger, true)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestlog.From(r.Context()).InfoContext(r.Context(), "in the handler")
		w.WriteHeader(http.StatusOK)
	}))
	handler.ServeHTTP(httptest.NewRecorder(), req)

	entries := logs.All()
	require.Len(t, entries, 2)
	assert.Equal(t, "in the handler", entries[0].Message)
	assert.Equal(t, longID[:256], entries[0].ContextMap()[requestID])
	assert.Equal(t, longID[:256], entries[1].ContextMap()[requestID])
}
