package requestlog_test

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/blackbirdworks/huma-middleware/middleware/cors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// A preflight that the CORS policy refuses needs no key, so it is logged at the debug level; every other 403 stays a
// warning.
func TestAccessLog_PreflightLevel(t *testing.T) {
	t.Parallel()

	const (
		origin        = "Origin"
		requestMethod = "Access-Control-Request-Method"
		page          = "https://app.example.com"
	)

	tests := []struct {
		headers   map[string]string
		name      string
		method    string
		wantLevel slog.Level
	}{
		{
			name: "a refused preflight", method: http.MethodOptions,
			headers:   map[string]string{origin: page, requestMethod: http.MethodTrace},
			wantLevel: slog.LevelDebug,
		},
		{
			name: "a refused key on a route", method: http.MethodGet,
			headers: map[string]string{origin: page}, wantLevel: slog.LevelWarn,
		},
		{name: "an OPTIONS request with no Origin", method: http.MethodOptions, wantLevel: slog.LevelWarn},
		{
			name: "an OPTIONS request with an Origin alone", method: http.MethodOptions,
			headers: map[string]string{origin: page}, wantLevel: slog.LevelWarn,
		},
		{
			name: "a GET with the headers of a preflight", method: http.MethodGet,
			headers:   map[string]string{origin: page, requestMethod: http.MethodTrace},
			wantLevel: slog.LevelWarn,
		},
	}

	policy, err := cors.Handler(cors.WithAnyOrigin(), cors.WithMethods(http.MethodGet))
	require.NoError(t, err)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequestWithContext(t.Context(), tt.method, something, nil)
			for name, value := range tt.headers {
				req.Header.Set(name, value)
			}

			forbid := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusForbidden)
			})
			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			rec := httptest.NewRecorder()

			requestLogger(logger, false)(policy(forbid)).ServeHTTP(rec, req)

			assert.Equal(t, http.StatusForbidden, rec.Code)
			require.Equal(t, 1, logs.Len())
			assert.Equal(t, tt.wantLevel, logs.All()[0].Level)
		})
	}
}
