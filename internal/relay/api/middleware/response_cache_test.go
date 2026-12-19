package middleware_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/api/middleware"
)

// TestProtectedResponses_QueryCredential: a key in the query of a stream is found as the authentication of the stream
// finds it, so an encoded name or value is seen, the first of two parameters counts and an empty value is no key.
func TestProtectedResponses_QueryCredential(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		query string
		want  string
	}{
		{name: "no query", query: "", want: ""},
		{name: "plain", query: "apiKey=secret", want: "private, no-store"},
		{name: "encoded name", query: "api%4bey=secret", want: "private, no-store"},
		{name: "encoded value", query: "apiKey=sec%72et", want: "private, no-store"},
		{name: "empty value", query: "apiKey=", want: ""},
		{name: "twice, the first empty", query: "apiKey=&apiKey=secret", want: ""},
		{name: "twice, the first set", query: "apiKey=secret&apiKey=", want: "private, no-store"},
		{name: "another parameter", query: "stream=tenant", want: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			handler := middleware.ProtectedResponses(func() bool { return false }, nil)(
				http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusForbidden) }),
			)

			req := httptest.NewRequest(http.MethodGet, "/v1/flag/change", nil)
			req.URL.RawQuery = tt.query

			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			assert.Equal(t, tt.want, rec.Header().Get("Cache-Control"))
		})
	}
}
