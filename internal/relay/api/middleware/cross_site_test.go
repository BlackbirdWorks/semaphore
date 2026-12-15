package middleware_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/api/middleware"
)

func TestRefuseCrossSite(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		values []string
		want   int
	}{
		"no header":                {want: http.StatusOK},
		"same-origin":              {values: []string{"same-origin"}, want: http.StatusOK},
		"same-site":                {values: []string{"same-site"}, want: http.StatusOK},
		"none":                     {values: []string{"none"}, want: http.StatusOK},
		"unknown":                  {values: []string{"foo"}, want: http.StatusOK},
		"cross-site":               {values: []string{"cross-site"}, want: http.StatusForbidden},
		"upper case and spaces":    {values: []string{" Cross-Site "}, want: http.StatusForbidden},
		"in a list":                {values: []string{"same-origin, cross-site"}, want: http.StatusForbidden},
		"on a second line":         {values: []string{"same-origin", "cross-site"}, want: http.StatusForbidden},
		"a longer token is not it": {values: []string{"cross-sites"}, want: http.StatusOK},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			handler := middleware.RefuseCrossSite()(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK)
			}))

			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", http.NoBody)
			req.Header["Sec-Fetch-Site"] = tc.values

			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			assert.Equal(t, tc.want, rec.Code)
		})
	}
}
