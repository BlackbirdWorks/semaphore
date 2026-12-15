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

	const (
		sameOrigin = "same-origin"
		none       = "none"
		crossSite  = "cross-site"
	)

	tests := map[string]struct {
		values []string
		want   int
	}{
		"no header":                {want: http.StatusOK},
		sameOrigin:                 {values: []string{sameOrigin}, want: http.StatusOK},
		"same-site":                {values: []string{"same-site"}, want: http.StatusOK},
		none:                       {values: []string{none}, want: http.StatusOK},
		"unknown":                  {values: []string{"foo"}, want: http.StatusOK},
		crossSite:                  {values: []string{crossSite}, want: http.StatusForbidden},
		"upper case and spaces":    {values: []string{" Cross-Site "}, want: http.StatusForbidden},
		"in a list":                {values: []string{sameOrigin + ", " + crossSite}, want: http.StatusForbidden},
		"on a second line":         {values: []string{sameOrigin, crossSite}, want: http.StatusForbidden},
		"a longer token is not it": {values: []string{"cross-sites"}, want: http.StatusOK},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			handler := middleware.RefuseCrossSite()(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK)
			}))

			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", http.NoBody)
			req.Header["Sec-Fetch-Site"] = tt.values

			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			assert.Equal(t, tt.want, rec.Code)
		})
	}
}
