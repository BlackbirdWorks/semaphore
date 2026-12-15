package middleware_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/api/middleware"
)

// The middleware that set the same header on every response keep one slice of the value and give it to every
// response. These tests hold that to what a response can do with a header of its own: add to it, replace it, delete
// it, and set another one next to it, none of which may show in another response.

func TestVersionHeader_ResponsesDoNotShareValues(t *testing.T) {
	t.Parallel()

	tests := []struct {
		change      func(h http.Header)
		name        string
		wantChanged []string
	}{
		{name: "no change", change: func(http.Header) {}, wantChanged: []string{"v1"}},
		{
			name:        "a value is added",
			change:      func(h http.Header) { h.Add(middleware.VersionHeaderName, "extra") },
			wantChanged: []string{"v1", "extra"},
		},
		{
			name:        "the value is replaced",
			change:      func(h http.Header) { h.Set(middleware.VersionHeaderName, "other") },
			wantChanged: []string{"other"},
		},
		{
			name:        "the value is deleted",
			change:      func(h http.Header) { h.Del(middleware.VersionHeaderName) },
			wantChanged: nil,
		},
		{
			name: "the legacy name is changed",
			change: func(h http.Header) {
				h.Add(middleware.LegacyVersionHeaderName, "extra")
				h[middleware.LegacyVersionHeaderName] = append(h[middleware.LegacyVersionHeaderName], "more")
			},
			wantChanged: []string{"v1"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			changing := true
			handler := middleware.VersionHeader(
				"v1",
				false,
			)(
				http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					if changing {
						tt.change(w.Header())
					}
				}),
			)

			first := serve(handler, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", http.NoBody))
			changing = false
			second := serve(handler, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", http.NoBody))

			assert.Equal(t, tt.wantChanged, first.Header().Values(middleware.VersionHeaderName))
			assert.Equal(t, []string{"v1"}, second.Header().Values(middleware.VersionHeaderName))
			assert.Equal(t, []string{"v1"}, second.Header().Values(middleware.LegacyVersionHeaderName))
		})
	}
}
