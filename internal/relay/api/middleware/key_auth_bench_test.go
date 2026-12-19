package middleware_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/danielgtaylor/huma/v2"
	"github.com/danielgtaylor/huma/v2/adapters/humago"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/api/middleware"
)

// BenchmarkKeyAuth measures the authentication of one accepted request through both entry points, by each header.
func BenchmarkKeyAuth(b *testing.B) {
	auth := middleware.NewKeyAuth(middleware.KeyAuthConfig{
		Resolve:        nil,
		Validator:      func(ctx context.Context, _ string) (context.Context, bool) { return ctx, true },
		Skipper:        nil,
		AllowAnonymous: false,
	})

	for _, testCase := range []struct {
		header string
		value  string
	}{
		{"X-Api-Key", "key"},
		{"Authorization", "Bearer key"},
	} {
		b.Run("http/"+testCase.header, func(b *testing.B) {
			handler := auth.HTTP()(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
			req := httptest.NewRequestWithContext(b.Context(), http.MethodGet, "/", nil)
			req.Header.Set(testCase.header, testCase.value)

			rec := httptest.NewRecorder()

			b.ReportAllocs()

			for b.Loop() {
				handler.ServeHTTP(rec, req)
			}
		})

		b.Run("huma/"+testCase.header, func(b *testing.B) {
			serve := auth.Huma()
			req := httptest.NewRequestWithContext(b.Context(), http.MethodGet, "/", nil)
			req.Header.Set(testCase.header, testCase.value)

			rec := httptest.NewRecorder()
			hctx := humago.NewContext(&huma.Operation{}, req, rec)
			next := func(huma.Context) {}

			require.NotNil(b, serve)
			b.ReportAllocs()

			for b.Loop() {
				serve(hctx, next)
			}
		})
	}
}
