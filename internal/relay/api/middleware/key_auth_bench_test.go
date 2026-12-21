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

const (
	headerAPIKey        = "X-Api-Key"
	headerAuthorization = "Authorization"
	benchSkipped        = "request skipped"
)

// BenchmarkKeyAuth measures the authentication of one request through both entry points: an accepted key by each
// header, a request that the skipper lets through (it carries a key that is not read), and an anonymous request that is
// let through (it carries many headers and no key).
func BenchmarkKeyAuth(b *testing.B) {
	accept := func(ctx context.Context, _ string) (context.Context, bool) { return ctx, true }

	for _, testCase := range []struct {
		skipper   func() bool
		headers   map[string]string
		name      string
		anonymous bool
	}{
		{name: headerAPIKey, headers: map[string]string{headerAPIKey: "key"}},
		{name: headerAuthorization, headers: map[string]string{headerAuthorization: "Bearer key"}},
		{
			name: benchSkipped, skipper: func() bool { return true },
			headers: map[string]string{headerAPIKey: "key", headerAuthorization: "Bearer key"},
		},
		{
			name: "anonymous", anonymous: true,
			headers: map[string]string{
				"Accept": "application/json", "Accept-Encoding": "gzip", "User-Agent": "bench", "Content-Type": "text/plain",
				"X-Request-Id": "r1", "Traceparent": "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
			},
		},
	} {
		auth := middleware.NewKeyAuth(middleware.KeyAuthConfig{
			Resolve:        nil,
			Validator:      accept,
			Skipper:        testCase.skipper,
			MaxKeyLen:      nil,
			AllowAnonymous: testCase.anonymous,
		})

		newRequest := func() *http.Request {
			req := httptest.NewRequestWithContext(b.Context(), http.MethodGet, "/", nil)
			for name, value := range testCase.headers {
				req.Header.Set(name, value)
			}

			return req
		}

		b.Run("http/"+testCase.name, func(b *testing.B) {
			handler := auth.HTTP()(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
			req := newRequest()
			rec := httptest.NewRecorder()

			b.ReportAllocs()

			for b.Loop() {
				handler.ServeHTTP(rec, req)
			}
		})

		b.Run("huma/"+testCase.name, func(b *testing.B) {
			serve := auth.Huma()
			rec := httptest.NewRecorder()
			hctx := humago.NewContext(&huma.Operation{}, newRequest(), rec)
			next := func(huma.Context) {}

			require.NotNil(b, serve)
			b.ReportAllocs()

			for b.Loop() {
				serve(hctx, next)
			}
		})
	}
}
