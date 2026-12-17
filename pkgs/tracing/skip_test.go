package tracing_test

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

func TestPathSet(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		entries []string
		path    string
		want    bool
	}{
		{name: "no entry matches nothing", path: "/", want: false},
		{name: "exact", entries: []string{"/"}, path: "/", want: true},
		{name: "exact is not a prefix", entries: []string{"/"}, path: "/v1", want: false},
		{name: "exact path", entries: []string{"/favicon.ico"}, path: "/favicon.ico", want: true},
		{name: "exact is case sensitive", entries: []string{"/a"}, path: "/A", want: false},
		{name: "prefix", entries: []string{"/internal/*"}, path: "/internal/x/y", want: true},
		{name: "prefix needs the slash", entries: []string{"/internal/*"}, path: "/internal", want: false},
		{name: "prefix of any length", entries: []string{"/int*"}, path: "/internal", want: true},
		{name: "everything", entries: []string{"/*"}, path: "/v1/allflags", want: true},
		{name: "second entry", entries: []string{"/a", "/b/*"}, path: "/b/c", want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set := tracing.NewPathSet(tt.entries)

			assert.Equal(t, tt.want, set.Match(tt.path))
			assert.Equal(t, len(tt.entries) == 0, set.Empty())
		})
	}
}

// A suppressed context starts no span through the providers and makes no client span; the others do.
func TestSuppress(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		suppress  bool
		wantSpans int
	}{
		{name: "a plain context", wantSpans: 3},
		{name: "a suppressed context", suppress: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			providers, sink, _ := newProviders(t)
			base := &recordingTransport{status: http.StatusOK}
			ctx := t.Context()

			if tt.suppress {
				ctx = tracing.Suppress(ctx)
			}

			assert.Equal(t, tt.suppress, tracing.Suppressed(ctx))

			_, span := providers.StartSpan(ctx, "handler")
			span.End()

			_, span = providers.Start(ctx, "scope", "other", trace.SpanKindInternal)
			span.End()

			req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://example.test/x", http.NoBody)
			require.NoError(t, err)

			resp, err := providers.Transport(base).RoundTrip(req)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())

			assert.Len(t, sink.Ended(), tt.wantSpans)
			assert.Len(t, base.requests, 1, "the request is sent either way")
		})
	}
}
