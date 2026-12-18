package configmapstore_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/configmapstore"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/cutoff"
)

const planted = "planted-secret-token-3f9a"

// TestStore_NoTokenInOutput: the planted token, which the API server of the test echoes in its answers as a careless
// proxy may, is in no error, in no way of printing the store and the errors, and in no log line.
func TestConfigMapStore_NoTokenInOutput(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		status int
		closed bool
	}{
		{name: "an unreachable server", closed: true},
		{name: "a refused token", status: http.StatusUnauthorized},
		{name: "forbidden", status: http.StatusForbidden},
		{name: "a server error", status: http.StatusInternalServerError},
		{name: "a missing ConfigMap", status: http.StatusNotFound},
		{name: "a bad request", status: http.StatusBadRequest},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			api, srv := startAPI(t)
			api.Create(nsName, cmName, map[string]string{keyFlags: bodyFlags})
			api.Fail(tt.status)

			base := srv.URL
			if tt.closed {
				base = "http://" + cutoff.Address(t)
			}

			store := storeOn(t, base, func(c *configmapstore.Config) {
				c.TokenFile = writeFile(t, t.TempDir(), "token", planted)
			})

			_, err := read(t.Context(), store, keyFlags, "")
			require.Error(t, err)

			var logs bytes.Buffer

			slog.New(slog.NewJSONHandler(&logs, nil)).LogAttrs(
				t.Context(), slog.LevelError, "read", slog.Any("error", err), slog.Any("store", store),
			)

			out := fmt.Sprintf("%v|%+v|%#v|%s|%v|%+v|%#v|%s", err, err, err, err, store, store, store, &logs)

			assert.NotContains(t, out, planted)
			assert.NotContains(t, out, base, "no address")

			if !tt.closed {
				assert.Equal(t, 1, countRequests(api.Requests(), "Bearer "+planted), "the token was sent to the server")
			}
		})
	}
}

func countRequests(seen []kubefakeRequest, authorization string) int {
	count := 0

	for _, request := range seen {
		if request.Authorization == authorization {
			count++
		}
	}

	return count
}

// TestStore_Tracing: one client span for each request, parented on the span of the call, and no token in its
// attributes; with tracing off, no span and no trace header.
func TestConfigMapStore_Tracing(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		traced     bool
		wantClient int
	}{
		{name: "on", traced: true, wantClient: 1},
		{name: "off"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sink := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

			t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

			headers := make(chan string, 2)
			api, _ := startAPI(t)
			api.Create(nsName, cmName, map[string]string{keyFlags: bodyFlags})

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				headers <- r.Header.Get("Traceparent")

				api.ServeHTTP(w, r)
			}))
			t.Cleanup(srv.Close)

			var providers tracing.Providers
			if tt.traced {
				providers = tracing.New(provider, nil, nil)
			}

			store := storeOn(t, srv.URL, func(c *configmapstore.Config) {
				c.Tracing = providers
				c.TokenFile = writeFile(t, t.TempDir(), "token", planted)
			})

			ctx, parent := tracing.New(provider, nil, nil).
				Tracer().
				Start(t.Context(), "parent", trace.WithSpanKind(trace.SpanKindInternal))
			_, err := read(ctx, store, keyFlags, "")

			parent.End()
			require.NoError(t, err)

			var clients []sdktrace.ReadOnlySpan

			for _, span := range sink.Ended() {
				if span.SpanKind() == trace.SpanKindClient {
					clients = append(clients, span)
				}
			}

			require.Len(t, clients, tt.wantClient)

			sent := <-headers

			if !tt.traced {
				assert.Empty(t, sent, "no trace context on the request")

				return
			}

			assert.Equal(t, parent.SpanContext().SpanID(), clients[0].Parent().SpanID())
			assert.Contains(t, sent, clients[0].SpanContext().TraceID().String())

			for _, attr := range clients[0].Attributes() {
				assert.NotContains(t, attr.Value.String(), planted, string(attr.Key))
			}

			assert.Contains(t, attrOf(clients[0], "url.full"), "/api/v1/namespaces/"+nsName+"/configmaps/"+cmName)
		})
	}
}

func attrOf(span sdktrace.ReadOnlySpan, key string) string {
	for _, attr := range span.Attributes() {
		if attr.Key == attribute.Key(key) {
			return attr.Value.String()
		}
	}

	return ""
}
