package httpstore_test

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/baggage"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/httpstore"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const secretHeader = "Bearer very-secret-token"

// With tracing on, a read is a client span, a child of the span of the call, and the request carries the trace
// context and the baggage; no attribute holds the credentials of the headers or the key of the object.
func TestHTTPStore_Get_Tracing(t *testing.T) {
	t.Parallel()

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	srv, log := startHTTP(t, serveBody("flags: {}"))
	store := storeOn(t, srv.URL+"/control", func(cfg *httpstore.Config) {
		cfg.Tracing = tracing.New(provider, nil, nil)
		cfg.Headers = httpstore.HTTPHeaders{headerAuth: secretHeader}
		cfg.AllowCleartext = true
	})

	member, err := baggage.NewMember("tenant", "acme")
	require.NoError(t, err)

	bag, err := baggage.New(member)
	require.NoError(t, err)

	ctx, parent := provider.Tracer("test").Start(baggage.ContextWithBaggage(t.Context(), bag), "parent")

	_, err = store.Get(ctx, objectstore.GetRequest{Key: "manifests/stable.yaml", Limit: httpLimit})
	require.NoError(t, err)
	parent.End()

	seen := log.all()
	require.Len(t, seen, 1)
	assert.Contains(t, seen[0].header.Get("Traceparent"), parent.SpanContext().TraceID().String())
	assert.Equal(t, "tenant=acme", seen[0].header.Get("Baggage"))
	assert.Equal(t, secretHeader, seen[0].header.Get(headerAuth), "the request itself is not changed")

	var span sdktrace.ReadOnlySpan

	for _, ended := range sink.Ended() {
		if ended.Name() == "HTTP GET" {
			span = ended
		}
	}

	require.NotNil(t, span)
	assert.Equal(t, trace.SpanKindClient, span.SpanKind())
	assert.Equal(t, parent.SpanContext().SpanID(), span.Parent().SpanID())

	for _, kv := range span.Attributes() {
		assert.NotContains(t, kv.Value.String(), "very-secret-token")
	}

	assert.Equal(t, http.StatusOK, int(srvStatus(span)))
}

func srvStatus(span sdktrace.ReadOnlySpan) int64 {
	for _, kv := range span.Attributes() {
		if kv.Key == "http.response.status_code" {
			return kv.Value.AsInt64()
		}
	}

	return 0
}
