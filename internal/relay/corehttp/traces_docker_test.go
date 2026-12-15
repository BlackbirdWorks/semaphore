//go:build docker

package corehttp_test

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

const (
	incomingTrace  = "4bf92f3577b34da6a3ce929d0e0e4736"
	incomingParent = "00f067aa0e0e0e0e"
	incomingHeader = "00-" + incomingTrace + "-" + incomingParent + "-01"
	incomingBag    = "tenant=acme"
)

// A request that carries a traceparent and a baggage, and that causes a lookup in a real Valkey or Redis store, is one
// trace: the server span (the root of a new trace that links the incoming span: the caller is untrusted), the span of
// the handler under it, the span of the segment lookups under that, and the commands that were sent to the store under
// that, all with the trace ID of the request. No span holds a member of the set.
func TestE2E_TraceFollowsARequestToTheSegmentStore(t *testing.T) {
	t.Parallel()

	for _, kind := range []string{kindValkey, kindRedis} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()

			traceFollowsToSegmentStore(t, kind)
		})
	}
}

func traceFollowsToSegmentStore(t *testing.T, kind string) {
	t.Helper()

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	store := startValkey(t)
	rig := segmentRigTraced(t, kind, store.address, provider)

	store.add(t, "aud", "alice-secret")

	headers := keyHeader(tenantKey)
	headers.Set("Traceparent", incomingHeader)
	headers.Set("Baggage", incomingBag)
	headers.Set("Content-Type", "application/json")

	// the first lookups may wait for the connection: the request is sent until the member is found
	var served bool

	require.Eventually(t, func() bool {
		code, _, body := do(t, http.MethodPost, rig.url+pathOFREPOne+"dyn-flag",
			`{"context":{"targetingKey":"alice-secret"}}`, headers)

		served = code == http.StatusOK && strings.Contains(string(body), `"value":true`)

		return served
	}, eventually, poll)

	spans := sink.Ended()
	byID := map[trace.SpanID]sdktrace.ReadOnlySpan{}

	for _, span := range spans {
		byID[span.SpanContext().SpanID()] = span
	}

	var requestTrace string

	for _, span := range spans {
		if span.SpanKind() == trace.SpanKindServer && linksTo(span, incomingTrace) {
			requestTrace = span.SpanContext().TraceID().String()
		}
	}

	require.NotEmpty(t, requestTrace, "the request is a server span that links the incoming trace")
	assert.NotEqual(t, incomingTrace, requestTrace, "the trace of the request is new")

	var lookups sdktrace.ReadOnlySpan

	for _, span := range spans {
		if span.Name() == "segmentLookups" && span.SpanContext().TraceID().String() == requestTrace {
			lookups = span
		}
	}

	require.NotNil(t, lookups, "the lookups of the request are a span of its trace")

	// the span of the handler is between them: the lookups are its child, and it is a child of the server span
	handler := byID[lookups.Parent().SpanID()]
	require.NotNil(t, handler)
	assert.Equal(t, "flagEvaluation", handler.Name())

	server := byID[handler.Parent().SpanID()]
	require.NotNil(t, server)
	assert.Equal(t, trace.SpanKindServer, server.SpanKind())
	assert.False(t, server.Parent().IsValid(), "the incoming span is not the parent of the server span")
	require.Len(t, server.Links(), 1)
	assert.Equal(t, incomingParent, server.Links()[0].SpanContext.SpanID().String(), "the incoming span is a link")

	commands := 0

	for _, span := range spans {
		if span.Parent().SpanID() == lookups.SpanContext().SpanID() {
			commands++

			assert.Equal(t, trace.SpanKindClient, span.SpanKind())
			assert.Equal(t, requestTrace, span.SpanContext().TraceID().String())
		}
	}

	assert.Positive(t, commands, "the commands to the store are children of the lookups")

	for _, span := range spans {
		for _, kv := range span.Attributes() {
			assert.NotContains(t, kv.Value.String(), "alice-secret")
		}
	}
}
