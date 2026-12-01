package segmentstore_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/segmentstore"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	tracedPassword = "s3cr3t-pass"
	tracedMember   = "alice-secret-member"
	noPermReply    = "-NOPERM this user has no permissions to run the command\r\n"
)

func newTracing(t *testing.T) (tracing.Providers, *tracetest.SpanRecorder) {
	t.Helper()

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	return tracing.New(provider, nil, nil), sink
}

// tracedEnv has the password of the connection.
func tracedEnv(name string) (string, bool) {
	if name == "TRACEDPASS" {
		return tracedPassword, true
	}

	return "", false
}

func allText(spans []sdktrace.ReadOnlySpan) []string {
	var texts []string

	for _, span := range spans {
		texts = append(texts, span.Name(), span.Status().Description)

		for _, kv := range span.Attributes() {
			texts = append(texts, string(kv.Key), kv.Value.String())
		}

		for _, event := range span.Events() {
			texts = append(texts, event.Name)

			for _, kv := range event.Attributes {
				texts = append(texts, kv.Value.String())
			}
		}
	}

	return texts
}

// With tracing on, the commands of a Redis connection are client spans, children of the span of the call, and neither
// the password nor a member (a value of the command) is in any span.
func TestConnectionsRedisTracing(t *testing.T) {
	t.Parallel()

	providers, sink := newTracing(t)
	stub := startRespStub(t)
	reply := noPermReply
	stub.reply.Store(&reply)

	doc := "version: 2\nconnections:\n  probe: {type: redis, addresses: [\"" + stub.address + "\"], " +
		"password: {fromEnv: TRACEDPASS}, timeouts: {connect: 1s, read: 1s, write: 1s}}\n"

	cfg, err := bootstrap.Parse([]byte(doc), nil, bootstrap.LoadOptions{LookupEnv: tracedEnv})
	require.NoError(t, err)

	conns := segmentstore.NewConnections(cfg, segmentstore.Options{
		RetryInterval: tick, Tracing: &providers, Secrets: bootstrap.LoadOptions{LookupEnv: tracedEnv},
	})

	binding, err := conns.Bind("probe", segment.MissingNotMember, []flagruntime.BoundDefinition{{Name: segAudience}})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})

	go func() {
		defer close(done)

		conns.Run(ctx)
	}()

	require.Eventually(t, func() bool { return stateOf(conns, "probe") == stateConnected }, waitFor, tick)

	callCtx, parent := providers.Start(t.Context(), "test", "request", trace.SpanKindServer)
	lookups := []segment.Lookup{{Segment: segAudience, ID: tracedMember}}
	require.Error(t, binding.Provider.Contains(callCtx, lookups))
	parent.End()

	cancel()
	<-done
	require.NoError(t, conns.Shutdown(t.Context()))

	var children []sdktrace.ReadOnlySpan

	for _, span := range sink.Ended() {
		if span.Parent().SpanID() == parent.SpanContext().SpanID() {
			children = append(children, span)
		}
	}

	require.NotEmpty(t, children, "the commands of the call are children of its span")

	for _, span := range children {
		assert.Equal(t, trace.SpanKindClient, span.SpanKind())
		assert.Equal(t, parent.SpanContext().TraceID(), span.SpanContext().TraceID())
	}

	for _, text := range allText(sink.Ended()) {
		assert.NotContains(t, text, tracedPassword)
		assert.NotContains(t, text, tracedMember)
	}
}

// A Valkey connection is dialled with the client of valkeyotel when tracing is on; the stub does not speak the
// protocol of the handshake, so the dial fails, with the class of the failure only.
func TestConnectionsValkeyTracing(t *testing.T) {
	t.Parallel()

	providers, _ := newTracing(t)
	stub := startRespStub(t)
	reply := noPermReply
	stub.reply.Store(&reply)

	doc := "version: 2\nconnections:\n  fast: {type: valkey, addresses: [\"" + stub.address + "\"], " +
		"forceSingleClient: true, timeouts: {connect: 1s, io: 1s}}\n"

	cfg, err := bootstrap.Parse([]byte(doc), nil, bootstrap.LoadOptions{})
	require.NoError(t, err)

	conns := segmentstore.NewConnections(cfg, segmentstore.Options{RetryInterval: tick, Tracing: &providers})

	_, err = conns.Bind("fast", segment.MissingNotMember, []flagruntime.BoundDefinition{{Name: segAudience}})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})

	go func() {
		defer close(done)

		conns.Run(ctx)
	}()

	require.Eventually(t, func() bool { return stateOf(conns, "fast") == stateError }, waitFor, tick)

	cancel()
	<-done
	require.NoError(t, conns.Shutdown(t.Context()))
	assert.NotContains(t, stateOf(conns, "fast"), tracedPassword)
}
