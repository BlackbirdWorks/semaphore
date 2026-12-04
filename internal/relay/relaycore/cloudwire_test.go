package relaycore_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// cloudWire is a proxy in front of a storage emulator that counts what the relay asks of it: the requests that list,
// the requests that describe one object, and the requests that read one. It sits on the network, so what it counts
// is what left the relay.
type cloudWire struct {
	// URL is the address of the proxy.
	URL   string
	lists atomic.Int64
	heads atomic.Int64
	reads atomic.Int64
}

func startCloudWire(t *testing.T, target string) *cloudWire {
	t.Helper()

	upstream, err := url.Parse(target)
	require.NoError(t, err)

	wire := &cloudWire{}
	proxy := httputil.NewSingleHostReverseProxy(upstream)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Query().Get("comp") == "list", strings.HasSuffix(r.URL.Path, "/o"):
			wire.lists.Add(1)
		case r.Method == http.MethodHead:
			wire.heads.Add(1)
		case r.Method == http.MethodGet:
			wire.reads.Add(1)
		}

		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)

	wire.URL = srv.URL

	return wire
}

// total is every request that reached the emulator.
func (w *cloudWire) total() int64 { return w.lists.Load() + w.heads.Load() + w.reads.Load() }

// spanSink records the spans of a test and turns tracing on in the dependencies of the core.
type spanSink struct {
	*tracetest.SpanRecorder

	provider *sdktrace.TracerProvider
}

func newSpanSink(t *testing.T) *spanSink {
	t.Helper()

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	return &spanSink{SpanRecorder: sink, provider: provider}
}

// tune puts the tracing providers of the sink in the dependencies.
func (s *spanSink) tune(d *relaycore.Deps) {
	d.Tracing = tracing.New(s.provider, nil, nil)
}

// assertClientSpans checks that every request that reached the emulator is one client span below a pass of the flag
// sources, and that no span carries a secret.
func (s *spanSink) assertClientSpans(t *testing.T, wire *cloudWire, secrets ...string) {
	t.Helper()

	s.assertClientSpanCount(t, wire.total(), secrets...)
}

// assertClientSpanCount is [spanSink.assertClientSpans] for a server that counts its own requests.
func (s *spanSink) assertClientSpanCount(t *testing.T, requests int64, secrets ...string) {
	t.Helper()

	passes := s.passSpans()
	clients, others := s.splitClientSpans(passes)

	// the client spans of the other components (the webhook kinds of the exporters and the notifiers, which run in
	// their own background spans) are not requests of a pass, and carry no secret either
	for _, span := range others {
		assertNoSecret(t, span, secrets)
	}

	require.NotEmpty(t, passes)
	assert.Len(t, clients, int(requests), "one client span for each request that left the relay")

	for _, call := range clients {
		pass, ok := passes[call.Parent().SpanID()]
		require.True(t, ok, "the request %s is a child of a pass", call.Name())
		assert.Equal(t, pass.SpanContext().TraceID(), call.SpanContext().TraceID())
		assertNoSecret(t, call, secrets)
	}
}

// sourceClientSpans are the client spans of the requests of a pass of the flag sources: the ones below a pass span. The
// client spans of the other components (the webhook kinds, which run in their own background spans) are not among them.
func (s *spanSink) sourceClientSpans() []sdktrace.ReadOnlySpan {
	clients, _ := s.splitClientSpans(s.passSpans())

	return clients
}

// passSpans are the spans of the passes of the flag sources by span ID.
func (s *spanSink) passSpans() map[trace.SpanID]sdktrace.ReadOnlySpan {
	passes := map[trace.SpanID]sdktrace.ReadOnlySpan{}

	for _, span := range s.Ended() {
		if span.Name() == "flagsource poll" {
			passes[span.SpanContext().SpanID()] = span
		}
	}

	return passes
}

// splitClientSpans separates the client spans that are a child of a pass from the other client spans.
func (s *spanSink) splitClientSpans(
	passes map[trace.SpanID]sdktrace.ReadOnlySpan,
) ([]sdktrace.ReadOnlySpan, []sdktrace.ReadOnlySpan) {
	var clients, others []sdktrace.ReadOnlySpan

	for _, span := range s.Ended() {
		if span.SpanKind() != trace.SpanKindClient {
			continue
		}

		if _, ok := passes[span.Parent().SpanID()]; ok {
			clients = append(clients, span)
		} else {
			others = append(others, span)
		}
	}

	return clients, others
}

// assertNoSecret checks that no attribute of the span holds one of the secrets.
func assertNoSecret(t *testing.T, span sdktrace.ReadOnlySpan, secrets []string) {
	t.Helper()

	for _, attr := range span.Attributes() {
		for _, secret := range secrets {
			assert.NotContains(t, attr.Value.String(), secret)
		}
	}
}
