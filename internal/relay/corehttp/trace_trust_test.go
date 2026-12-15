package corehttp_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/api/opentelemetry"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	callerTraceID = "4bf92f3577b34da6a3ce929d0e0ea001"
	callerSpanID  = traceParentID
	callerState   = "vendor=attacker"
	callerBaggage = "tenant=evil"
	// forwardedFor is what a client sends: the right-most entry is the one the nearest proxy appended.
	forwardedFor = "203.0.113.7, 198.51.100.9"
	peer         = "127.0.0.1"
	// lastForwarded is the right-most entry of forwardedFor.
	lastForwarded = "198.51.100.9"
)

// downstreamCall is what a server that the relay calls while it serves a request received.
type downstreamCall struct {
	header http.Header
}

// callingSource makes one call to a downstream server, with the client of the relay and the context of the request,
// when the admin API asks for a refresh: it is an outgoing call made while serving.
type callingSource struct {
	corehttp.Source

	client     *http.Client
	downstream string
}

func (s *callingSource) Refresh(ctx context.Context) (relaycore.RefreshResult, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.downstream, http.NoBody)
	if err != nil {
		return relaycore.RefreshResult{}, fmt.Errorf("downstream request: %w", err)
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return relaycore.RefreshResult{}, fmt.Errorf("downstream call: %w", err)
	}

	_ = resp.Body.Close()

	result, err := s.Source.Refresh(ctx)
	if err != nil {
		return result, fmt.Errorf("refresh: %w", err)
	}

	return result, nil
}

// trustRig is a relay behind a real HTTP server, with an in-memory span recorder and a downstream server that records
// what the relay sends it.
type trustRig struct {
	sink       *tracetest.SpanRecorder
	downstream <-chan downstreamCall
	mainURL    string
	opsURL     string
}

func newTrustRig(t *testing.T, trustCaller bool) *trustRig {
	t.Helper()

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	calls := make(chan downstreamCall, 4)
	down := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls <- downstreamCall{header: r.Header.Clone()}

		w.WriteHeader(http.StatusNoContent)
	}))

	t.Cleanup(down.Close)

	rig := newV2With(t, &v2Options{tracer: provider})
	providers := tracing.New(provider, nil, nil)

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	source := &callingSource{
		Source: rig.core, client: providers.HTTPClient(waitBound, http.DefaultTransport), downstream: down.URL,
	}

	srv, err := corehttp.New(source, &corehttp.Config{
		Settings: &api.Settings{
			MonitoringPort: opsPort, Telemetry: opentelemetry.Settings{TrustCaller: trustCaller},
		},
		Streams: rig.streams, Metrics: metrics, Readiness: rig.ready,
	}, api.WithTracing(provider, providers.Propagator))
	require.NoError(t, err)

	return &trustRig{sink: sink, downstream: calls, mainURL: serve(t, &srv), opsURL: serveOps(t, &srv)}
}

// callerHeaders are the headers of a caller that tries to choose the trace, the sampling, the baggage and its address.
func callerHeaders(key string) http.Header {
	header := keyHeader(key)
	header.Set("Traceparent", "00-"+callerTraceID+"-"+callerSpanID+"-01")
	header.Set("Tracestate", callerState)
	header.Set("Baggage", callerBaggage)
	header.Set("X-Forwarded-For", forwardedFor)

	return header
}

// serverSpans waits for the ended server spans of the rig, and requires exactly one.
func (r *trustRig) serverSpans(t *testing.T) []sdktrace.ReadOnlySpan {
	t.Helper()

	var found []sdktrace.ReadOnlySpan

	require.Eventually(t, func() bool {
		found = found[:0]

		for _, span := range r.sink.Ended() {
			if span.SpanKind() == trace.SpanKindServer {
				found = append(found, span)
			}
		}

		return len(found) > 0
	}, waitBound, tracePoll, "the request has a server span")
	require.Len(t, found, 1, "exactly one server span")

	return found
}

func clientAddress(span sdktrace.ReadOnlySpan) string {
	for _, kv := range span.Attributes() {
		if kv.Key == attribute.Key("client.address") {
			return kv.Value.AsString()
		}
	}

	return ""
}

// What the relay believes of the caller: by default nothing (the caller may be anyone on the internet), with
// observability.tracing.trustCaller everything a gateway sets. The rows go through the real handler of both listeners
// on a real server, and the admin refresh makes a call with the instrumented client of the relay while it serves.
func TestTracing_TrustOfTheCaller(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		wantClient  string
		trustCaller bool
		ops         bool
	}{
		{name: "main listener untrusted caller", wantClient: peer},
		{name: "main listener trusted caller", trustCaller: true, wantClient: lastForwarded},
		{name: "ops listener untrusted caller", ops: true, wantClient: peer},
		{name: "ops listener trusted caller", trustCaller: true, ops: true, wantClient: lastForwarded},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newTrustRig(t, tt.trustCaller)
			target, key := rig.mainURL+pathOFREPBulk, tenantKey

			if tt.ops {
				target, key = rig.opsURL+pathRefresh, adminKey
			}

			code, _, _ := do(t, http.MethodPost, target, plainBody, callerHeaders(key))
			require.Equal(t, http.StatusOK, code)

			server := rig.serverSpans(t)[0]
			assert.Equal(t, tt.wantClient, clientAddress(server), "the address of the client")

			if tt.trustCaller {
				assert.Equal(t, callerTraceID, server.SpanContext().TraceID().String(), "the trace of the caller")
				assert.Equal(t, callerSpanID, server.Parent().SpanID().String(), "a child of the caller")
				assert.True(t, server.Parent().IsRemote())
				assert.Empty(t, server.Links())
			} else {
				assert.NotEqual(t, callerTraceID, server.SpanContext().TraceID().String(), "a new trace")
				assert.False(t, server.Parent().IsValid(), "no parent")
				require.Len(t, server.Links(), 1, "the caller is a link")
				assert.Equal(t, callerTraceID, server.Links()[0].SpanContext.TraceID().String())
				assert.Equal(t, callerSpanID, server.Links()[0].SpanContext.SpanID().String())
			}

			if !tt.ops {
				return
			}

			var down downstreamCall

			select {
			case down = <-rig.downstream:
			case <-time.After(waitBound):
				require.FailNow(t, "the relay made no call while it served the request")
			}

			sent := down.header.Get("Traceparent")
			assert.Contains(t, sent, server.SpanContext().TraceID().String(), "the call is in the trace of the server")

			if tt.trustCaller {
				assert.Equal(t, callerBaggage, down.header.Get("Baggage"), "the baggage of the caller flows")
				assert.Equal(t, callerState, down.header.Get("Tracestate"))

				return
			}

			assert.NotContains(t, sent, callerTraceID, "the call is not in the trace of the caller")
			assert.Empty(t, down.header[textproto.CanonicalMIMEHeaderKey("Baggage")], "no baggage of the caller")
			assert.Empty(t, down.header.Get("Tracestate"), "no tracestate of the caller")
		})
	}
}
