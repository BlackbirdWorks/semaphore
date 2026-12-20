package corehttp_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"strings"
	"sync"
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
	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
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

// trustRigOptions shape a [trustRig]: whether the relay trusts its callers, the sampler of the tracer provider (nil
// samples everything) and the logger of the server (nil discards the logs).
type trustRigOptions struct {
	sampler       sdktrace.Sampler
	logger        *slog.Logger
	trustedCaller bool
}

func newTrustRig(t *testing.T, opts *trustRigOptions) *trustRig {
	t.Helper()

	sink := tracetest.NewSpanRecorder()
	providerOpts := []sdktrace.TracerProviderOption{sdktrace.WithSpanProcessor(sink)}

	if opts.sampler != nil {
		providerOpts = append(providerOpts, sdktrace.WithSampler(opts.sampler))
	}

	provider := sdktrace.NewTracerProvider(providerOpts...)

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

	base := testclient.New(t).Transport
	source := &callingSource{
		Source: rig.core, client: providers.HTTPClient(waitBound, base), downstream: down.URL,
	}

	srv, err := corehttp.New(source, &corehttp.Config{
		Settings: &api.Settings{
			MonitoringPort: opsPort, Telemetry: opentelemetry.Settings{TrustedCaller: opts.trustedCaller},
			Version:                  "",
			Mode:                     "",
			Host:                     "",
			MonitoringHost:           nil,
			UnixSocketMode:           nil,
			UnixSocketPath:           "",
			WebsocketAllowedOrigins:  nil,
			TLS:                      nil,
			MonitoringTLS:            nil,
			OfrepEventStream:         ofrep.EventStream{},
			ValidateFlags:            semaphore.ValidateFlagsLimits{},
			EvaluationMaxBodyBytes:   0,
			CollectorMaxBodyBytes:    0,
			ConfigSyncMinInterval:    0,
			CollectorMaxEvents:       0,
			InProcessEvaluation:      false,
			AllowContextDateTime:     false,
			DisableSSE:               false,
			DisableWebsocket:         false,
			WebsocketPingInterval:    0,
			Port:                     0,
			EnableH2C:                false,
			Debug:                    false,
			Swagger:                  false,
			Pprof:                    false,
			ExposeLegacyMetrics:      false,
			DisableVersionHeader:     false,
			DisableSemaphoreMetadata: false,
		},
		Streams: rig.streams, Metrics: metrics, Readiness: rig.ready, Logger: opts.logger,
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
// observability.tracing.trustedCaller everything a gateway sets. The rows go through the real handler of both listeners
// on a real server, and the admin refresh makes a call with the instrumented client of the relay while it serves.
func TestTracing_TrustOfTheCaller(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		wantClient    string
		trustedCaller bool
		ops           bool
	}{
		{name: "main listener untrusted caller", wantClient: peer},
		{name: "main listener trusted caller", trustedCaller: true, wantClient: lastForwarded},
		{name: "ops listener untrusted caller", ops: true, wantClient: peer},
		{name: "ops listener trusted caller", trustedCaller: true, ops: true, wantClient: lastForwarded},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newTrustRig(t, &trustRigOptions{trustedCaller: tt.trustedCaller})
			target, key := rig.mainURL+pathOFREPBulk, tenantKey

			if tt.ops {
				target, key = rig.opsURL+pathRefresh, adminKey
			}

			code, _, _ := do(t, http.MethodPost, target, plainBody, callerHeaders(key))
			require.Equal(t, http.StatusOK, code)

			server := rig.serverSpans(t)[0]
			assert.Equal(t, tt.wantClient, clientAddress(server), "the address of the client")

			if tt.trustedCaller {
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

			if tt.trustedCaller {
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

// syncBuffer is a log destination that the server goroutine and the test can use together.
type syncBuffer struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	got, err := b.buf.Write(p)
	if err != nil {
		return got, fmt.Errorf("write: %w", err)
	}

	return got, nil
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.String()
}

// A caller that sends a sampled traceparent cannot make the relay sample (and so cannot raise the volume and the cost
// of the traces) unless trustedCaller says that the caller is a gateway of the operator: the relay samples nothing of
// its own (ratio 0), and the call that it makes while it serves the request carries the decision in its traceparent.
// The trace id of the log line of the request is the id of its own trace, never one that the caller chose.
func TestTracing_CallerSampling(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		wantSampled   string
		trustedCaller bool
		wantCallerLog bool
	}{
		{name: "untrusted caller", wantSampled: "-00"},
		{name: "trusted caller", trustedCaller: true, wantSampled: "-01", wantCallerLog: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logs := &syncBuffer{}

			logger, err := slogkit.New("json", "debug", slogkit.WithWriter(logs))
			require.NoError(t, err)

			rig := newTrustRig(t, &trustRigOptions{
				trustedCaller: tt.trustedCaller, logger: logger.Slog,
				sampler: sdktrace.ParentBased(sdktrace.TraceIDRatioBased(0)),
			})

			code, _, _ := do(t, http.MethodPost, rig.opsURL+pathRefresh, plainBody, callerHeaders(adminKey))
			require.Equal(t, http.StatusOK, code)

			var down downstreamCall

			select {
			case down = <-rig.downstream:
			case <-time.After(waitBound):
				require.FailNow(t, "the relay made no call while it served the request")
			}

			assert.True(t, strings.HasSuffix(down.header.Get("Traceparent"), tt.wantSampled),
				"the sampled flag of the call of the relay: %s", down.header.Get("Traceparent"))

			require.Eventually(t, func() bool { return strings.Contains(logs.String(), `"msg":"Success"`) },
				waitBound, tracePoll, "the access log line")
			assert.Equal(t, tt.wantCallerLog, strings.Contains(logs.String(), callerTraceID),
				"the trace id of the caller is in the log only when the caller is trusted")
		})
	}
}

// RefreshFlagSet is Refresh: the double has one place to look at.
func (s *callingSource) RefreshFlagSet(ctx context.Context, _ string) (relaycore.RefreshResult, error) {
	return s.Refresh(ctx)
}
