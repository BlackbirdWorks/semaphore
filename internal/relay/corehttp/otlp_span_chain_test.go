package corehttp_test

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	collectorpb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"

	"github.com/blackbirdworks/semaphore/internal/relay/api/opentelemetry"
)

const (
	chainCallerTrace = "4bf92f3577b34da6a3ce929d0e0ea002"
	chainCallerSpan  = "00f067aa0e0e0e0e"
	chainRoute       = "/ofrep/v1/evaluate/flags/{flagKey}"
	chainBulkRoute   = "/ofrep/v1/evaluate/flags"

	chainDefaultService = "semaphore"
	chainAlwaysOn       = "always_on"
)

// otlpReceiver is a collector: it decodes what the exporter of the relay sends on /v1/traces.
type otlpReceiver struct {
	requests []*collectorpb.ExportTraceServiceRequest
	// all is every span that arrived, whatever take returned: the check of the orphans reads it after the shutdown
	all []*tracepb.Span
	mu  sync.Mutex
}

func startOTLPReceiver(t *testing.T) (*otlpReceiver, string) {
	t.Helper()

	got := &otlpReceiver{}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		assert.NoError(t, err)

		var request collectorpb.ExportTraceServiceRequest

		assert.NoError(t, proto.Unmarshal(body, &request))

		got.mu.Lock()
		got.requests = append(got.requests, &request)
		got.mu.Unlock()

		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)

	return got, server.URL
}

// take is what the receiver got since the last call: the resource attributes and the spans.
func (o *otlpReceiver) take() (map[string]string, []*tracepb.Span) {
	o.mu.Lock()
	defer o.mu.Unlock()

	resource := map[string]string{}

	var spans []*tracepb.Span

	for _, request := range o.requests {
		for _, rs := range request.GetResourceSpans() {
			for _, attr := range rs.GetResource().GetAttributes() {
				resource[attr.GetKey()] = attr.GetValue().GetStringValue()
			}

			for _, scope := range rs.GetScopeSpans() {
				spans = append(spans, scope.GetSpans()...)
			}
		}
	}

	o.requests = nil
	o.all = append(o.all, spans...)

	return resource, spans
}

func spanAttribute(span *tracepb.Span, key string) string {
	for _, attr := range span.GetAttributes() {
		if attr.GetKey() == key {
			return attr.GetValue().GetStringValue()
		}
	}

	return ""
}

// chainCase is a request to the relay: a bulk or a single evaluation, with a traceparent (flags) or without.
type chainCase struct {
	traceparent string
	name        string
	bulk        bool
}

// The span chain as the backend receives it: the relay starts with tracing on and an OTLP endpoint (the start of the
// OpenTelemetry service as the binary does it), and a request to a flag with a Valkey lookup segment arrives at an OTLP
// receiver as one trace: the server span is the root (or the child of the caller when the caller is trusted), the
// store client span is below it, every parent is in the batch, and the resource has the service name. Whether a
// request is exported at all depends on the sampler and on the caller: the rows are the answer to "why no traces".
func TestOTLPSpanChain(t *testing.T) {
	// the process environment carries the endpoint and the sampler, so the rows run one after the other
	const (
		sampled   = "00-" + chainCallerTrace + "-" + chainCallerSpan + "-01"
		unsampled = "00-" + chainCallerTrace + "-" + chainCallerSpan + "-00"
	)

	cases := []chainCase{
		{name: "no traceparent, single"},
		{name: "no traceparent, bulk", bulk: true},
		{name: "sampled traceparent, single", traceparent: sampled},
		{name: "sampled traceparent, bulk", traceparent: sampled, bulk: true},
		{name: "unsampled traceparent, single", traceparent: unsampled},
		{name: "unsampled traceparent, bulk", traceparent: unsampled, bulk: true},
	}

	configs := []struct {
		name        string
		sampler     string
		ratio       string
		serviceName string
		envService  string
		wantService string
		trusted     bool
		// exported is whether a request is exported, for no, sampled and unsampled traceparent
		exported [3]bool
	}{
		{name: "default_untrusted", wantService: chainDefaultService, exported: [3]bool{true, true, true}},
		{name: "default_trusted", trusted: true, wantService: chainDefaultService,
			exported: [3]bool{true, true, false}},
		{name: "always_on_trusted", sampler: chainAlwaysOn, trusted: true, serviceName: "from-file",
			wantService: "from-file", exported: [3]bool{true, true, true}},
		{name: "ratio0_untrusted", sampler: "parentbased_traceidratio", ratio: "0",
			envService: "from-env", wantService: "from-env", exported: [3]bool{false, false, false}},
		{name: "ratio0_trusted", sampler: "parentbased_traceidratio", ratio: "0",
			trusted: true, wantService: chainDefaultService, exported: [3]bool{false, true, false}},
	}

	for _, cfg := range configs {
		t.Run(cfg.name, func(t *testing.T) {
			received, endpoint := startOTLPReceiver(t)

			// registers the restore of each variable; ExportEnvironment then sets the ones of the settings
			for _, name := range []string{
				"OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
				"OTEL_EXPORTER_OTLP_PROTOCOL", "OTEL_TRACES_EXPORTER", "OTEL_TRACES_SAMPLER", "OTEL_TRACES_SAMPLER_ARG",
				"OTEL_SERVICE_NAME", "OTEL_RESOURCE_ATTRIBUTES", "OTEL_SDK_DISABLED", "OTEL_PROPAGATORS",
			} {
				t.Setenv(name, "")
			}

			t.Setenv("OTEL_SERVICE_NAME", cfg.envService)
			t.Setenv("OTEL_TRACES_SAMPLER_ARG", cfg.ratio)

			settings := &opentelemetry.Settings{
				OTLPEndpoint: endpoint, Sampler: cfg.sampler, ServiceName: cfg.serviceName, TrustedCaller: cfg.trusted,
			}

			opentelemetry.ExportEnvironment(os.Getenv, settings)

			service := opentelemetry.NewOtelService()
			require.NoError(t, service.Init(t.Context(), settings))

			// runs after the shutdown below and after the close of the rig (cleanups run last to first): the background
			// loops are stopped, so each of their spans is ended and flushed
			t.Cleanup(func() { assertNoOrphan(t, received) })
			t.Cleanup(
				func() { assert.NoError(t, service.TracerProvider().Shutdown(context.WithoutCancel(t.Context()))) },
			)

			rig := newJoinRigTuned(t, joinNoCache, 1, storeUp, func(opts *v2Options) {
				opts.tracer = nil
				opts.otel = &service
				opts.trustedCaller = cfg.trusted
			})

			for _, request := range cases {
				// what the setup of the rig exported (the dial of the store) is not a request
				require.NoError(t, service.TracerProvider().ForceFlush(t.Context()))
				received.take()

				resource, spans := sendChainRequest(t, rig, &service, received, request)

				if !cfg.exported[request.index()] {
					assert.Empty(t, spans, request.name+": the relay must export nothing")

					continue
				}

				require.NotEmpty(t, spans, request.name)
				assert.Equal(t, cfg.wantService, resource["service.name"], request.name)
				assertChain(t, request, spans, cfg.trusted)
			}
		})
	}
}

// index is the column of the traceparent in the rows of the table: none, sampled, unsampled.
func (c chainCase) index() int {
	switch {
	case c.traceparent == "":
		return 0
	case strings.HasSuffix(c.traceparent, "-01"):
		return 1
	default:
		return 2
	}
}

// route is the route of the request.
func (c chainCase) route() string {
	if c.bulk {
		return chainBulkRoute
	}

	return chainRoute
}

// sendChainRequest sends the request, flushes the tracer provider (no timer is waited for) and returns what the
// receiver got for it: the resource attributes and the spans of the request.
func sendChainRequest(
	t *testing.T, rig *joinRig, service *opentelemetry.OtelService, received *otlpReceiver, request chainCase,
) (map[string]string, []*tracepb.Span) {
	t.Helper()

	headers := keyHeader(tenantKey)
	if request.traceparent != "" {
		headers.Set("Traceparent", request.traceparent)
	}

	url, body := rig.rig.url+pathOFREPOne+flagOne, `{"context":{"targetingKey":"fresh"}}`
	if request.bulk {
		url = rig.rig.url + pathOFREPBulk
		body = `{"context":{"targetingKey":"fresh","semaphore":{"flagList":["` + flagOne + `"]}}}`
	}

	code, _, answer := do(t, http.MethodPost, url, body, headers)
	require.Equal(t, http.StatusOK, code, string(answer))
	require.NoError(t, service.TracerProvider().ForceFlush(t.Context()))

	resource, spans := received.take()

	return resource, requestOnly(spans)
}

// requestOnly keeps the trace of the request, the one of its server span. The background work (the start-up probe, the
// polls) has traces of its own, with client spans below a background root: they arrive when they end, so they may be in
// the batch or not, whatever the timing.
func requestOnly(spans []*tracepb.Span) []*tracepb.Span {
	var trace []byte

	for _, span := range spans {
		if span.GetKind() == tracepb.Span_SPAN_KIND_SERVER {
			trace = span.GetTraceId()
		}
	}

	var out []*tracepb.Span

	for _, span := range spans {
		if bytes.Equal(span.GetTraceId(), trace) {
			out = append(out, span)
		}
	}

	return out
}

// assertNoOrphan reads every span the receiver got, after the shutdown flushed them all: each has its parent in the
// receiver, or is a root, or is the child of the remote caller; each background trace starts at a background root.
func assertNoOrphan(t *testing.T, received *otlpReceiver) {
	t.Helper()

	received.mu.Lock()
	defer received.mu.Unlock()

	all := received.all
	for _, request := range received.requests {
		for _, rs := range request.GetResourceSpans() {
			for _, scope := range rs.GetScopeSpans() {
				all = append(all, scope.GetSpans()...)
			}
		}
	}

	ids := map[string]bool{}
	for _, span := range all {
		ids[string(span.GetSpanId())] = true
	}

	for _, span := range all {
		parent := span.GetParentSpanId()
		if len(parent) == 0 || hexOf(parent) == chainCallerSpan {
			continue
		}

		assert.True(t, ids[string(parent)], "orphan span "+span.GetName()+" of trace "+hexOf(span.GetTraceId()))
	}
}

// assertChain checks the spans that one request exported: one trace, a server span that is the root (the child of the
// caller when it is trusted), the client span of the store below it, every parent in the batch.
func assertChain(t *testing.T, request chainCase, spans []*tracepb.Span, trusted bool) {
	t.Helper()

	route := request.route()
	byID := map[string]*tracepb.Span{}
	traces := map[string]bool{}

	for _, span := range spans {
		byID[string(span.GetSpanId())] = span
		traces[string(span.GetTraceId())] = true
	}

	assert.Len(t, traces, 1, request.name+": one trace for one request")

	var server, client *tracepb.Span

	for _, span := range spans {
		if span.GetKind() == tracepb.Span_SPAN_KIND_SERVER {
			server = span
		}

		if span.GetKind() == tracepb.Span_SPAN_KIND_CLIENT {
			client = span
		}

		assert.NotEqual(
			t,
			tracepb.Status_STATUS_CODE_ERROR,
			span.GetStatus().GetCode(),
			request.name+": "+span.GetName(),
		)
	}

	require.NotNil(t, server, request.name+": no server span")
	assert.Equal(t, "POST "+route, server.GetName(), request.name)
	assert.Equal(t, route, spanAttribute(server, "http.route"), request.name)

	joins := trusted && request.traceparent != ""
	if joins {
		assert.Equal(t, chainCallerSpan, hexOf(server.GetParentSpanId()), request.name+": child of the caller")
		assert.Equal(t, chainCallerTrace, hexOf(server.GetTraceId()), request.name)
	} else {
		assert.Empty(t, server.GetParentSpanId(), request.name+": the server span is the root")
		assert.NotEqual(t, chainCallerTrace, hexOf(server.GetTraceId()), request.name)
	}

	require.NotNil(t, client, request.name+": no client span of the store")
	assert.Equal(t, joinClient, client.GetName(), request.name)

	for _, span := range spans {
		if span == server && joins {
			continue
		}

		if span != server {
			require.Contains(t, byID, string(span.GetParentSpanId()), request.name+": orphan "+span.GetName())
		}
	}

	// the client span is a descendant of the server span
	for at := client; at != server; at = byID[string(at.GetParentSpanId())] {
		require.NotNil(t, at, request.name+": the client span does not lead to the server span")
	}
}

func hexOf(id []byte) string {
	const digits = "0123456789abcdef"

	out := make([]byte, 0, len(id)*2)
	for _, b := range id {
		out = append(out, digits[b>>4], digits[b&0xf])
	}

	return string(out)
}
