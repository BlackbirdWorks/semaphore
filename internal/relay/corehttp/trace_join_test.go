package corehttp_test

import (
	"context"
	"net"
	"net/http"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/api/opentelemetry"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	joinSingleServer = "POST /ofrep/v1/evaluate/flags/{flagKey}"
	joinBulkServer   = "POST /ofrep/v1/evaluate/flags"
	joinClient       = "MULTI SMISMEMBER EXEC"
	joinFlags        = `
one-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: audience, query: 'targetingKey in segment("audience")', variation: on}
  defaultRule: {name: default, variation: off}
two-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: both, query: 'targetingKey in segment("audience") or targetingKey in segment("other")', variation: on}
  defaultRule: {name: default, variation: off}
`
	joinNoCache = "    lru: {enabled: false}\n"
	joinCache   = "    lru: {hold: false}\n"
)

// storeMode is what the store of a join rig does.
type storeMode int

const (
	// storeUp answers.
	storeUp storeMode = iota
	// storeRefused is an address where nothing listens: the store is never connected.
	storeRefused
	// storeStalled accepts and never answers a lookup.
	storeStalled
)

// joinRig is a relay on the real chain with lookup segments on stub stores, and the spans it exports.
type joinRig struct {
	rig    *v2
	sink   *tracetest.InMemoryExporter
	stores []*dialtest.Stub
	tracer *sdktrace.TracerProvider
}

func newJoinRig(t *testing.T, lru string, stores int, mode storeMode) *joinRig {
	t.Helper()

	sink := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	out := &joinRig{sink: sink, tracer: provider}
	conns := ""
	doc := segHeaderYAML + "  - name: audience\n    connection: audiences\n    mode: lookup\n    key: aud\n" + lru

	for i := range stores {
		stub := dialtest.StartStub(t, nil, nil)
		stub.PutSet("aud", "alice")
		out.stores = append(out.stores, stub)

		address := stub.Address()

		switch mode {
		case storeRefused:
			closed, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
			require.NoError(t, err)

			address = closed.Addr().String()

			require.NoError(t, closed.Close())
		case storeStalled:
			stub.Before("SMISMEMBER", func() { <-t.Context().Done() })
		case storeUp:
		}

		name := "audiences"
		if i > 0 {
			name = "others"
			doc += "  - name: other\n    connection: others\n    mode: lookup\n    key: aud\n" + lru
		}

		conns += "  " + name + ": {type: valkey, addresses: [\"" + address +
			"\"], forceSingleClient: true, lookupTimeout: 300ms, timeouts: {connect: 500ms}}\n"
	}

	rig := newV2With(t, &v2Options{tracer: provider, connections: conns, extra: resolverSection, cold: true})
	rig.flags[dynFlagsObject] = []byte(joinFlags)
	rig.segments = map[string][]byte{segObjectName: []byte(doc)}
	rig.sets = valkeyRigSets()

	rig.publish(t)
	rig.poll(t)

	out.rig = rig

	return out
}

// request sends one evaluation and returns the spans it made: the server span's trace and every span exported since the
// sink was last reset.
func (j *joinRig) request(t *testing.T, bulk bool, flag, key string) {
	t.Helper()

	if bulk {
		code, _, body := bulkPost(t, j.rig, tenantKey, `{"context":{"targetingKey":"`+key+
			`","semaphore":{"flagList":["`+flag+`"]}}}`, "")
		require.Equal(t, http.StatusOK, code, body)

		return
	}

	code, body := ofrepValue(t, j.rig, flag, key)
	require.Equal(t, http.StatusOK, code, string(body))
}

// shape is what the test compares: a span of the request as "name > parent name" and its kind.
type shape struct {
	name, parent, kind string
}

// requestShape splits the exported spans into the ones of the trace of the server span (the shape of them, sorted)
// and the others, and returns the attributes of the lookups span.
func requestShape(t *testing.T, spans tracetest.SpanStubs, serverName, evaluation string) (
	[]shape, map[string]attribute.Value, []tracetest.SpanStub,
) {
	t.Helper()

	var server tracetest.SpanStub

	for i := range spans {
		if spans[i].Name == serverName && spans[i].SpanKind == trace.SpanKindServer {
			server = spans[i]
		}
	}

	require.NotEmpty(t, server.Name, "the server span is exported")

	names := map[trace.SpanID]string{}
	for i := range spans {
		names[spans[i].SpanContext.SpanID()] = spans[i].Name
	}

	var (
		got        []shape
		background []tracetest.SpanStub
	)

	attrs := map[string]attribute.Value{}

	for i := range spans {
		if spans[i].SpanContext.TraceID() != server.SpanContext.TraceID() {
			background = append(background, spans[i])

			continue
		}

		got = append(got, shape{spans[i].Name, names[spans[i].Parent.SpanID()], spans[i].SpanKind.String()})

		if spans[i].Name == "segmentLookups" || spans[i].Name == evaluation {
			for _, kv := range spans[i].Attributes {
				attrs[string(kv.Key)] = kv.Value
			}
		}
	}

	sort.Slice(got, func(a, b int) bool {
		return got[a].name+got[a].parent < got[b].name+got[b].parent
	})

	return got, attrs, background
}

// A request is one trace: the server span, the evaluation below it, the lookups below that, and a client span for each
// round trip to a store below the lookups; the lookups span says whether the store was asked.
func TestRequestTraceIsOneTraceFromServerToStore(t *testing.T) {
	t.Parallel()

	type attrs = map[string]any

	tests := []struct {
		name       string
		lru        string
		flag       string
		stores     int
		down       bool
		mode       storeMode
		warm       bool
		wantAttrs  attrs
		wantExtra  []shape
		wantClient *clientSpan
	}{
		{
			name: "cache miss", lru: joinNoCache, flag: "one-flag", stores: 1,
			wantAttrs: attrs{
				"semaphore.segment.lookups": 1, "semaphore.segment.cache_hits": 0, "semaphore.segment.store_lookups": 1,
				"semaphore.segment.coalesced": 0, "semaphore.segment.store_calls": 1, "semaphore.segment.unanswered": 0,
				"semaphore.segment.result": "answered",
			},
			wantExtra: []shape{{joinClient, "segmentLookups", "client"}},
		},
		{
			name: "cache hit", lru: joinCache, flag: "one-flag", stores: 1, warm: true,
			wantAttrs: attrs{
				"semaphore.segment.lookups": 1, "semaphore.segment.cache_hits": 1, "semaphore.segment.store_lookups": 0,
				"semaphore.segment.coalesced": 0, "semaphore.segment.store_calls": 0, "semaphore.segment.unanswered": 0,
				"semaphore.segment.result": "answered",
			},
		},
		{
			name: "two connections", lru: joinNoCache, flag: "two-flag", stores: 2,
			wantAttrs: attrs{
				"semaphore.segment.lookups": 2, "semaphore.segment.cache_hits": 0, "semaphore.segment.store_lookups": 2,
				"semaphore.segment.coalesced": 0, "semaphore.segment.store_calls": 2, "semaphore.segment.unanswered": 0,
				"semaphore.segment.result": "answered",
			},
			wantExtra: []shape{{joinClient, "segmentLookups", "client"}, {joinClient, "segmentLookups", "client"}},
		},
		{
			name: "store down", lru: joinNoCache, flag: "one-flag", stores: 1, down: true, warm: true,
			wantAttrs: attrs{
				"semaphore.segment.lookups": 1, "semaphore.segment.cache_hits": 0, "semaphore.segment.store_lookups": 1,
				"semaphore.segment.coalesced": 0, "semaphore.segment.store_calls": 1, "semaphore.segment.unanswered": 1,
				"semaphore.segment.result": "failed", "semaphore.segment.error_class": "other",
			},
			wantExtra: []shape{{joinClient, "segmentLookups", "client"}},
		},
		{
			name: "store never connected", lru: joinNoCache, flag: "one-flag", stores: 1, mode: storeRefused,
			wantAttrs: attrs{
				"semaphore.segment.lookups": 1, "semaphore.segment.cache_hits": 0, "semaphore.segment.store_lookups": 1,
				"semaphore.segment.coalesced": 0, "semaphore.segment.store_calls": 1, "semaphore.segment.unanswered": 1,
				"semaphore.segment.result": "failed", "semaphore.segment.error_class": "refused",
			},
			wantExtra:  []shape{{"valkey lookup", "segmentLookups", "client"}},
			wantClient: &clientSpan{"valkey lookup", "refused"},
		},
		{
			name: "store stalled", lru: joinNoCache, flag: "one-flag", stores: 1, mode: storeStalled,
			wantAttrs: attrs{
				"semaphore.segment.lookups": 1, "semaphore.segment.cache_hits": 0, "semaphore.segment.store_lookups": 1,
				"semaphore.segment.coalesced": 0, "semaphore.segment.store_calls": 1, "semaphore.segment.unanswered": 1,
				"semaphore.segment.result": "timeout", "semaphore.segment.error_class": "timeout",
			},
			wantExtra:  []shape{{joinClient, "segmentLookups", "client"}},
			wantClient: &clientSpan{joinClient, ""},
		},
	}

	for _, bulk := range []bool{false, true} {
		for _, tt := range tests {
			name, server, evaluation := "single "+tt.name, joinSingleServer, "flagEvaluation"
			if bulk {
				name, server, evaluation = "bulk "+tt.name, joinBulkServer, "AllFlagsState"
			}

			t.Run(name, func(t *testing.T) {
				t.Parallel()

				rig := newJoinRig(t, tt.lru, tt.stores, tt.mode)

				if tt.warm {
					rig.request(t, bulk, tt.flag, "warm")
				}

				if tt.down {
					for _, stub := range rig.stores {
						stub.Answer("")
					}
				}

				rig.sink.Reset()
				rig.request(t, bulk, tt.flag, cmpKey(tt.warm))

				want := []shape{{server, "", "server"}, {evaluation, server, "internal"}, {"segmentLookups", evaluation, "internal"}}
				want = append(want, tt.wantExtra...)

				got, attrs, background := requestShape(t, rig.sink.GetSpans(), server, evaluation)

				sort.Slice(want, func(a, b int) bool { return want[a].name+want[a].parent < want[b].name+want[b].parent })
				assert.Equal(t, want, got)

				gotAttrs := map[string]any{}

				for key, value := range attrs {
					if !strings.HasPrefix(key, "semaphore.segment.") || key == "semaphore.segment.connections" {
						continue
					}

					gotAttrs[key] = value.AsInterface()
				}

				wantAttrs := map[string]any{}

				for key, value := range tt.wantAttrs {
					if number, ok := value.(int); ok {
						value = int64(number)
					}

					wantAttrs[key] = value
				}

				assert.Equal(t, wantAttrs, gotAttrs)

				if tt.wantClient != nil {
					assertErrorClient(t, rig.sink.GetSpans(), tt.wantClient)
				}

				// the work of the relay itself is its own trace, never under the request: a background span is never in the trace of
				// the server span, and a parent it has is in its own trace
				for i := range background {
					if background[i].Parent.IsValid() {
						assert.Equal(t, background[i].SpanContext.TraceID(), background[i].Parent.TraceID(), background[i].Name)
					}
				}

			})
		}
	}
}

func cmpKey(warm bool) string {
	if warm {
		return "warm"
	}

	return "fresh"
}

const joinCallerTrace = "4bf92f3577b34da6a3ce929d0e0ea001"

// A caller's traceparent: from a trusted caller the server span joins the caller's trace; from any other it is the root
// of a new trace that links to the caller's. The evaluation and the store are below the server span either way.
func TestRequestTraceCallerTraceparent(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		trustedCaller bool
	}{
		{name: "trusted caller", trustedCaller: true},
		{name: "untrusted caller"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newJoinRig(t, joinNoCache, 1, storeUp)

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			srv, err := corehttp.New(rig.rig.core, &corehttp.Config{
				Settings: &api.Settings{
					MonitoringPort: opsPort, Telemetry: opentelemetry.Settings{TrustedCaller: tt.trustedCaller},
				},
				Streams: rig.rig.streams, Metrics: metrics, Readiness: rig.rig.ready,
			}, api.WithTracing(rig.tracer, tracing.New(rig.tracer, nil, nil).Propagator))
			require.NoError(t, err)

			url := serve(t, &srv)

			rig.sink.Reset()

			headers := keyHeader(tenantKey)
			headers.Set("Traceparent", "00-"+joinCallerTrace+"-00f067aa0e0e0e0e-01")

			code, _, body := do(t, http.MethodPost, url+pathOFREPOne+"one-flag",
				`{"context":{"targetingKey":"fresh"}}`, headers)
			require.Equal(t, http.StatusOK, code, string(body))

			got, _, _ := requestShape(t, rig.sink.GetSpans(), joinSingleServer, "flagEvaluation")
			assert.Equal(t, []shape{
				{joinClient, "segmentLookups", "client"},
				{joinSingleServer, "", "server"},
				{"flagEvaluation", joinSingleServer, "internal"},
				{"segmentLookups", "flagEvaluation", "internal"},
			}, sortedShapes(got))

			var server tracetest.SpanStub

			for _, span := range rig.sink.GetSpans() {
				if span.SpanKind == trace.SpanKindServer {
					server = span
				}
			}

			if tt.trustedCaller {
				assert.Equal(t, joinCallerTrace, server.SpanContext.TraceID().String())
				assert.Empty(t, server.Links)

				return
			}

			assert.NotEqual(t, joinCallerTrace, server.SpanContext.TraceID().String())
			require.Len(t, server.Links, 1)
			assert.Equal(t, joinCallerTrace, server.Links[0].SpanContext.TraceID().String())
		})
	}
}

func sortedShapes(in []shape) []shape {
	sort.Slice(in, func(a, b int) bool { return in[a].name+in[a].parent < in[b].name+in[b].parent })

	return in
}

// clientSpan is a client span that must have the status Error, and the error class when it is not empty.
type clientSpan struct {
	name, class string
}

func assertErrorClient(t *testing.T, spans tracetest.SpanStubs, want *clientSpan) {
	t.Helper()

	for i := range spans {
		if spans[i].Name != want.name || spans[i].SpanKind != trace.SpanKindClient {
			continue
		}

		assert.Equal(t, codes.Error, spans[i].Status.Code, "the client span failed")

		for _, kv := range spans[i].Attributes {
			if want.class != "" {
				assert.NotContains(t, kv.Value.Emit(), "127.0.0.1", "no address on the span of the relay")
			}

			if want.class != "" && kv.Key == "error.type" {
				assert.Equal(t, want.class, kv.Value.AsString())
			}
		}

		return
	}

	assert.Failf(t, "no client span", "%s", want.name)
}
