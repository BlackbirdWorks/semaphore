package corehttp_test

import (
	"context"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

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
	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers"
)

const (
	spanFlagEvaluation = "flagEvaluation"
	spanAllFlagsState  = "AllFlagsState"
	spanLookups        = "segmentLookups"
	flagOne            = "one-flag"
	kindClient         = "client"
	kindInternal       = "internal"
	resultAnswered     = "answered"
	joinSingleServer   = "POST /ofrep/v1/evaluate/flags/{flagKey}"
	joinBulkServer     = "POST /ofrep/v1/evaluate/flags"
	joinClient         = "MULTI SMISMEMBER EXEC"
	joinFlags          = `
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
	// release ends the wait of a stalled store.
	release chan struct{}
	rig     *v2
	sink    *tracetest.InMemoryExporter
	tracer  *sdktrace.TracerProvider
	stores  []*dialtest.Stub
}

func newJoinRig(t *testing.T, lru string, stores int, mode storeMode) *joinRig {
	t.Helper()

	return newJoinRigTuned(t, lru, stores, mode, nil)
}

// newJoinRigTuned is [newJoinRig] with a change to the options of the rig, for a test that brings its own tracing.
func newJoinRigTuned(t *testing.T, lru string, stores int, mode storeMode, tune func(*v2Options)) *joinRig {
	t.Helper()

	sink := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	out := &joinRig{sink: sink, tracer: provider, release: make(chan struct{})}

	// a row that expects an answer gives the store far more time than a loaded runner can take; only the stalled store
	// is held by the test (the release channel), and its lookup ends at a short deadline
	lookupBound := "30s"
	if mode == storeStalled {
		lookupBound = "300ms"
	}

	doc := segHeaderYAML + "  - name: audience\n    connection: audiences\n    mode: lookup\n    key: aud\n" + lru

	var docParts []string

	connParts := make([]string, 0, stores)

	for i := range stores {
		stub := dialtest.StartStub(t, nil, nil)
		stub.PutSet("aud", "alice")
		out.stores = append(out.stores, stub)

		address := stub.Address()

		switch mode {
		case storeRefused:
			address = testhelpers.RefusedAddr(t)
		case storeStalled:
			stub.Before("SMISMEMBER", func() {
				select {
				case <-out.release:
				case <-t.Context().Done():
				}
			})
		case storeUp:
		}

		name := staleConnectionName
		if i > 0 {
			name = "others"

			docParts = append(docParts, "  - name: other\n    connection: others\n    mode: lookup\n    key: aud\n"+lru)
		}

		connParts = append(connParts, "  "+name+": {type: valkey, addresses: [\""+address+
			"\"], forceSingleClient: true, lookupTimeout: "+lookupBound+", timeouts: {connect: 10s}}\n")
	}

	conns := strings.Join(connParts, "")
	doc += strings.Join(docParts, "")

	opts := &v2Options{tracer: provider, connections: conns, extra: resolverSection, cold: true}
	if tune != nil {
		tune(opts)
	}

	rig := newV2With(t, opts)
	rig.flags[dynFlagsObject] = []byte(joinFlags)
	rig.segments = map[string][]byte{segObjectName: []byte(doc)}
	rig.sets = valkeyRigSets()

	rig.publish(t)
	rig.poll(t)

	out.rig = rig

	// a stalled store connects and stalls only the lookup: a request that finds it still dialing is not answered and makes
	// no client span
	if mode == storeUp || mode == storeStalled {
		awaitStoresConnected(t, rig, stores)
	}

	return out
}

// awaitStoresConnected waits until every store of the rig is connected, as /info tells: a request that finds a store
// still dialing is not answered, so it primes no cache and counts no store call.
func awaitStoresConnected(t *testing.T, rig *v2, stores int) {
	t.Helper()

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		info, code, err := tryInfo(t.Context(), rig)
		if !assert.NoError(collect, err) || !assert.Equal(collect, http.StatusOK, code) ||
			!assert.NotNil(collect, info) || !assert.Len(collect, info.SegmentStores, stores) {
			return
		}

		for i := range info.SegmentStores {
			assert.Equal(collect, storeConnected, info.SegmentStores[i].State)
		}
	}, waitBound, time.Millisecond)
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

		// a redial of the library is in this trace only when the call itself found the connection broken, and in its own
		// trace when the library redialled first: which one is up to the scheduler, so it is not part of the shape
		if spans[i].Name == "valkey.dial" {
			continue
		}

		got = append(got, shape{spans[i].Name, names[spans[i].Parent.SpanID()], spans[i].SpanKind.String()})

		if spans[i].Name == spanLookups || spans[i].Name == evaluation {
			for _, attr := range spans[i].Attributes {
				attrs[string(attr.Key)] = attr.Value
			}
		}
	}

	slices.SortFunc(got, func(a, b shape) int { return strings.Compare(a.name+a.parent, b.name+b.parent) })

	return got, attrs, background
}

// A request is one trace: the server span, the evaluation below it, the lookups below that, and a client span for each
// round trip to a store below the lookups; the lookups span says whether the store was asked.
func TestRequestTraceIsOneTraceFromServerToStore(t *testing.T) {
	t.Parallel()

	tests := []joinRow{
		{
			name: "cache miss", lru: joinNoCache, flag: flagOne, stores: 1,
			wantAttrs: attrs{
				segAttr("lookups"): 1, segAttr("cache_hits"): 0, segAttr("store_lookups"): 1,
				segAttr("coalesced"): 0, segAttr("store_calls"): 1, segAttr("unanswered"): 0,
				segAttr("result"): resultAnswered,
			},
			wantExtra: []shape{{joinClient, spanLookups, kindClient}},
		},
		{
			name: "cache hit", lru: joinCache, flag: flagOne, stores: 1, warm: true,
			wantAttrs: attrs{
				segAttr("lookups"): 1, segAttr("cache_hits"): 1, segAttr("store_lookups"): 0,
				segAttr("coalesced"): 0, segAttr("store_calls"): 0, segAttr("unanswered"): 0,
				segAttr("result"): resultAnswered,
			},
		},
		{
			name: "two connections", lru: joinNoCache, flag: "two-flag", stores: 2,
			wantAttrs: attrs{
				segAttr("lookups"): 2, segAttr("cache_hits"): 0, segAttr("store_lookups"): 2,
				segAttr("coalesced"): 0, segAttr("store_calls"): 2, segAttr("unanswered"): 0,
				segAttr("result"): resultAnswered,
			},
			wantExtra: []shape{{joinClient, spanLookups, kindClient}, {joinClient, spanLookups, kindClient}},
		},
		{
			name: "store down", lru: joinNoCache, flag: flagOne, stores: 1, down: true, warm: true,
			wantAttrs: attrs{
				segAttr("lookups"): 1, segAttr("cache_hits"): 0, segAttr("store_lookups"): 1,
				segAttr("coalesced"): 0, segAttr("store_calls"): 1, segAttr("unanswered"): 1,
				segAttr("result"): "failed", segAttr("error_class"): string(connectcheck.ClassOther),
			},
			wantExtra: []shape{{joinClient, spanLookups, kindClient}},
		},
		{
			name: "store never connected", lru: joinNoCache, flag: flagOne, stores: 1, mode: storeRefused,
			wantAttrs: attrs{
				segAttr("lookups"): 1, segAttr("cache_hits"): 0, segAttr("store_lookups"): 1,
				segAttr("coalesced"): 0, segAttr("store_calls"): 1, segAttr("unanswered"): 1,
				segAttr("result"): "failed", segAttr("error_class"): string(connectcheck.ClassRefused),
			},
			wantExtra:  []shape{{"valkey lookup", spanLookups, kindClient}},
			wantClient: &clientSpan{"valkey lookup", string(connectcheck.ClassRefused)},
		},
		{
			name: "store stalled", lru: joinNoCache, flag: flagOne, stores: 1, mode: storeStalled,
			wantAttrs: attrs{
				segAttr("lookups"): 1, segAttr("cache_hits"): 0, segAttr("store_lookups"): 1,
				segAttr("coalesced"): 0, segAttr("store_calls"): 1, segAttr("unanswered"): 1,
				segAttr("result"): "timeout", segAttr("error_class"): string(connectcheck.ClassTimeout),
			},
			wantExtra:  []shape{{joinClient, spanLookups, kindClient}},
			wantClient: &clientSpan{joinClient, ""},
		},
	}

	for _, bulk := range []bool{false, true} {
		for _, tt := range tests {
			name := "single " + tt.name
			if bulk {
				name = "bulk " + tt.name
			}

			t.Run(name, func(t *testing.T) {
				t.Parallel()

				tt.run(t, bulk)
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
				Streams: rig.rig.streams, Metrics: metrics, Readiness: rig.rig.ready,
			}, api.WithTracing(rig.tracer, tracing.New(rig.tracer, nil, nil).Propagator))
			require.NoError(t, err)

			url := serve(t, &srv)

			rig.sink.Reset()

			headers := keyHeader(tenantKey)
			headers.Set("Traceparent", "00-"+joinCallerTrace+"-00f067aa0e0e0e0e-01")

			code, _, body := do(t, http.MethodPost, url+pathOFREPOne+flagOne,
				`{"context":{"targetingKey":"fresh"}}`, headers)
			require.Equal(t, http.StatusOK, code, string(body))

			got, _, _ := requestShape(t, rig.sink.GetSpans(), joinSingleServer, spanFlagEvaluation)
			assert.Equal(t, []shape{
				{joinClient, spanLookups, kindClient},
				{joinSingleServer, "", "server"},
				{spanFlagEvaluation, joinSingleServer, kindInternal},
				{spanLookups, spanFlagEvaluation, kindInternal},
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
	slices.SortFunc(in, func(a, b shape) int { return strings.Compare(a.name+a.parent, b.name+b.parent) })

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

		for _, attr := range spans[i].Attributes {
			if want.class != "" {
				assert.NotContains(t, attr.Value.String(), "127.0.0.1", "no address on the span of the relay")
			}

			if want.class != "" && attr.Key == "error.type" {
				assert.Equal(t, want.class, attr.Value.AsString())
			}
		}

		return
	}

	assert.Failf(t, "no client span", "%s", want.name)
}

// attrs are the attributes of the lookups span that a row expects.
type attrs = map[string]any

// joinRow is one row of the table of the trace of a request: what the store does, and the spans and the attributes that
// follow.
type joinRow struct {
	wantAttrs  attrs
	wantClient *clientSpan
	name       string
	lru        string
	flag       string
	wantExtra  []shape
	stores     int
	mode       storeMode
	down       bool
	warm       bool
}

// run sends a request to a rig built for the row and checks the spans of its trace.
func (tt *joinRow) run(t *testing.T, bulk bool) {
	t.Helper()

	server, evaluation := joinSingleServer, spanFlagEvaluation
	if bulk {
		server, evaluation = joinBulkServer, spanAllFlagsState
	}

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

	if tt.mode == storeStalled {
		rig.releaseAndWait(t)
	}

	want := make([]shape, 0, 3+len(tt.wantExtra))
	want = append(want,
		shape{server, "", "server"},
		shape{evaluation, server, kindInternal},
		shape{spanLookups, evaluation, kindInternal},
	)
	want = append(want, tt.wantExtra...)

	got, attrs, background := requestShape(t, rig.sink.GetSpans(), server, evaluation)

	slices.SortFunc(want, func(a, b shape) int { return strings.Compare(a.name+a.parent, b.name+b.parent) })
	assert.Equal(t, want, got)

	gotAttrs, wantAttrs := segmentAttributes(attrs), expectedSegmentAttributes(tt.wantAttrs)

	assert.Equal(t, wantAttrs, gotAttrs)

	if tt.wantClient != nil {
		assertErrorClient(t, rig.sink.GetSpans(), tt.wantClient)
	}

	// the work of the relay itself is its own trace, never under the request: a background span is never in the trace of
	// the server span, and a parent it has is in its own trace
	for i := range background {
		if background[i].Parent.IsValid() {
			assert.Equal(
				t,
				background[i].SpanContext.TraceID(),
				background[i].Parent.TraceID(),
				background[i].Name,
			)
		}
	}
}

// segAttr is the name of an attribute of the lookups span.
func segAttr(name string) string { return "semaphore.segment." + name }

// releaseAndWait waits for the client span of the call and then ends the stall of the store. The span is exported when
// the call ends: by its own deadline, after the request was answered. The stall must outlast that deadline: a store
// that answers first (the release came before the client noticed its deadline) gives a span without an error.
func (j *joinRig) releaseAndWait(t *testing.T) {
	t.Helper()

	defer close(j.release)

	require.Eventually(t, func() bool {
		spans := j.sink.GetSpans()
		for i := range spans {
			if spans[i].Name == joinClient {
				return true
			}
		}

		return false
	}, waitBound, 10*time.Millisecond)
}

// segmentAttributes are the semaphore.segment.* attributes of the lookups span, but the connections.
func segmentAttributes(attrs map[string]attribute.Value) map[string]any {
	got := map[string]any{}

	for key, value := range attrs {
		if !strings.HasPrefix(key, "semaphore.segment.") || key == segAttr("connections") {
			continue
		}

		got[key] = value.AsInterface()
	}

	return got
}

// expectedSegmentAttributes are the wanted attributes with the numbers as the SDK keeps them (int64).
func expectedSegmentAttributes(want map[string]any) map[string]any {
	out := map[string]any{}

	for key, value := range want {
		if number, ok := value.(int); ok {
			value = int64(number)
		}

		out[key] = value
	}

	return out
}
