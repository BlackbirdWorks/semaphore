package corehttp_test

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	// traceParentID is the span of the caller in every incoming traceparent of these tests.
	traceParentID = "00f067aa0e0e0e0e"
	tracePoll     = 5 * time.Millisecond
)

// tracedCase is one request of the table: run sends it with the traceparent and returns the status that the client saw.
type tracedCase struct {
	run        func(t *testing.T, rig *v2, traceparent string) int
	name       string
	wantName   string
	wantStatus int
	// wantSpanStatus is the status attribute of the span, when it is not the status of the answer.
	wantSpanStatus int
}

// tracedRig is a relay whose flag set has a static segment, with a tracer provider that records in memory.
func tracedRig(t *testing.T) (*v2, *tracetest.SpanRecorder) {
	t.Helper()

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	rig := newV2With(t, &v2Options{tracer: provider, connections: deadConnection(t)})
	rig.flags[segFlagsObject] = []byte(segFlagsYAML)
	rig.segments = map[string][]byte{segObjectName: []byte(segDocOne)}
	rig.sets = []flagspec.FlagSet{{
		Name: setName, Sources: []string{flagsObject, segFlagsObject}, SegmentSources: []string{segObjectName},
		APIKeys: []string{tenantKey},
	}}

	rig.publish(t)
	rig.poll(t)

	return rig, sink
}

// traceParent is a valid traceparent of the trace whose id is made from n.
func traceParent(n int) (string, string) {
	traceID := fmt.Sprintf("4bf92f3577b34da6a3ce929d0e0e%04x", n)

	return traceID, "00-" + traceID + "-" + traceParentID + "-01"
}

// serverSpans are the ended server spans of the requests whose caller was in the trace: the caller is untrusted, so
// the trace of a request is a new one and the caller is a link of its span.
func serverSpans(sink *tracetest.SpanRecorder, callerTrace string) []sdktrace.ReadOnlySpan {
	var out []sdktrace.ReadOnlySpan

	for _, span := range sink.Ended() {
		if span.SpanKind() == trace.SpanKindServer && linksTo(span, callerTrace) {
			out = append(out, span)
		}
	}

	return out
}

func linksTo(span sdktrace.ReadOnlySpan, traceID string) bool {
	return slices.ContainsFunc(span.Links(), func(link sdktrace.Link) bool {
		return link.SpanContext.TraceID().String() == traceID
	})
}

// spanStatus is the status code that the span recorded, whatever the version of the semantic conventions.
func spanStatus(span sdktrace.ReadOnlySpan) int64 {
	for _, kv := range span.Attributes() {
		if kv.Key == "http.response.status_code" || kv.Key == "http.status_code" {
			return kv.Value.AsInt64()
		}
	}

	return 0
}

// clientSpans is the number of client spans of the trace: the calls that the relay made while it served the request.
func clientSpans(sink *tracetest.SpanRecorder, traceID string) int {
	count := 0

	for _, span := range sink.Ended() {
		if span.SpanKind() == trace.SpanKindClient && span.SpanContext().TraceID().String() == traceID {
			count++
		}
	}

	return count
}

func plain(path, body string, headers http.Header) func(t *testing.T, rig *v2, traceparent string) int {
	return func(t *testing.T, rig *v2, traceparent string) int {
		t.Helper()

		headers = headers.Clone()
		headers.Set("Traceparent", traceparent)

		code, _, _ := do(t, http.MethodPost, rig.url+path, body, headers)

		return code
	}
}

// notModified asks for the bulk evaluation twice, the second time with the ETag of the first: the answer is a 304.
func notModified(t *testing.T, rig *v2, traceparent string) int {
	t.Helper()

	body := plainBody
	_, first, _ := do(t, http.MethodPost, rig.url+pathOFREPBulk, body, keyHeader(tenantKey))
	require.NotEmpty(t, first.Get("ETag"))

	headers := keyHeader(tenantKey)
	headers.Set("If-None-Match", first.Get("ETag"))
	headers.Set("Traceparent", traceparent)

	code, _, _ := do(t, http.MethodPost, rig.url+pathOFREPBulk, body, headers)

	return code
}

// sse opens the change stream, reads its first line and closes the connection: the span ends with the connection.
func sse(t *testing.T, rig *v2, traceparent string) int {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), waitBound)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		rig.url+"/stream/v1/sse/flag/change?apiKey="+tenantKey, http.NoBody)
	require.NoError(t, err)

	req.Header.Set("Traceparent", traceparent)

	resp, err := testclient.New(t).Do(req)
	require.NoError(t, err)

	require.True(t, bufio.NewScanner(resp.Body).Scan(), "the stream did not open")
	cancel()
	require.NoError(t, resp.Body.Close())

	return resp.StatusCode
}

// webSocket upgrades the connection (a real handshake), then closes it: the span ends with the connection.
func webSocket(t *testing.T, rig *v2, traceparent string) int {
	t.Helper()

	target := "ws" + strings.TrimPrefix(rig.url, "http") + "/stream/v1/ws/flag/change?apiKey=" + tenantKey
	header := http.Header{"Traceparent": {traceparent}}

	conn, resp, err := (&websocket.Dialer{}).DialContext(t.Context(), target, header)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.NoError(t, conn.Close())

	return resp.StatusCode
}

// Every request that the relay answers has one server span, whatever its answer: the span is a new trace that links
// the incoming traceparent (the caller is untrusted), its name is the route pattern (never a flag key), and its status
// is the status of the answer. A request that the relay answers from its own memory (a 304, a static segment) is
// traced like any other, and calls no store.
func TestTracing_EveryRequestHasOneServerSpan(t *testing.T) {
	t.Parallel()

	rig, sink := tracedRig(t)

	const (
		bulk    = "POST " + pathOFREPBulk
		one     = "POST " + pathOFREPOne + "{flagKey}"
		oneBody = plainBody
	)

	tests := []tracedCase{
		{
			name: "OFREP bulk 200", wantName: bulk, wantStatus: http.StatusOK,
			run: plain(pathOFREPBulk, oneBody, keyHeader(tenantKey)),
		},
		{name: "OFREP bulk 304", wantName: bulk, wantStatus: http.StatusNotModified, run: notModified},
		{
			name: "OFREP single 200", wantName: one, wantStatus: http.StatusOK,
			run: plain(pathOFREPOne+"bool-flag", oneBody, keyHeader(tenantKey)),
		},
		{
			name: "401 bad key", wantName: one, wantStatus: http.StatusUnauthorized,
			run: plain(pathOFREPOne+"bool-flag", oneBody, keyHeader("wrong-key")),
		},
		{
			name: "400 bad body", wantName: one, wantStatus: http.StatusBadRequest,
			run: plain(pathOFREPOne+"bool-flag", `{`, keyHeader(tenantKey)),
		},
		{
			name: "404 unknown flag", wantName: one, wantStatus: http.StatusNotFound,
			run: plain(pathOFREPOne+"no-such-flag", oneBody, keyHeader(tenantKey)),
		},
		{
			name: "allflags 200", wantName: "POST " + pathAllFlags, wantStatus: http.StatusOK,
			run: plain(pathAllFlags, allFlagsBody, keyHeader(tenantKey)),
		},
		{
			name: "legacy eval 200", wantName: "POST /v1/feature/{flagKey}/eval", wantStatus: http.StatusOK,
			run: plain(fmt.Sprintf(pathEval, "bool-flag"),
				`{"evaluationContext":{"key":"u"},"defaultValue":false}`, keyHeader(tenantKey)),
		},
		{
			name: "collector 200", wantName: "POST " + pathCollector, wantStatus: http.StatusOK,
			run: plain(pathCollector, `{"events":[]}`, keyHeader(tenantKey)),
		},
		{
			name: "static segment from memory", wantName: one, wantStatus: http.StatusOK,
			run: plain(pathOFREPOne+"beta-flag", `{"context":{"targetingKey":"alice"}}`,
				keyHeader(tenantKey)),
		},
		{
			name: "SSE connection", wantName: "GET /stream/v1/sse/flag/change", wantStatus: http.StatusOK, run: sse,
		},
		{
			// the handshake answer (101) is written on the hijacked connection, which the library never sees: it
			// records the 200 of a handler that wrote nothing. The client sees 101.
			name: "WebSocket upgrade", wantName: "GET /stream/v1/ws/flag/change",
			wantStatus: http.StatusSwitchingProtocols, wantSpanStatus: http.StatusOK, run: webSocket,
		},
	}

	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			traceID, header := traceParent(i + 1)
			gotClient := tt.run(t, rig, header)
			assert.Equal(t, tt.wantStatus, gotClient, "the status that the client saw")

			require.Eventually(t, func() bool { return len(serverSpans(sink, traceID)) > 0 }, waitBound, tracePoll,
				"the request has a server span")

			spans := serverSpans(sink, traceID)
			require.Len(t, spans, 1, "exactly one server span")

			span := spans[0]
			assert.Equal(t, tt.wantName, span.Name())
			assert.False(t, span.Parent().IsValid(), "the caller is untrusted: a new trace, not a child of its span")
			assert.NotEqual(t, traceID, span.SpanContext().TraceID().String())
			require.Len(t, span.Links(), 1)
			assert.Equal(t, traceParentID, span.Links()[0].SpanContext.SpanID().String(), "a link to the incoming span")

			wantSpan := tt.wantSpanStatus
			if wantSpan == 0 {
				wantSpan = tt.wantStatus
			}

			assert.EqualValues(t, wantSpan, spanStatus(span))

			for _, kv := range span.Attributes() {
				assert.NotContains(t, kv.Value.String(), tenantKey, "attribute %s", kv.Key)
			}

			if tt.name == "static segment from memory" {
				assert.Zero(t, clientSpans(sink, span.SpanContext().TraceID().String()), "no call to a store")
			}
		})
	}
}

// A request without a traceparent starts its own trace: its server span is a root.
func TestTracing_RequestWithoutTraceparentIsARoot(t *testing.T) {
	t.Parallel()

	rig, sink := tracedRig(t)

	body := plainBody
	code, _, _ := do(t, http.MethodPost, rig.url+pathOFREPBulk, body, keyHeader(tenantKey))
	require.Equal(t, http.StatusOK, code)

	var root sdktrace.ReadOnlySpan

	require.Eventually(t, func() bool {
		for _, span := range sink.Ended() {
			if span.SpanKind() == trace.SpanKindServer {
				root = span

				return true
			}
		}

		return false
	}, waitBound, tracePoll)

	assert.False(t, root.Parent().IsValid(), "a root span")
	assert.Equal(t, "POST "+pathOFREPBulk, root.Name())
	assert.EqualValues(t, http.StatusOK, spanStatus(root))
}
