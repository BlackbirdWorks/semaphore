package corehttp_test

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	identityRequestID = "req-identity-1"
	identityTraceID   = "4bf92f3577b34da6a3ce929d0e0e4736"
	identityKeyName   = "X-API-Key"
	identityWrongKey  = "wrong-key-0000"
	pathSingleBool    = "/ofrep/v1/evaluate/flags/bool-flag"
)

// identityRequest is one request of the identity run.
type identityRequest struct {
	headers map[string]string
	name    string
	method  string
	path    string
	body    string
}

func identityRequests(tag string) []identityRequest {
	key := map[string]string{identityKeyName: tenantKey}
	withTag := map[string]string{identityKeyName: tenantKey, "If-None-Match": tag}

	return []identityRequest{
		{name: "single evaluation", method: http.MethodPost, path: pathSingleBool, body: plainBody, headers: key},
		{name: "bulk 200", method: http.MethodPost, path: pathOFREPBulk, body: plainBody, headers: key},
		{name: "bulk 304", method: http.MethodPost, path: pathOFREPBulk, body: plainBody, headers: withTag},
		{name: "wrong key", method: http.MethodPost, path: pathSingleBool, body: plainBody,
			headers: map[string]string{identityKeyName: identityWrongKey}},
		{name: "missing key", method: http.MethodPost, path: pathSingleBool, body: plainBody},
		{name: "bad body", method: http.MethodPost, path: pathSingleBool, body: "{", headers: key},
		{name: "unknown flag", method: http.MethodPost, path: "/ofrep/v1/evaluate/flags/nope", body: plainBody,
			headers: key},
		{name: "unknown route", method: http.MethodGet, path: "/no/such/route", headers: key},
		{name: "wrong method", method: http.MethodDelete, path: pathSingleBool, headers: key},
		{name: "eval route", method: http.MethodPost, path: "/v1/feature/bool-flag/eval", body: hotEvalBody,
			headers: key},
	}
}

// identityRender prints what a request logged and traced, with the fields that vary from run to run (the latency,
// the id of a span) replaced.
func identityRender(logs []slogutil.Entry, spans []sdktrace.ReadOnlySpan) string {
	var out strings.Builder

	for _, entry := range logs {
		fmt.Fprintf(&out, "log %s %q", entry.Level, entry.Message)

		for _, attr := range entry.Attrs {
			identityAttr(&out, "", attr)
		}

		out.WriteString("\n")
	}

	names := map[string]string{}
	for _, span := range spans {
		names[span.SpanContext().SpanID().String()] = span.Name()
	}

	for _, span := range spans {
		parent := "-"
		if id := span.Parent().SpanID().String(); names[id] != "" {
			parent = names[id]
		} else if span.Parent().IsValid() {
			parent = "remote"
		}

		fmt.Fprintf(&out, "span %q kind=%s parent=%s trace=%t", span.Name(), span.SpanKind(), parent,
			span.SpanContext().TraceID().String() == identityTraceID)

		for _, attr := range span.Attributes() {
			if volatile(string(attr.Key)) {
				fmt.Fprintf(&out, " %s=<volatile>", attr.Key)

				continue
			}

			fmt.Fprintf(&out, " %s=%v", attr.Key, attr.Value.String())
		}

		out.WriteString("\n")
	}

	return out.String()
}

func volatile(key string) bool {
	switch key {
	case "latency", "span_id", "network.peer.port", "client.port", "http.server.request.duration":
		return true
	default:
		return false
	}
}

func identityAttr(out *strings.Builder, prefix string, attr slog.Attr) {
	value := attr.Value.Resolve()
	if value.Kind() == slog.KindGroup {
		for _, member := range value.Group() {
			identityAttr(out, prefix+attr.Key+".", member)
		}

		return
	}

	if volatile(attr.Key) {
		fmt.Fprintf(out, " %s%s=<volatile>", prefix, attr.Key)

		return
	}

	if err, ok := value.Any().(error); ok {
		fmt.Fprintf(out, " %s%s=error(%s)", prefix, attr.Key, err.Error())

		return
	}

	fmt.Fprintf(out, " %s%s=%v", prefix, attr.Key, value.Any())
}

// TestRequestIdentity pins what every kind of request logs and traces: the records (message, level, attributes in
// order) and the spans (name, kind, parent, attributes). The fixture was recorded before the request logger became
// lazy, and the change must leave it untouched.
func TestRequestIdentity(t *testing.T) {
	t.Parallel()

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	rig := newV2With(t, &v2Options{tracer: provider})
	logger, logs := slogutil.NewObserver(slog.LevelDebug)

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	srv, err := corehttp.New(rig.core, &corehttp.Config{
		Settings: &api.Settings{MonitoringPort: opsPort}, Streams: rig.streams, Metrics: metrics,
		Readiness: rig.ready, Logger: logger,
	}, api.WithTracing(provider, tracing.New(provider, nil, nil).Propagator))
	require.NoError(t, err)

	handler := srv.Handler()
	send := func(req *identityRequest) *httptest.ResponseRecorder {
		r := httptest.NewRequestWithContext(t.Context(), req.method, req.path, strings.NewReader(req.body))
		r.Header.Set("X-Request-ID", identityRequestID)
		r.Header.Set("Traceparent", "00-"+identityTraceID+"-00f067aa0e0e0e0e-01")
		r.Header.Set("User-Agent", "identity-test")
		r.Header.Set("Content-Type", "application/json")

		for name, value := range req.headers {
			r.Header.Set(name, value)
		}

		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, r)

		return rec
	}

	first := send(&identityRequest{method: http.MethodPost, path: pathOFREPBulk, body: plainBody,
		headers: map[string]string{identityKeyName: tenantKey}})
	tag := first.Header().Get("ETag")
	require.NotEmpty(t, tag)

	var got strings.Builder

	for _, req := range identityRequests(tag) {
		before, spansBefore := len(logs.All()), len(sink.Ended())
		rec := send(&req)

		fmt.Fprintf(&got, "== %s: %d\n", req.name, rec.Code)
		got.WriteString(identityRender(logs.All()[before:], sink.Ended()[spansBefore:]))
	}

	fixture.Assert(t, fixturesFS, "request_identity.txt", got.String())
}
