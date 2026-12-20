package corehttp_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/api/opentelemetry"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	identityRequestID = "req-identity-1"
	identityTraceID   = "4bf92f3577b34da6a3ce929d0e0e4736"
	identityKeyName   = "X-Api-Key"
	identityWrongKey  = "wrong-key-0000"
	pathSingleBool    = "/ofrep/v1/evaluate/flags/bool-flag"
)

// identityRequest is one request of the identity run.
type identityRequest struct {
	// headers are sent with the request.
	headers map[string]string
	name    string
	method  string
	path    string
	body    string
	// mode is what the source does while the request runs.
	mode identityMode
	// ops sends the request to the ops listener.
	ops bool
}

// identityMode is the failure that the source of the identity run makes on purpose.
type identityMode int

const (
	// modePanic makes the collection of an event panic.
	modePanic identityMode = iota + 1
	// modeRefreshError makes a refresh of the sources fail.
	modeRefreshError
)

// errIdentityRefresh is the error of a refresh in modeRefreshError.
var errIdentityRefresh = errors.New("the store is down")

// identitySource is the source of the core with the failures of the identity run: it is used from the test goroutine
// only (the requests are served on it), so the mode needs no lock.
type identitySource struct {
	corehttp.Source

	mode identityMode
}

func (s *identitySource) CollectClient(event events.Event) bool { return s.Collect(event) }

func (s *identitySource) Collect(event events.Event) bool {
	if s.mode == modePanic {
		panic("collect: boom")
	}

	return s.Source.Collect(event)
}

func (s *identitySource) Refresh(ctx context.Context) (relaycore.RefreshResult, error) {
	if s.mode == modeRefreshError {
		return relaycore.RefreshResult{}, errIdentityRefresh
	}

	result, err := s.Source.Refresh(ctx)
	if err != nil {
		return result, fmt.Errorf("refresh: %w", err)
	}

	return result, nil
}

const collectedEvent = `{"events":[{"kind":"feature","contextKind":"user","userKey":"u","creationDate":1680246000,` +
	`"key":"bool-flag","variation":"enabled","value":true,"default":false,"version":"1","source":"SERVER"}]}`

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
		{name: "collector", method: http.MethodPost, path: pathCollector, body: collectedEvent, headers: key},
		{name: "collector panic", method: http.MethodPost, path: pathCollector, body: collectedEvent, headers: key,
			mode: modePanic},
		{name: "ops health", method: http.MethodGet, path: "/health", ops: true},
		{name: "ops admin refresh fails", method: http.MethodPost, path: pathRefresh, ops: true,
			headers: map[string]string{identityKeyName: adminKey}, mode: modeRefreshError},
		{name: "ops admin wrong key", method: http.MethodPost, path: pathRefresh, ops: true,
			headers: map[string]string{identityKeyName: identityWrongKey}},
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

		_, _ = out.WriteString("\n")
	}

	names := map[string]string{}
	for _, span := range spans {
		names[span.SpanContext().SpanID().String()] = span.Name()
	}

	for _, span := range spans {
		identitySpan(&out, span, names)
	}

	return out.String()
}

// identitySpan prints a span: its name, kind, parent, attributes, status and events.
func identitySpan(out *strings.Builder, span sdktrace.ReadOnlySpan, names map[string]string) {
	parent := "-"
	if id := span.Parent().SpanID().String(); names[id] != "" {
		parent = names[id]
	} else if span.Parent().IsValid() {
		parent = "remote"
	}

	fmt.Fprintf(out, "span %q kind=%s parent=%s trace=%t", span.Name(), span.SpanKind(), parent,
		span.SpanContext().TraceID().String() == identityTraceID)

	identityKeyValues(out, span.Attributes(), "%v")
	fmt.Fprintf(out, " status=%s(%s)", span.Status().Code, span.Status().Description)

	for _, event := range span.Events() {
		fmt.Fprintf(out, " event=%s", event.Name)
		identityKeyValues(out, event.Attributes, "%.80s")
	}

	_, _ = out.WriteString("\n")
}

// identityKeyValues prints the attributes of a span or of an event, the volatile ones replaced.
func identityKeyValues(out *strings.Builder, attrs []attribute.KeyValue, format string) {
	for _, attr := range attrs {
		if volatile(string(attr.Key)) {
			fmt.Fprintf(out, " %s=<volatile>", attr.Key)

			continue
		}

		fmt.Fprintf(out, " %s="+format, attr.Key, attr.Value.String())
	}
}

// volatile keys hold values that differ in every run. The trace id is one: the trace of a request is new (the caller is
// untrusted), and the span lines say it is not the one of the caller.
func volatile(key string) bool {
	switch key {
	case "latency",
		"span_id",
		"trace_id",
		"stack",
		"server.port",
		"connection",
		"exception.stacktrace",
		"network.peer.port",
		"client.port",
		"http.server.request.duration":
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

	source := &identitySource{Source: rig.core}

	srv, err := corehttp.New(source, &corehttp.Config{
		Settings: &api.Settings{
			MonitoringPort:           opsPort,
			Debug:                    true,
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
			Telemetry:                opentelemetry.Settings{},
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
			Swagger:                  false,
			Pprof:                    false,
			ExposeLegacyMetrics:      false,
			DisableVersionHeader:     false,
			DisableSemaphoreMetadata: false,
		}, Streams: rig.streams, Metrics: metrics,
		Readiness: rig.ready, Logger: logger,
	}, api.WithTracing(provider, tracing.New(provider, nil, nil).Propagator))
	require.NoError(t, err)

	send := func(req *identityRequest) *httptest.ResponseRecorder {
		handler := srv.Handler()
		if req.ops {
			handler = srv.OpsHandler()
		}

		source.mode = req.mode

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
		_, _ = got.WriteString(identityRender(logs.All()[before:], sink.Ended()[spansBefore:]))
	}

	fixture.Assert(t, fixturesFS, "request_identity.txt", got.String())
}

// TestChain_KeepsThePatternOnTheRequest checks that the route the router chose is on the request that the caller of
// the chain handed in, once the chain returned: the middleware that copies the request gives the pattern back, so a
// wrapper around the whole chain (a metrics or tracing layer of the host) can name the route.
func TestChain_KeepsThePatternOnTheRequest(t *testing.T) {
	t.Parallel()

	rig := newV2(t)
	handler, _ := rig.chain(t)

	tests := []struct {
		name        string
		method      string
		path        string
		wantPattern string
	}{
		{name: "an evaluation", method: http.MethodPost, path: pathSingleBool,
			wantPattern: "POST /ofrep/v1/evaluate/flags/{flagKey}"},
		{name: "the bulk evaluation", method: http.MethodPost, path: pathOFREPBulk,
			wantPattern: "POST /ofrep/v1/evaluate/flags"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequestWithContext(t.Context(), tt.method, tt.path, strings.NewReader(plainBody))
			req.Header.Set(identityKeyName, tenantKey)
			req.Header.Set("Content-Type", "application/json")

			handler.ServeHTTP(httptest.NewRecorder(), req)

			assert.Equal(t, tt.wantPattern, req.Pattern)
		})
	}
}

// RefreshFlagSet is Refresh: the double has one place to look at.
func (s *identitySource) RefreshFlagSet(ctx context.Context, _ string) (relaycore.RefreshResult, error) {
	return s.Refresh(ctx)
}
