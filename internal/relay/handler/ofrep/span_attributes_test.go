package ofrep_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/testdata/mock"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/pkgs/spanattr"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// evaluationAttributes are the attributes of the span of the evaluation of the stub, without span attributes.
func evaluationAttributes() []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.String("flagEvaluation.flagName", "f"),
		attribute.Bool("flagEvaluation.trackEvents", false),
		attribute.String("flagEvaluation.variant", "on"),
		attribute.Bool("flagEvaluation.failed", false),
		attribute.String("flagEvaluation.version", ""),
		attribute.String("flagEvaluation.reason", "STATIC"),
		attribute.String("flagEvaluation.errorCode", ""),
		attribute.Bool("flagEvaluation.cacheable", false),
		attribute.String("flagEvaluation.value", "true"),
	}
}

// send makes the request on a handler whose spans are recorded and returns the spans.
func sendSpanned(
	t *testing.T, set *mock.Spanned, sampler sdktrace.Sampler, path string, headers http.Header,
) []tracetest.SpanStub {
	t.Helper()

	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter), sdktrace.WithSampler(sampler))
	providers := tracing.New(provider, nil, nil)

	resolver := &mock.Resolver{Set: set, Name: "default", Default: true}
	ctrl := ofrep.NewOFREPEvaluate(resolver, &metric.Metrics{}, ofrep.EventStream{}, ofrep.WithTracing(providers))
	mux := http.NewServeMux()
	mux.Handle(postOfrepVOneEvaluate, helper.Handle(ctrl.Evaluate, false))
	mux.Handle("POST /ofrep/v1/evaluate/flags", helper.Handle(ctrl.BulkEvaluate, false))

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path,
		strings.NewReader(`{"context":{"targetingKey":"user-1"}}`))
	req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

	for name, values := range headers {
		req.Header[name] = values
	}

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code)

	return exporter.GetSpans()
}

func TestEvaluate_SpanAttributes(t *testing.T) {
	t.Parallel()

	metadata := map[string]any{"team": "core", "owner": "me", "tries": 3, "ratio": 0.5, "on": true, "labels": []any{"a"}}
	headers := http.Header{"X-Tenant-Id": {"acme"}, "X-Client-Name": {"a", "b"}, "Cookie": {"secret"}}

	tests := []struct {
		base    *spanattr.AttributeLists
		perFlag map[string]*spanattr.AttributeLists
		name    string
		want    []attribute.KeyValue
	}{
		{name: "nothing configured is today's attribute set", want: nil},
		{
			name: "bootstrap headers and metadata",
			base: &spanattr.AttributeLists{
				RequestHeaders: []string{"x-tenant-id", "x-client-name", "x-absent"},
				FlagMetadata:   []string{"team", "tries", "ratio", "on", "labels", "absent"},
			},
			want: []attribute.KeyValue{
				attribute.StringSlice("http.request.header.x-tenant-id", []string{"acme"}),
				attribute.StringSlice("http.request.header.x-client-name", []string{"a", "b"}),
				attribute.String("flagEvaluation.metadata.team", "core"),
				attribute.Int("flagEvaluation.metadata.tries", 3),
				attribute.Float64("flagEvaluation.metadata.ratio", 0.5),
				attribute.Bool("flagEvaluation.metadata.on", true),
			},
		},
		{
			name: "the flag adds to the bootstrap",
			base: &spanattr.AttributeLists{RequestHeaders: []string{"x-tenant-id"}, FlagMetadata: []string{"team"}},
			perFlag: map[string]*spanattr.AttributeLists{
				"f": {RequestHeaders: []string{"x-client-name"}, FlagMetadata: []string{"owner"}},
			},
			want: []attribute.KeyValue{
				attribute.StringSlice("http.request.header.x-tenant-id", []string{"acme"}),
				attribute.StringSlice("http.request.header.x-client-name", []string{"a", "b"}),
				attribute.String("flagEvaluation.metadata.team", "core"),
				attribute.String("flagEvaluation.metadata.owner", "me"),
			},
		},
		{
			name: "the entries of another flag do not apply",
			base: &spanattr.AttributeLists{RequestHeaders: []string{"x-tenant-id"}},
			perFlag: map[string]*spanattr.AttributeLists{
				"other": {RequestHeaders: []string{"x-client-name"}, FlagMetadata: []string{"owner"}},
			},
			want: []attribute.KeyValue{attribute.StringSlice("http.request.header.x-tenant-id", []string{"acme"})},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set := mock.NewSpanned(metadata, tt.base, tt.perFlag)
			spans := sendSpanned(t, set, sdktrace.AlwaysSample(), ofrepEvaluatePrefix+"f", headers)
			require.Len(t, spans, 1)
			assert.Equal(t, append(evaluationAttributes(), tt.want...), spans[0].Attributes)
		})
	}
}

// A span that does not record has no attributes: nothing is looked up for it.
func TestEvaluate_SpanAttributesNotRecording(t *testing.T) {
	t.Parallel()

	set := mock.NewSpanned(map[string]any{"team": "core"},
		&spanattr.AttributeLists{RequestHeaders: []string{"x-tenant-id"}, FlagMetadata: []string{"team"}}, nil)
	spans := sendSpanned(t, set, sdktrace.NeverSample(), ofrepEvaluatePrefix+"f", http.Header{"X-Tenant-Id": {"acme"}})
	assert.Empty(t, spans)
}

// The span of a bulk evaluation has the request headers of the bootstrap, and no entry of a flag.
func TestBulkEvaluate_SpanAttributes(t *testing.T) {
	t.Parallel()

	metadata := map[string]any{"team": "core"}
	headers := http.Header{"X-Tenant-Id": {"acme"}, "X-Client-Name": {"a"}}
	set := mock.NewSpanned(metadata,
		&spanattr.AttributeLists{RequestHeaders: []string{"x-tenant-id", "x-absent"}, FlagMetadata: []string{"team"}},
		map[string]*spanattr.AttributeLists{"f": {RequestHeaders: []string{"x-client-name"}}})

	spans := sendSpanned(t, set, sdktrace.AlwaysSample(), "/ofrep/v1/evaluate/flags", headers)
	require.Len(t, spans, 1)
	assert.Equal(t, []attribute.KeyValue{
		attribute.StringSlice("http.request.header.x-tenant-id", []string{"acme"}),
		attribute.Int("AllFlagsState.numberEvaluation", 1),
	}, spans[0].Attributes)

	none := mock.NewSpanned(metadata, nil, nil)
	spans = sendSpanned(t, none, sdktrace.AlwaysSample(), "/ofrep/v1/evaluate/flags", headers)
	require.Len(t, spans, 1)
	assert.Equal(t, []attribute.KeyValue{attribute.Int("AllFlagsState.numberEvaluation", 1)}, spans[0].Attributes)
}
