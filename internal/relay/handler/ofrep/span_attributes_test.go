package ofrep_test

import (
	"maps"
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

const (
	spanSetName      = "default"
	spanTeamCore     = "core"
	spanLabels       = "labels"
	spanTenantHeader = "X-Tenant-Id"
	spanClientName   = "x-client-name"
)

const (
	spanTeamKey    = "team"
	spanAcme       = "acme"
	spanTenantName = "x-tenant-id"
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

	code, spans := sendSpannedCode(t, set, sampler, path, headers)
	require.Equal(t, http.StatusOK, code)

	return spans
}

// sendSpannedCode is sendSpanned for a request of any answer: it returns the status as well.
func sendSpannedCode(
	t *testing.T, set *mock.Spanned, sampler sdktrace.Sampler, path string, headers http.Header,
) (int, []tracetest.SpanStub) {
	t.Helper()

	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter), sdktrace.WithSampler(sampler))
	providers := tracing.New(provider, nil, nil)

	resolver := &mock.Resolver{Set: set, Name: spanSetName, Default: true}
	ctrl := ofrep.NewOFREPEvaluate(resolver, &metric.Metrics{}, ofrep.EventStream{}, ofrep.WithTracing(providers))
	mux := http.NewServeMux()
	mux.Handle(postOfrepVOneEvaluate, helper.Handle(ctrl.Evaluate, false))
	mux.Handle("POST /ofrep/v1/evaluate/flags", helper.Handle(ctrl.BulkEvaluate, false))

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path,
		strings.NewReader(`{"context":{"targetingKey":"user-1"}}`))
	req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

	maps.Copy(req.Header, headers)

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	return rec.Code, exporter.GetSpans()
}

// A flag that is not found has the request headers of the bootstrap on its span: an operator filters the traces by
// them for the failing evaluations most. There is no flag metadata, and the entries of the flag do not apply.
func TestEvaluate_SpanAttributesOnError(t *testing.T) {
	t.Parallel()

	set := mock.NewSpanned(map[string]any{spanTeamKey: spanTeamCore},
		&spanattr.AttributeLists{RequestHeaders: []string{spanTenantName}, FlagMetadata: []string{spanTeamKey}}, nil)
	set.Missing = "gone"

	code, spans := sendSpannedCode(t, set, sdktrace.AlwaysSample(), ofrepEvaluatePrefix+"gone",
		http.Header{spanTenantHeader: {spanAcme}})
	require.Equal(t, http.StatusNotFound, code)
	require.Len(t, spans, 1)
	assert.Equal(t,
		[]attribute.KeyValue{attribute.StringSlice("http.request.header.x-tenant-id", []string{spanAcme})},
		spans[0].Attributes)

	// a span that does not record has nothing looked up for it
	code, spans = sendSpannedCode(t, set, sdktrace.NeverSample(), ofrepEvaluatePrefix+"gone",
		http.Header{spanTenantHeader: {spanAcme}})
	require.Equal(t, http.StatusNotFound, code)
	assert.Empty(t, spans)
}

func TestEvaluate_SpanAttributes(t *testing.T) {
	t.Parallel()

	metadata := map[string]any{
		spanTeamKey: spanTeamCore,
		metaOwner:   "me",
		"tries":     3,
		"ratio":     0.5,
		"on":        true,
		spanLabels:  []any{"a"},
	}
	headers := http.Header{spanTenantHeader: {spanAcme}, "X-Client-Name": {"a", "b"}, "Cookie": {"secret"}}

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
				RequestHeaders: []string{spanTenantName, spanClientName, "x-absent"},
				FlagMetadata:   []string{spanTeamKey, "tries", "ratio", "on", spanLabels, "absent"},
			},
			want: []attribute.KeyValue{
				attribute.StringSlice("http.request.header.x-tenant-id", []string{spanAcme}),
				attribute.StringSlice("http.request.header.x-client-name", []string{"a", "b"}),
				attribute.String("flagEvaluation.metadata.team", spanTeamCore),
				attribute.Int("flagEvaluation.metadata.tries", 3),
				attribute.Float64("flagEvaluation.metadata.ratio", 0.5),
				attribute.Bool("flagEvaluation.metadata.on", true),
			},
		},
		{
			name: "the flag adds to the bootstrap",
			base: &spanattr.AttributeLists{
				RequestHeaders: []string{spanTenantName},
				FlagMetadata:   []string{spanTeamKey},
			},
			perFlag: map[string]*spanattr.AttributeLists{
				"f": {RequestHeaders: []string{spanClientName}, FlagMetadata: []string{metaOwner}},
			},
			want: []attribute.KeyValue{
				attribute.StringSlice("http.request.header.x-tenant-id", []string{spanAcme}),
				attribute.StringSlice("http.request.header.x-client-name", []string{"a", "b"}),
				attribute.String("flagEvaluation.metadata.team", spanTeamCore),
				attribute.String("flagEvaluation.metadata.owner", "me"),
			},
		},
		{
			name: "the entries of another flag do not apply",
			base: &spanattr.AttributeLists{RequestHeaders: []string{spanTenantName}},
			perFlag: map[string]*spanattr.AttributeLists{
				"other": {RequestHeaders: []string{spanClientName}, FlagMetadata: []string{metaOwner}},
			},
			want: []attribute.KeyValue{attribute.StringSlice("http.request.header.x-tenant-id", []string{spanAcme})},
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

	set := mock.NewSpanned(map[string]any{spanTeamKey: spanTeamCore},
		&spanattr.AttributeLists{RequestHeaders: []string{spanTenantName}, FlagMetadata: []string{spanTeamKey}}, nil)
	spans := sendSpanned(
		t,
		set,
		sdktrace.NeverSample(),
		ofrepEvaluatePrefix+"f",
		http.Header{spanTenantHeader: {spanAcme}},
	)
	assert.Empty(t, spans)
}

// The span of a bulk evaluation has the request headers of the bootstrap, and no entry of a flag.
func TestBulkEvaluate_SpanAttributes(t *testing.T) {
	t.Parallel()

	metadata := map[string]any{spanTeamKey: spanTeamCore}
	headers := http.Header{spanTenantHeader: {spanAcme}, "X-Client-Name": {"a"}}
	set := mock.NewSpanned(
		metadata,
		&spanattr.AttributeLists{
			RequestHeaders: []string{spanTenantName, "x-absent"},
			FlagMetadata:   []string{spanTeamKey},
		},
		map[string]*spanattr.AttributeLists{"f": {RequestHeaders: []string{spanClientName}}},
	)

	spans := sendSpanned(t, set, sdktrace.AlwaysSample(), "/ofrep/v1/evaluate/flags", headers)
	require.Len(t, spans, 1)
	assert.Equal(t, []attribute.KeyValue{
		attribute.StringSlice("http.request.header.x-tenant-id", []string{spanAcme}),
		attribute.Int("AllFlagsState.numberEvaluation", 1),
	}, spans[0].Attributes)

	none := mock.NewSpanned(metadata, nil, nil)
	spans = sendSpanned(t, none, sdktrace.AlwaysSample(), "/ofrep/v1/evaluate/flags", headers)
	require.Len(t, spans, 1)
	assert.Equal(t, []attribute.KeyValue{attribute.Int("AllFlagsState.numberEvaluation", 1)}, spans[0].Attributes)
}
