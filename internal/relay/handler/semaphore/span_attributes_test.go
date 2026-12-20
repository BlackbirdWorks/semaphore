package semaphore_test

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/model"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/pkgs/spanattr"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	spanTeamCore     = "core"
	spanTenantHeader = "X-Tenant-Id"
	spanClientName   = "x-client-name"

	spanClientHeader = "X-Client-Name"
	spanGone         = "gone"
)

const (
	spanTeamKey    = "team"
	spanAcme       = "acme"
	spanTenantName = "x-tenant-id"
)

func legacyEvaluationAttributes() []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.String("flagEvaluation.flagName", "f"),
		attribute.Bool("flagEvaluation.trackEvents", false),
		attribute.String("flagEvaluation.variant", "on"),
		attribute.Bool("flagEvaluation.failed", false),
		attribute.String("flagEvaluation.version", ""),
		attribute.String("flagEvaluation.reason", "STATIC"),
		attribute.String("flagEvaluation.errorCode", ""),
		attribute.Bool("flagEvaluation.cacheable", false),
		attribute.String("flagEvaluation.flagSetName", defaultField),
	}
}

// serve makes the request on the handler of the route and returns the spans that were recorded.
func serveSpanned(
	t *testing.T, set *relaymock.Spanned, sampler sdktrace.Sampler, all bool, headers http.Header,
) []tracetest.SpanStub {
	t.Helper()

	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter), sdktrace.WithSampler(sampler))
	providers := tracing.New(provider, nil, nil)
	resolver := &relaymock.Resolver{Set: set, Name: defaultField, Default: true}

	var req *http.Request

	rec := httptest.NewRecorder()

	if all {
		ctrl := semaphore.NewAllFlags(resolver, &metric.Metrics{}, semaphore.WithTracing(providers))
		req = httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/allflags",
			strings.NewReader(`{"evaluationContext":{"key":"user-1"}}`))
		req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
		maps.Copy(req.Header, headers)
		require.NoError(t, ctrl.Handler(rec, req))
	} else {
		ctrl := semaphore.NewFlagEval(resolver, &metric.Metrics{}, semaphore.WithTracing(providers))
		req = httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/feature/f/eval",
			strings.NewReader(`{"evaluationContext":{"targetingKey":"user-1"},"defaultValue":false}`))
		req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
		req.SetPathValue("flagKey", "f")
		maps.Copy(req.Header, headers)
		require.NoError(t, ctrl.Handler(rec, req))
	}

	require.Equal(t, http.StatusOK, rec.Code)

	return exporter.GetSpans()
}

func TestFlagEval_ConfiguredSpanAttributes(t *testing.T) {
	t.Parallel()

	metadata := map[string]any{
		spanTeamKey: spanTeamCore,
		"owner":     "me",
		"tries":     int64(3),
		"labels":    map[string]any{"a": 1},
	}
	headers := http.Header{
		spanTenantHeader: {spanAcme},
		spanClientHeader: {"a", "b"},
		"Authorization":  {"Bearer " + testsecret.Decode("c2VjcmV0")},
	}

	tests := []struct {
		base    *spanattr.AttributeLists
		perFlag map[string]*spanattr.AttributeLists
		name    string
		want    []attribute.KeyValue
	}{
		{name: "nothing configured is today's attribute set"},
		{
			name: "bootstrap headers and metadata",
			base: &spanattr.AttributeLists{
				RequestHeaders: []string{spanTenantName, spanClientName, "x-absent"},
				FlagMetadata:   []string{spanTeamKey, "tries", "labels", "absent"},
			},
			want: []attribute.KeyValue{
				attribute.StringSlice("http.request.header.x-tenant-id", []string{spanAcme}),
				attribute.StringSlice("http.request.header.x-client-name", []string{"a", "b"}),
				attribute.String("flagEvaluation.metadata.team", spanTeamCore),
				attribute.Int64("flagEvaluation.metadata.tries", 3),
			},
		},
		{
			name: "the flag adds to the bootstrap",
			base: &spanattr.AttributeLists{RequestHeaders: []string{spanTenantName}},
			perFlag: map[string]*spanattr.AttributeLists{
				"f": {RequestHeaders: []string{spanClientName}, FlagMetadata: []string{"owner"}},
			},
			want: []attribute.KeyValue{
				attribute.StringSlice("http.request.header.x-tenant-id", []string{spanAcme}),
				attribute.StringSlice("http.request.header.x-client-name", []string{"a", "b"}),
				attribute.String("flagEvaluation.metadata.owner", "me"),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			spans := serveSpanned(
				t,
				relaymock.NewSpanned(metadata, tt.base, tt.perFlag),
				sdktrace.AlwaysSample(),
				false,
				headers,
			)
			require.Len(t, spans, 1)
			assert.Equal(t, append(legacyEvaluationAttributes(), tt.want...), spans[0].Attributes)
		})
	}
}

func TestFlagEval_ConfiguredSpanAttributesNotRecording(t *testing.T) {
	t.Parallel()

	set := relaymock.NewSpanned(map[string]any{spanTeamKey: spanTeamCore},
		&spanattr.AttributeLists{RequestHeaders: []string{spanTenantName}, FlagMetadata: []string{spanTeamKey}}, nil)
	assert.Empty(t, serveSpanned(t, set, sdktrace.NeverSample(), false, http.Header{spanTenantHeader: {spanAcme}}))
}

// The span of the evaluation of all flags has the request headers of the bootstrap, and no entry of a flag.
func TestAllFlags_SpanAttributes(t *testing.T) {
	t.Parallel()

	headers := http.Header{spanTenantHeader: {spanAcme}, spanClientHeader: {"a"}}
	set := relaymock.NewSpanned(map[string]any{spanTeamKey: spanTeamCore},
		&spanattr.AttributeLists{RequestHeaders: []string{spanTenantName}, FlagMetadata: []string{spanTeamKey}},
		map[string]*spanattr.AttributeLists{"f": {RequestHeaders: []string{spanClientName}}})

	spans := serveSpanned(t, set, sdktrace.AlwaysSample(), true, headers)
	require.Len(t, spans, 1)
	assert.Equal(t, []attribute.KeyValue{
		attribute.StringSlice("http.request.header.x-tenant-id", []string{spanAcme}),
		attribute.Bool("AllFlagsState.valid", true),
		attribute.Int("AllFlagsState.numberEvaluation", 1),
	}, spans[0].Attributes)

	spans = serveSpanned(t, relaymock.NewSpanned(nil, nil, nil), sdktrace.AlwaysSample(), true, headers)
	require.Len(t, spans, 1)
	assert.Equal(t, []attribute.KeyValue{
		attribute.Bool("AllFlagsState.valid", true),
		attribute.Int("AllFlagsState.numberEvaluation", 1),
	}, spans[0].Attributes)
}

// serveMissing makes the evaluation of the flag "gone", which the flag set does not have, and returns the spans.
func serveMissing(
	t *testing.T,
	set service.FlagSet,
	sampler sdktrace.Sampler,
	headers http.Header,
) []tracetest.SpanStub {
	t.Helper()

	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter), sdktrace.WithSampler(sampler))
	resolver := &relaymock.Resolver{Set: set, Name: defaultField, Default: true}
	ctrl := semaphore.NewFlagEval(resolver, &metric.Metrics{}, semaphore.WithTracing(tracing.New(provider, nil, nil)))

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/feature/gone/eval",
		strings.NewReader(`{"evaluationContext":{"targetingKey":"user-1"},"defaultValue":false}`))
	req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
	req.SetPathValue("flagKey", "gone")
	maps.Copy(req.Header, headers)

	rec := httptest.NewRecorder()
	require.NoError(t, ctrl.Handler(rec, req))
	require.Equal(t, http.StatusOK, rec.Code)

	return exporter.GetSpans()
}

// A flag that is not found has the request headers of the bootstrap on its span, as in the OFREP evaluation: an
// operator filters the traces by them for the failing evaluations most. The answer is the error code of the flag,
// there is no flag metadata, and a span that does not record has nothing looked up for it.
func TestFlagEval_SpanAttributesOnNotFound(t *testing.T) {
	t.Parallel()

	headers := http.Header{spanTenantHeader: {spanAcme}, spanClientHeader: {"a"}}

	notFound := []attribute.KeyValue{
		attribute.String("flagEvaluation.flagName", "gone"),
		attribute.Bool("flagEvaluation.trackEvents", true),
		attribute.String("flagEvaluation.variant", "SdkDefault"),
		attribute.Bool("flagEvaluation.failed", true),
		attribute.String("flagEvaluation.version", ""),
		attribute.String("flagEvaluation.reason", "ERROR"),
		attribute.String("flagEvaluation.errorCode", "FLAG_NOT_FOUND"),
		attribute.Bool("flagEvaluation.cacheable", false),
		attribute.String("flagEvaluation.flagSetName", defaultField),
	}

	tests := []struct {
		base *spanattr.AttributeLists
		name string
		want []attribute.KeyValue
	}{
		{name: "nothing configured", want: notFound},
		{
			name: "the request headers of the bootstrap",
			base: &spanattr.AttributeLists{
				RequestHeaders: []string{spanTenantName, "x-absent"}, FlagMetadata: []string{spanTeamKey},
			},
			want: append(slices.Clone(notFound),
				attribute.StringSlice("http.request.header.x-tenant-id", []string{spanAcme})),
		},
	}

	// the real evaluator answers the same attributes as the double: the row of the real evaluator guards the double.
	for _, useReal := range []bool{false, true} {
		for _, tt := range tests {
			name := tt.name + ", double"
			if useReal {
				name = tt.name + ", real evaluator"
			}

			t.Run(name, func(t *testing.T) {
				t.Parallel()

				spanned := relaymock.NewSpanned(map[string]any{spanTeamKey: spanTeamCore}, tt.base, nil)
				spanned.Missing = spanGone

				var set service.FlagSet = spanned
				if useReal {
					set = realEvaluatorSet(t, spanned)
				}

				spans := serveMissing(t, set, sdktrace.AlwaysSample(), headers)
				require.Len(t, spans, 1)
				assert.Equal(t, tt.want, spans[0].Attributes)
			})
		}
	}

	set := relaymock.NewSpanned(map[string]any{spanTeamKey: spanTeamCore},
		&spanattr.AttributeLists{RequestHeaders: []string{spanTenantName}}, nil)
	set.Missing = spanGone

	assert.Empty(t, serveMissing(t, set, sdktrace.NeverSample(), headers), "a span that does not record")
}

// The double and the real evaluator answer a missing flag with the same result and the same error.
func TestSpanned_MissingFlagMatchesEvaluator(t *testing.T) {
	t.Parallel()

	spanned := relaymock.NewSpanned(map[string]any{spanTeamKey: spanTeamCore}, nil, nil)
	spanned.Missing = spanGone
	evaluated := realEvaluatorSet(t, spanned)
	evalCtx := ffcontext.NewEvaluationContext("user-1")

	want, wantErr := evaluated.RawVariation(t.Context(), spanGone, evalCtx, false)
	got, gotErr := spanned.RawVariation(t.Context(), spanGone, evalCtx, false)

	require.ErrorIs(t, wantErr, flagruntime.ErrFlagNotPresent)
	require.ErrorIs(t, gotErr, flagruntime.ErrFlagNotPresent)
	assert.Equal(t, want, got)
	assert.Equal(t, strings.TrimPrefix(wantErr.Error(), "the real evaluator: "), gotErr.Error())
}

// evaluatedSet is a flag set that resolves span attributes like the double and evaluates with the real evaluator of
// the relay, over a flag set that holds no flag.
type evaluatedSet struct {
	*relaymock.Spanned

	eval *flagruntime.Evaluator
	set  *flagruntime.FlagSet
}

func (s *evaluatedSet) RawVariation(
	ctx context.Context, key string, evalCtx ffcontext.Context, sdkDefault any,
) (model.RawVarResult, error) {
	res, err := s.eval.RawVariation(ctx, s.set, key, evalCtx, sdkDefault)
	if err != nil {
		return res, fmt.Errorf("the real evaluator: %w", err)
	}

	return res, nil
}

// realEvaluatorSet is the span attributes of spanned with the answers of the real evaluator for an empty flag set.
func realEvaluatorSet(t *testing.T, spanned *relaymock.Spanned) *evaluatedSet {
	t.Helper()

	svc := flagdef.NewService()
	t.Cleanup(svc.Close)

	return &evaluatedSet{
		Spanned: spanned,
		eval: flagruntime.NewEvaluator(svc, &flagruntime.EvaluatorConfig{
			EvaluationContextEnrichment: nil,
			FlagSetEnrichment:           nil,
			TrackEvent:                  nil,
			Environment:                 "",
			DisableSemaphoreMetadata:    false,
		}),
		set: &flagruntime.FlagSet{Name: defaultField},
	}
}
