package ofrep_test

import (
	"context"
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
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/model"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/pkgs/spanattr"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const typedAnswers = "semaphore_ofrep_typed_metadata_answers_total"

// sharedAnswerSet answers every evaluation with the map it holds, which it does not copy: the map is shared between
// the answers, as the metadata of the answers of a flag is after a reload.
type sharedAnswerSet struct {
	*relaymock.Spanned

	shared map[string]any
}

func (s *sharedAnswerSet) RawVariation(
	_ context.Context, _ string, _ ffcontext.Context, _ any,
) (model.RawVarResult, error) {
	return model.RawVarResult{
		TrackEvents: false, VariationType: "on", Failed: false, Version: "", Reason: reasonStatic,
		ErrorCode: "", ErrorDetails: "", Value: true, Cacheable: true, Metadata: s.shared,
		SegmentStatus: segment.StatusNone, MetadataOwned: false,
	}, nil
}

// typedCount is the number of answers sent from the typed response.
func typedCount(t *testing.T, metrics *metric.Metrics) float64 {
	t.Helper()

	families, err := metrics.Registry.Gather()
	require.NoError(t, err)

	for _, family := range families {
		if family.GetName() == typedAnswers && len(family.GetMetric()) > 0 {
			return family.GetMetric()[0].GetCounter().GetValue()
		}
	}

	return 0
}

// answerWithSpan makes one request and returns the body, the spans and the typed-answer counter.
func answerWithSpan(
	t *testing.T, set *sharedAnswerSet, metrics *metric.Metrics, headers http.Header,
) (string, []tracetest.SpanStub) {
	t.Helper()

	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter), sdktrace.WithSampler(sdktrace.AlwaysSample()))
	ctrl := ofrep.NewOFREPEvaluate(&relaymock.Resolver{Set: set, Name: spanSetName, Default: true}, metrics,
		ofrep.EventStream{}, ofrep.WithTracing(tracing.New(provider, nil, nil)))

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/ofrep/v1/evaluate/flags/f",
		strings.NewReader(`{"context":{"targetingKey":"u"}}`))
	req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
	req.SetPathValue("flagKey", "f")
	maps.Copy(req.Header, headers)

	rec := httptest.NewRecorder()
	require.NoError(t, ctrl.Evaluate(rec, req))
	require.Equal(t, http.StatusOK, rec.Code)

	return rec.Body.String(), exporter.GetSpans()
}

// A flag with no metadata of its own is answered from the typed response: the request headers of the bootstrap are on
// its span, the metadata keys are not (there are none), the typed answer is counted, and the bytes of the answer are
// the ones of an answer with nothing configured.
func TestEvaluate_SpanAttributesOnTypedAnswer(t *testing.T) {
	t.Parallel()

	lists := &spanattr.AttributeLists{RequestHeaders: []string{spanTenantName}, FlagMetadata: []string{spanTeamKey}}
	headers := http.Header{spanTenantHeader: {spanAcme}}

	plainMetrics, err := metric.NewMetrics()
	require.NoError(t, err)

	plain, plainSpans := answerWithSpan(t,
		&sharedAnswerSet{Spanned: relaymock.NewSpanned(nil, nil, nil)}, plainMetrics, headers)
	require.Len(t, plainSpans, 1)

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	body, spans := answerWithSpan(t,
		&sharedAnswerSet{Spanned: relaymock.NewSpanned(nil, lists, nil)}, metrics, headers)
	require.Len(t, spans, 1)

	assert.Equal(t,
		append(plainSpans[0].Attributes, attribute.StringSlice("http.request.header.x-tenant-id", []string{spanAcme})),
		spans[0].Attributes)
	assert.InDelta(t, 1, typedCount(t, metrics), 0)
	assert.InDelta(t, 1, typedCount(t, plainMetrics), 0)
	assert.Equal(t, plain, body)
}

// A flag with metadata of its own: the configured key is on the span, and the map that the answers share is not
// changed, so the second request sees the same metadata in its answer.
func TestEvaluate_SpanAttributesLeaveTheSharedMap(t *testing.T) {
	t.Parallel()

	shared := map[string]any{spanTeamKey: spanTeamCore, "tier": 2}
	before := maps.Clone(shared)
	lists := &spanattr.AttributeLists{FlagMetadata: []string{spanTeamKey}}
	set := &sharedAnswerSet{Spanned: relaymock.NewSpanned(nil, lists, nil), shared: shared}

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	first, spans := answerWithSpan(t, set, metrics, nil)
	require.Len(t, spans, 1)
	assert.Contains(t, spans[0].Attributes, attribute.String("flagEvaluation.metadata.team", spanTeamCore))

	second, _ := answerWithSpan(t, set, metrics, nil)

	assert.Equal(t, first, second)
	assert.Contains(t, second, `"team":"core"`)
	assert.Equal(t, before, shared)
	assert.InDelta(t, 0, typedCount(t, metrics), 0)
}
