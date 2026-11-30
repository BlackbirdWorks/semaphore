package semaphore_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	controller "github.com/blackbirdworks/semaphore/cmd/relayproxy/handler/semaphore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/testdata/mock"
	"github.com/blackbirdworks/semaphore/ffcontext"
	"github.com/blackbirdworks/semaphore/internal/protocol"
	coremodel "github.com/blackbirdworks/semaphore/modules/core/model"
)

// formattedValue counts how many times it is formatted for the span attribute.
type formattedValue struct {
	formatted atomic.Int64
}

func (v *formattedValue) String() string {
	v.formatted.Add(1)

	return "formatted-value"
}

// valueFlagSet answers every evaluation with the same value.
type valueFlagSet struct {
	service.FlagSet

	value *formattedValue
}

func (s *valueFlagSet) RawVariation(
	_ context.Context, _ string, _ ffcontext.Context, _ any,
) (coremodel.RawVarResult, error) {
	return coremodel.RawVarResult{Value: s.value, VariationType: "v1", Reason: "STATIC"}, nil
}

// namedResolver counts the lookups of the flag set name.
type namedResolver struct {
	*mock.Resolver

	nameLookups atomic.Int64
}

func (r *namedResolver) FlagSetName(apiKey string) (string, error) {
	r.nameLookups.Add(1)

	return r.Resolver.FlagSetName(apiKey)
}

// The span attributes of the evaluation, the value among them, are built only when the span records.
func TestFlagEval_SpanAttributes(t *testing.T) {
	// the tracer provider is global: this test cannot run in parallel with the others that set it
	t.Setenv("SEMAPHORE_TEST_SERIAL", "tracer-provider")

	tests := []struct {
		sampler       sdktrace.Sampler
		wantAttrs     map[string]string
		name          string
		wantFormatted int64
		wantLookups   int64
		wantSpans     int
	}{
		{
			name: "recording span", sampler: sdktrace.AlwaysSample(), wantFormatted: 1, wantLookups: 1, wantSpans: 1,
			wantAttrs: map[string]string{
				"flagEvaluation.value":       "formatted-value",
				"flagEvaluation.flagSetName": "default",
			},
		},
		{name: "sampled out span", sampler: sdktrace.NeverSample(), wantFormatted: 0, wantSpans: 0},
	}

	for i := range tests {
		tt := &tests[i]

		exporter := tracetest.NewInMemoryExporter()
		provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter), sdktrace.WithSampler(tt.sampler))
		previous := otel.GetTracerProvider()

		otel.SetTracerProvider(provider)
		t.Cleanup(func() { otel.SetTracerProvider(previous) })

		value := &formattedValue{}
		resolver := &namedResolver{
			Resolver: &mock.Resolver{Set: &valueFlagSet{value: value}, Name: "default", Default: true},
		}
		ctrl := controller.NewFlagEval(resolver, &metric.Metrics{})

		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/feature/test-flag/eval",
			strings.NewReader(`{"evaluationContext":{"targetingKey":"user-1"},"defaultValue":false}`))
		req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
		req.SetPathValue("flagKey", "test-flag")

		rec := httptest.NewRecorder()
		require.NoError(t, ctrl.Handler(rec, req), tt.name)
		require.Equal(t, http.StatusOK, rec.Code, tt.name)

		assert.Equal(t, tt.wantFormatted, value.formatted.Load(), tt.name)
		assert.Equal(t, tt.wantLookups, resolver.nameLookups.Load(), tt.name)

		spans := exporter.GetSpans()
		require.Len(t, spans, tt.wantSpans, tt.name)

		if tt.wantSpans == 0 {
			continue
		}

		got := map[string]string{}

		for _, attr := range spans[0].Attributes {
			switch attr.Key {
			case attribute.Key("flagEvaluation.value"), attribute.Key("flagEvaluation.flagSetName"):
				got[string(attr.Key)] = attr.Value.AsString()
			}
		}

		assert.Equal(t, tt.wantAttrs, got, tt.name)
	}
}

// Capabilities states that the stub has no optional behaviour, whatever the flag set it wraps has.
func (*valueFlagSet) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{}
}
