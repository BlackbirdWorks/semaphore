package ofrep_test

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

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/handler/ofrep"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/helper"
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
	return coremodel.RawVarResult{Value: s.value, VariationType: "v1", Reason: reasonStatic}, nil
}

// The span attribute of the value is formatted only when the span records: a sampled out request does not pay for it.
func TestEvaluate_SpanValueAttribute(t *testing.T) {
	// the tracer provider is global: this test cannot run in parallel with the others that set it
	t.Setenv("SEMAPHORE_TEST_SERIAL", "tracer-provider")

	tests := []struct {
		sampler       sdktrace.Sampler
		name          string
		wantValueAttr string
		wantFormatted int64
		wantSpans     int
	}{
		{
			name: "recording span", sampler: sdktrace.AlwaysSample(),
			wantFormatted: 1, wantSpans: 1, wantValueAttr: "formatted-value",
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
		resolver := &mock.Resolver{Set: &valueFlagSet{value: value}, Default: true}
		ctrl := ofrep.NewOFREPEvaluate(resolver, &metric.Metrics{}, ofrep.EventStream{})
		mux := http.NewServeMux()
		mux.Handle(postOfrepVOneEvaluate, helper.Handle(ctrl.Evaluate, false))

		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, ofrepEvaluatePrefix+"test-flag",
			strings.NewReader(`{"context":{"targetingKey":"user-1"}}`))
		req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		require.Equal(t, http.StatusOK, rec.Code, tt.name)

		assert.Equal(t, tt.wantFormatted, value.formatted.Load(), tt.name)

		spans := exporter.GetSpans()
		require.Len(t, spans, tt.wantSpans, tt.name)

		if tt.wantSpans == 0 {
			continue
		}

		var got string

		for _, attr := range spans[0].Attributes {
			if attr.Key == attribute.Key("flagEvaluation.value") {
				got = attr.Value.AsString()
			}
		}

		assert.Equal(t, tt.wantValueAttr, got, tt.name)
	}
}

// Capabilities states that the stub has no optional behaviour, whatever the flag set it wraps has.
func (*valueFlagSet) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{}
}
