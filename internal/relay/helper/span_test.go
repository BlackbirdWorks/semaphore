package helper_test

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/pkgs/spanattr"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	spanFlagKey   = "f"
	spanTenantHdr = "X-Tenant-Id"
	spanTeamKey   = "team"
)

// spannedSet is a flag set whose span attributes are known, and that counts how often they are asked for: what a span
// that does not record must never do.
type spannedSet struct {
	service.FlagSet

	set      *spanattr.Set
	caps     atomic.Int32
	asked    atomic.Int32
	askedAll atomic.Int32
}

// plainSet has no span attributes at all.
type plainSet struct{ service.FlagSet }

func (s *spannedSet) Capabilities() service.FlagSetCapabilities {
	s.caps.Add(1)

	return service.FlagSetCapabilities{Spans: s}
}

func (s *spannedSet) SpanAttributes(string) *spanattr.Set {
	s.asked.Add(1)

	return s.set
}

func (s *spannedSet) BaseSpanAttributes() *spanattr.Set {
	s.askedAll.Add(1)

	return s.set
}

func (*plainSet) Capabilities() service.FlagSetCapabilities { return service.FlagSetCapabilities{} }

func providersOf(t *testing.T, sampler sdktrace.Sampler) (tracing.Providers, *tracetest.InMemoryExporter) {
	t.Helper()

	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter), sdktrace.WithSampler(sampler))

	return tracing.New(provider, nil, nil), exporter
}

func newRequest(t *testing.T) *http.Request {
	t.Helper()

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", nil)
	req.Header.Set(spanTenantHdr, "acme")

	return req
}

func newSpanned() *spannedSet {
	lists := &spanattr.AttributeLists{RequestHeaders: []string{"x-tenant-id"}, FlagMetadata: []string{spanTeamKey}}

	return &spannedSet{set: spanattr.Resolve(lists, nil, nil)}
}

func TestSpanFlagAttributes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		flagset service.FlagSet
		name    string
		want    []attribute.KeyValue
	}{
		{
			name:    "a flag set with span attributes",
			flagset: newSpanned(),
			want: []attribute.KeyValue{
				attribute.StringSlice("http.request.header.x-tenant-id", []string{"acme"}),
				attribute.String("flagEvaluation.metadata.team", "core"),
			},
		},
		{name: "a flag set without them", flagset: &plainSet{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			providers, exporter := providersOf(t, sdktrace.AlwaysSample())
			_, span := providers.Tracer().Start(t.Context(), "evaluation")

			helper.SpanFlagAttributes(span, tt.flagset, spanFlagKey, newRequest(t), map[string]any{spanTeamKey: "core"})
			span.End()

			spans := exporter.GetSpans()
			require.Len(t, spans, 1)
			assert.Equal(t, tt.want, spans[0].Attributes)
		})
	}
}

func TestSpanRequestHeaders(t *testing.T) {
	t.Parallel()

	providers, exporter := providersOf(t, sdktrace.AlwaysSample())
	_, span := providers.Tracer().Start(t.Context(), "evaluation")

	helper.SpanRequestHeaders(span, newSpanned(), newRequest(t))
	helper.SpanRequestHeaders(span, &plainSet{}, newRequest(t))
	span.End()

	spans := exporter.GetSpans()
	require.Len(t, spans, 1)
	assert.Equal(t,
		[]attribute.KeyValue{attribute.StringSlice("http.request.header.x-tenant-id", []string{"acme"})},
		spans[0].Attributes, "the headers of the bootstrap only, and nothing for a flag set without the setting")
}

// A span that does not record is not looked at: the flag set is not asked for its span attributes, so no header and no
// metadata is read for it.
func TestSpanHelpers_NotRecording(t *testing.T) {
	t.Parallel()

	providers, exporter := providersOf(t, sdktrace.NeverSample())
	_, span := providers.Tracer().Start(t.Context(), "evaluation")
	set := newSpanned()

	helper.SpanFlagAttributes(span, set, spanFlagKey, newRequest(t), map[string]any{spanTeamKey: "core"})
	helper.SpanRequestHeaders(span, set, newRequest(t))
	span.End()

	assert.Zero(t, set.caps.Load(), "the capabilities are not asked for")
	assert.Zero(t, set.asked.Load())
	assert.Zero(t, set.askedAll.Load())
	assert.Empty(t, exporter.GetSpans())

	// the same calls on a recording span do ask: the counters tell the two cases apart
	recordingProviders, _ := providersOf(t, sdktrace.AlwaysSample())

	_, recording := recordingProviders.Tracer().Start(t.Context(), "evaluation")
	defer recording.End()

	helper.SpanFlagAttributes(recording, set, spanFlagKey, newRequest(t), nil)
	helper.SpanRequestHeaders(recording, set, newRequest(t))

	assert.Equal(t, int32(2), set.caps.Load())
	assert.Equal(t, int32(1), set.asked.Load())
	assert.Equal(t, int32(1), set.askedAll.Load())
}
