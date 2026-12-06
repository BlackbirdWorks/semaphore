package ofrep_test

import (
	"context"
	jsonv2 "encoding/json/v2"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testdata/mock"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	coremodel "github.com/blackbirdworks/semaphore/modules/core/model"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

const (
	keyRuleName  = "evaluatedRuleName"
	keyCacheable = "semaphore_cacheable"
	keyLegacy    = "gofeatureflag_cacheable"
	keySegment   = "semaphore_segmentStatus"
	metaTeam     = "team"
	metaCore     = "core"
	ruleVIP      = "vip"
)

// metadataFlagSet answers every evaluation with the given result.
type metadataFlagSet struct {
	service.FlagSet

	result coremodel.RawVarResult
}

func (s *metadataFlagSet) RawVariation(
	_ context.Context, _ string, _ ffcontext.Context, _ any,
) (coremodel.RawVarResult, error) {
	return s.result, nil
}

// Capabilities states that the stub has no optional behaviour.
func (*metadataFlagSet) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{}
}

// The metadata of a single answer is the same whether the result holds only keys of the relay (sent from typed fields)
// or keys of the flag too (sent from a map), and the map of the result, which every answer of the flag can share, is
// never written.
func TestEvaluate_SingleMetadataKeys(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want      map[string]any
		metadata  map[string]any
		name      string
		status    segment.Status
		cacheable bool
	}{
		{name: "empty", metadata: nil, want: nil},
		{name: "empty map", metadata: map[string]any{}, want: nil},
		{
			name: "rule name only", metadata: map[string]any{keyRuleName: ruleVIP},
			want: map[string]any{keyRuleName: ruleVIP},
		},
		{
			name: "rule name only, cacheable", metadata: map[string]any{keyRuleName: ruleVIP}, cacheable: true,
			want: map[string]any{
				keyRuleName: ruleVIP, keyCacheable: true, keyLegacy: true,
			},
		},
		{
			name: "empty rule name", metadata: map[string]any{keyRuleName: ""},
			want: map[string]any{keyRuleName: ""},
		},
		{
			name: "rule name that is not a string", metadata: map[string]any{keyRuleName: float64(7)},
			want: map[string]any{keyRuleName: float64(7)},
		},
		{
			name: "own keys", metadata: map[string]any{metaTeam: metaCore, "level": 2},
			want: map[string]any{metaTeam: metaCore, "level": float64(2)},
		},
		{
			name:     "own keys with a rule name and a stale segment",
			metadata: map[string]any{metaTeam: metaCore, keyRuleName: "r"},
			status:   segment.StatusStale,
			want:     map[string]any{metaTeam: metaCore, keyRuleName: "r", keySegment: "STALE"},
		},
		{
			name:     "own cacheable keys, not cacheable answer",
			metadata: map[string]any{keyCacheable: true, metaTeam: metaCore},
			want:     map[string]any{keyCacheable: true, metaTeam: metaCore},
		},
		{
			name: "own cacheable keys overwritten by a cacheable answer", cacheable: true,
			metadata: map[string]any{keyCacheable: false, keyLegacy: false},
			want:     map[string]any{keyCacheable: true, keyLegacy: true},
		},
		{
			name: "nested values are not sent", cacheable: true,
			metadata: map[string]any{
				metaTeam: metaCore, "labels": map[string]any{"a": 1}, "owners": []any{"x"}, "none": nil,
			},
			want: map[string]any{metaTeam: metaCore, keyCacheable: true, keyLegacy: true},
		},
		{
			name: "segment status without metadata", status: segment.StatusNotConfigured,
			want: map[string]any{keySegment: "NOT_CONFIGURED"},
		},
	}

	for i := range tests {
		tt := &tests[i]

		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			before := maps.Clone(tt.metadata)
			set := &metadataFlagSet{result: coremodel.RawVarResult{
				MetadataOwned: false,
				TrackEvents:   false, VariationType: "v1", Failed: false, Version: "", Reason: reasonStatic,
				ErrorCode: "", ErrorDetails: "", Value: true,
				Cacheable: tt.cacheable, Metadata: tt.metadata, SegmentStatus: tt.status,
			}}
			resolver := &mock.Resolver{Set: set, Default: true}
			ctrl := ofrep.NewOFREPEvaluate(resolver, &metric.Metrics{}, ofrep.EventStream{})

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/ofrep/v1/evaluate/flags/f",
				strings.NewReader(`{"context":{"targetingKey":"u"}}`))
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
			req.SetPathValue("flagKey", "f")

			rec := httptest.NewRecorder()
			require.NoError(t, ctrl.Evaluate(rec, req))
			require.Equal(t, http.StatusOK, rec.Code)

			var body map[string]any
			require.NoError(t, jsonv2.Unmarshal(rec.Body.Bytes(), &body, jsonkit.Lenient()))

			got, present := body["metadata"]
			if tt.want == nil {
				assert.False(t, present, "no \"metadata\" member")
			} else {
				assert.Equal(t, tt.want, got)
			}

			assert.Equal(t, before, tt.metadata, "the map of the result is not written")
		})
	}
}

// counterValue is the value of the counter family of the registry that has this name, 0 when it has no sample.
func counterValue(t *testing.T, metrics *metric.Metrics, name string) float64 {
	t.Helper()

	families, err := metrics.Registry.Gather()
	require.NoError(t, err)

	for _, family := range families {
		if family.GetName() == name && len(family.GetMetric()) > 0 {
			return family.GetMetric()[0].GetCounter().GetValue()
		}
	}

	return 0
}

// The answer of a flag with no metadata of its own, that has a key of the relay to add, is sent from the typed
// response (the answers counted by semaphore_ofrep_typed_metadata_answers_total); the answer of a flag with metadata
// of its own, and an answer with nothing to add, are sent from the map and not counted.
func TestEvaluate_TypedMetadataAnswersAreCounted(t *testing.T) {
	t.Parallel()

	tests := []struct {
		metadata  map[string]any
		name      string
		wantTyped float64
		status    segment.Status
		cacheable bool
	}{
		{name: "no metadata, cacheable", cacheable: true, wantTyped: 1},
		{
			name: "rule name only, cacheable", metadata: map[string]any{keyRuleName: ruleVIP},
			cacheable: true, wantTyped: 1,
		},
		{
			name: "rule name only, stale segment lookups", metadata: map[string]any{keyRuleName: ruleVIP},
			status: segment.StatusStale, wantTyped: 1,
		},
		{name: "nothing to add", metadata: map[string]any{keyRuleName: ruleVIP}, wantTyped: 0},
		{name: "own metadata, cacheable", metadata: map[string]any{metaTeam: metaCore}, cacheable: true, wantTyped: 0},
		{
			name: "own metadata and a rule name, cacheable", cacheable: true,
			metadata: map[string]any{metaTeam: metaCore, keyRuleName: ruleVIP},
		},
		{name: "own metadata, stale", metadata: map[string]any{metaTeam: metaCore}, status: segment.StatusStale},
	}

	for i := range tests {
		tt := &tests[i]

		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			set := &metadataFlagSet{result: coremodel.RawVarResult{
				TrackEvents: false, VariationType: "v1", Failed: false, Version: "", Reason: reasonStatic,
				ErrorCode: "", ErrorDetails: "", Value: true,
				Cacheable: tt.cacheable, Metadata: tt.metadata, SegmentStatus: tt.status, MetadataOwned: false,
			}}
			ctrl := ofrep.NewOFREPEvaluate(&mock.Resolver{Set: set, Default: true}, metrics, ofrep.EventStream{})

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/ofrep/v1/evaluate/flags/f",
				strings.NewReader(`{"context":{"targetingKey":"u"}}`))
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
			req.SetPathValue("flagKey", "f")

			rec := httptest.NewRecorder()
			require.NoError(t, ctrl.Evaluate(rec, req))
			require.Equal(t, http.StatusOK, rec.Code)

			assert.InDelta(t, tt.wantTyped, counterValue(t, metrics, "semaphore_ofrep_typed_metadata_answers_total"), 0)
		})
	}
}

// A result whose map belongs to it alone (MetadataOwned) gets the keys of the relay in place, as the answer of a flag
// over the bound of the shared maps always did; the body is the one of a shared map, which is copied first.
func TestEvaluate_OwnedMetadataGetsTheKeysInPlace(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		owned       bool
		wantWritten bool
	}{
		{name: "shared map", owned: false, wantWritten: false},
		{name: "owned map", owned: true, wantWritten: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			metadata := map[string]any{metaTeam: metaCore}
			set := &metadataFlagSet{result: coremodel.RawVarResult{
				TrackEvents: false, VariationType: "v1", Failed: false, Version: "", Reason: reasonStatic,
				ErrorCode: "", ErrorDetails: "", Value: true, Cacheable: true,
				Metadata: metadata, SegmentStatus: segment.StatusNone, MetadataOwned: tt.owned,
			}}
			resolver := &mock.Resolver{Set: set, Default: true}
			ctrl := ofrep.NewOFREPEvaluate(resolver, &metric.Metrics{}, ofrep.EventStream{})

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/ofrep/v1/evaluate/flags/f",
				strings.NewReader(`{"context":{"targetingKey":"u"}}`))
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
			req.SetPathValue("flagKey", "f")

			rec := httptest.NewRecorder()
			require.NoError(t, ctrl.Evaluate(rec, req))

			var body struct {
				Metadata map[string]any `json:"metadata"`
			}

			require.NoError(t, jsonv2.Unmarshal(rec.Body.Bytes(), &body, jsonkit.Lenient()))
			assert.Equal(t, map[string]any{metaTeam: metaCore, keyCacheable: true, keyLegacy: true}, body.Metadata)
			assert.Equal(t, tt.wantWritten, metadata[keyCacheable] != nil)
		})
	}
}

// usageMetadataFlagSet is a metadataFlagSet that counts the answers for usage.
type usageMetadataFlagSet struct {
	*metadataFlagSet

	usage *usageRecorder
}

func (s *usageMetadataFlagSet) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{Usage: s.usage}
}

// Usage counting and the typed answer work together: the answer of a flag with no metadata of its own, sent from the
// typed response, counts the flag once for usage and moves the typed-answer counter by one; the answer of a flag with
// metadata of its own counts once for usage and does not move the typed-answer counter.
func TestEvaluate_TypedAnswerIsCountedOnceForUsage(t *testing.T) {
	t.Parallel()

	tests := []struct {
		metadata  map[string]any
		name      string
		wantTyped float64
	}{
		{name: "no metadata of its own", wantTyped: 1},
		{name: "metadata of its own", metadata: map[string]any{metaTeam: metaCore}, wantTyped: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			usage := &usageRecorder{}
			inner := &metadataFlagSet{}
			set := &usageMetadataFlagSet{metadataFlagSet: inner, usage: usage}
			inner.result = coremodel.RawVarResult{
				TrackEvents: false, VariationType: "v1", Failed: false, Version: "", Reason: reasonStatic,
				ErrorCode: "", ErrorDetails: "", Value: true,
				Cacheable: true, Metadata: tt.metadata, SegmentStatus: segment.StatusNone, MetadataOwned: false,
			}
			ctrl := ofrep.NewOFREPEvaluate(&mock.Resolver{Set: set, Default: true}, metrics, ofrep.EventStream{})

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/ofrep/v1/evaluate/flags/f",
				strings.NewReader(`{"context":{"targetingKey":"u"}}`))
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
			req.SetPathValue("flagKey", "f")

			rec := httptest.NewRecorder()
			require.NoError(t, ctrl.Evaluate(rec, req))
			require.Equal(t, http.StatusOK, rec.Code)

			assert.Equal(t, []string{"f"}, usage.all())
			assert.InDelta(t, tt.wantTyped, counterValue(t, metrics, "semaphore_ofrep_typed_metadata_answers_total"), 0)
		})
	}
}
