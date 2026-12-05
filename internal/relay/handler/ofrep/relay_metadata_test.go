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
				TrackEvents: false, VariationType: "v1", Failed: false, Version: "", Reason: reasonStatic,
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
