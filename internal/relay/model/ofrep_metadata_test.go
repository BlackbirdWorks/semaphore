package model_test

import (
	jsonv2 "encoding/json/v2"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// Every combination of the four keys of the relay encodes to the bytes of the map that holds the same keys, and a
// result with none of them has no "metadata" member, as a result with no metadata map has none.
const reasonStatic = "STATIC"

// Every combination of the four keys is checked against the encoding of the equivalent map.
func TestRelayMetadata_SameBytesAsMap(t *testing.T) {
	t.Parallel()

	const (
		ruleName = "rule-a"
		status   = model.SegmentStatusStale
	)

	for combo := range 16 {
		meta := model.RelayMetadata{
			EvaluatedRuleName: "",
			LegacyCacheable:   combo&2 != 0,
			Cacheable:         combo&4 != 0,
			SegmentStatus:     model.SegmentStatusNone,
		}
		asMap := map[string]any{}

		if combo&1 != 0 {
			meta.EvaluatedRuleName = ruleName
			asMap["evaluatedRuleName"] = ruleName
		}

		if meta.LegacyCacheable {
			asMap["gofeatureflag_cacheable"] = true
		}

		if meta.Cacheable {
			asMap["semaphore_cacheable"] = true
		}

		if combo&8 != 0 {
			meta.SegmentStatus = status
			asMap["semaphore_segmentStatus"] = "STALE"
		}

		t.Run(strconv.Itoa(combo), func(t *testing.T) {
			t.Parallel()

			typed := &model.OFREPEvaluateSuccessResponse{
				Key: "k", Value: true, Reason: reasonStatic, Variant: "A", Metadata: meta,
			}
			mapped := &model.OFREPEvaluateSuccessResponse{
				Key: "k", Value: true, Reason: reasonStatic, Variant: "A", Metadata: model.MapMetadata(asMap),
			}

			got, err := jsonv2.Marshal(typed, jsonkit.Wire())
			require.NoError(t, err)

			want, err := jsonv2.Marshal(mapped, jsonkit.Wire())
			require.NoError(t, err)

			assert.Equal(t, string(want), string(got))
			assert.Equal(t, len(asMap) == 0, meta.Empty())
			assert.Equal(t, len(asMap) == 0, !containsMetadata(got))
		})
	}
}

func containsMetadata(body []byte) bool {
	var parsed map[string]any

	return jsonv2.Unmarshal(body, &parsed, jsonkit.Lenient()) == nil && parsed["metadata"] != nil
}

// A status that is not one of the reported ones is a defect of the caller: the encoding refuses it.
func TestRelayMetadata_UnknownSegmentStatusIsRefused(t *testing.T) {
	t.Parallel()

	_, err := jsonv2.Marshal(model.RelayMetadata{SegmentStatus: model.SegmentStatus(200)}, jsonkit.Wire())
	require.Error(t, err)
}

// Each status writes the name that the map of an answer holds.
func TestSegmentStatus_MarshalText(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want   string
		status model.SegmentStatus
	}{
		{status: model.SegmentStatusNone, want: ""},
		{status: model.SegmentStatusStale, want: "STALE"},
		{status: model.SegmentStatusNotConfigured, want: "NOT_CONFIGURED"},
		{status: model.SegmentStatusStoreError, want: "STORE_ERROR"},
	}

	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			t.Parallel()

			got, err := tt.status.MarshalText()
			require.NoError(t, err)
			assert.Equal(t, tt.want, string(got))
		})
	}
}
