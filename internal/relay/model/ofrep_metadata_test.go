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
func TestRelayMetadata_SameBytesAsMap(t *testing.T) {
	t.Parallel()

	const (
		ruleName = "rule-a"
		status   = "STALE"
	)

	for combo := range 16 {
		meta := model.RelayMetadata{
			EvaluatedRuleName: "",
			LegacyCacheable:   combo&2 != 0,
			Cacheable:         combo&4 != 0,
			SegmentStatus:     "",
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
			asMap["semaphore_segmentStatus"] = status
		}

		t.Run(strconv.Itoa(combo), func(t *testing.T) {
			t.Parallel()

			typed := &model.OFREPEvaluateSuccessResponse{
				Key: "k", Value: true, Reason: "STATIC", Variant: "A", Metadata: meta,
			}
			mapped := &model.OFREPEvaluateSuccessResponse{
				Key: "k", Value: true, Reason: "STATIC", Variant: "A", Metadata: model.MapMetadata(asMap),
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

// The exact bytes of a typed metadata with every key set: ascending key order, no other member.
func TestRelayMetadata_ExactBytes(t *testing.T) {
	t.Parallel()

	raw, err := jsonv2.Marshal(model.RelayMetadata{
		EvaluatedRuleName: "r", LegacyCacheable: true, Cacheable: true, SegmentStatus: "STORE_ERROR",
	}, jsonkit.Wire())
	require.NoError(t, err)
	assert.Equal(t,
		`{"evaluatedRuleName":"r","gofeatureflag_cacheable":true,"semaphore_cacheable":true,`+
			`"semaphore_segmentStatus":"STORE_ERROR"}`, string(raw))
}
