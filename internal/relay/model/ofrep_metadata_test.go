package model_test

import (
	jsonv2 "encoding/json/v2"
	"strconv"
	"testing"

	"github.com/danielgtaylor/huma/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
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
				Key: "k", Value: true, Reason: reasonStatic, Variant: "A", Metadata: &meta,
			}
			mapped := &model.OFREPEvaluateSuccessResponse{
				Key: "k", Value: true, Reason: reasonStatic, Variant: "A", Metadata: asMap,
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

// A stored value goes through the streaming writer, which leaves out an empty metadata of every kind it can hold and
// writes the others.
func TestOFREPEvaluateSuccessResponse_StoredValueMetadata(t *testing.T) {
	t.Parallel()

	tests := []struct {
		metadata any
		name     string
		want     string
	}{
		{name: "nil", metadata: nil, want: `{"key":"k","value":1,"reason":"STATIC","variant":"A"}`},
		{
			name: "no key set", metadata: &model.RelayMetadata{},
			want: `{"key":"k","value":1,"reason":"STATIC","variant":"A"}`,
		},
		{
			name: "empty map", metadata: map[string]any{},
			want: `{"key":"k","value":1,"reason":"STATIC","variant":"A"}`,
		},
		{
			name: "relay keys", metadata: &model.RelayMetadata{Cacheable: true},
			want: `{"key":"k","value":1,"reason":"STATIC","variant":"A","metadata":{"semaphore_cacheable":true}}`,
		},
		{
			name: "any other value", metadata: "text",
			want: `{"key":"k","value":1,"reason":"STATIC","variant":"A","metadata":"text"}`,
		},
	}

	stored, err := flagstate.EncodeValue(1)
	require.NoError(t, err)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			resp := &model.OFREPEvaluateSuccessResponse{
				Key: "k", Value: stored, Reason: reasonStatic, Variant: "A", Metadata: tt.metadata,
			}
			body, marshalErr := jsonv2.Marshal(resp, jsonkit.Wire())
			require.NoError(t, marshalErr)
			assert.JSONEq(t, tt.want, string(body))
		})
	}
}

// The schema of the metadata member is an object with any keys, whichever value the member holds.
func TestOFREPEvaluateSuccessResponse_TransformSchema(t *testing.T) {
	t.Parallel()

	resp := &model.OFREPEvaluateSuccessResponse{}
	schema := &huma.Schema{Properties: map[string]*huma.Schema{"metadata": {}, "other": {}}}

	got := resp.TransformSchema(nil, schema)
	require.Same(t, schema, got)
	assert.Equal(t, huma.TypeObject, got.Properties["metadata"].Type)
	assert.NotNil(t, got.Properties["metadata"].AdditionalProperties)
	assert.Empty(t, got.Properties["other"].Type)

	bare := &huma.Schema{}
	assert.Same(t, bare, resp.TransformSchema(nil, bare))
}
