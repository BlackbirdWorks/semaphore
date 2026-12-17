package model_test

import (
	jsonv2 "encoding/json/v2"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// Every combination of the five keys of the relay encodes to the bytes of the map that holds the same keys, and a
// result with none of them has no "metadata" member, as a result with no metadata map has none.
const reasonStatic = "STATIC"

// Every combination of the five keys is checked against the encoding of the equivalent map.
func TestRelayMetadata_SameBytesAsMap(t *testing.T) {
	t.Parallel()

	const (
		ruleName = "rule-a"
		status   = model.SegmentStatusStale
	)

	for combo := range 32 {
		meta := model.RelayMetadata{
			EvaluatedRuleName: "",
			LegacyCacheable:   combo&2 != 0,
			Cacheable:         combo&4 != 0,
			DefaultRule:       combo&16 != 0,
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

		if meta.DefaultRule {
			asMap["semaphore_defaultRule"] = true
		}

		if combo&8 != 0 {
			meta.SegmentStatus = status
			asMap["semaphore_segmentStatus"] = "STALE"
		}

		t.Run(strconv.Itoa(combo), func(t *testing.T) {
			t.Parallel()

			typed := &model.OFREPEvaluateRelayResponse{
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

// A stored value goes through the streaming writer of each result type, which leaves out an empty metadata and writes
// the others.
func TestOFREPEvaluateResponses_StoredValueMetadata(t *testing.T) {
	t.Parallel()

	const bare = `{"key":"k","value":1,"reason":"STATIC","variant":"A"}`

	stored, err := flagstate.EncodeValue(1)
	require.NoError(t, err)

	relay := func(meta *model.RelayMetadata) any {
		return &model.OFREPEvaluateRelayResponse{
			Key: "k", Value: stored, Reason: reasonStatic, Variant: "A", Metadata: meta,
		}
	}
	mapped := func(meta map[string]any) any {
		return &model.OFREPEvaluateSuccessResponse{
			Key: "k", Value: stored, Reason: reasonStatic, Variant: "A", Metadata: meta,
		}
	}

	tests := []struct {
		response any
		name     string
		want     string
	}{
		{name: "relay nil", response: relay(nil), want: bare},
		{name: "relay no key set", response: relay(&model.RelayMetadata{}), want: bare},
		{name: "map nil", response: mapped(nil), want: bare},
		{name: "map empty", response: mapped(map[string]any{}), want: bare},
		{
			name: "relay keys", response: relay(&model.RelayMetadata{Cacheable: true}),
			want: `{"key":"k","value":1,"reason":"STATIC","variant":"A","metadata":{"semaphore_cacheable":true}}`,
		},
		{
			name: "map keys", response: mapped(map[string]any{"semaphore_cacheable": true}),
			want: `{"key":"k","value":1,"reason":"STATIC","variant":"A","metadata":{"semaphore_cacheable":true}}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			body, marshalErr := jsonv2.Marshal(tt.response, jsonkit.Wire())
			require.NoError(t, marshalErr)
			assert.JSONEq(t, tt.want, string(body))
		})
	}
}

// A bulk item that holds its relay keys as fields encodes to the bytes of the item that holds them as a map.
func TestBulkItem_RelayKeysSameBytesAsMap(t *testing.T) {
	t.Parallel()

	for combo := range 8 {
		item := model.OFREPFlagBulkEvaluateSuccessResponse{
			Key: "k", Reason: reasonStatic, Variant: "v", Value: nil, Metadata: nil, ErrorCode: "", ErrorDetails: "",
			Relay: model.RelayMetadata{},
		}
		asMap := map[string]any{}

		if combo&1 != 0 {
			item.Relay.EvaluatedRuleName = "rule-a"
			asMap["evaluatedRuleName"] = "rule-a"
		}

		if combo&2 != 0 {
			item.Relay.DefaultRule = true
			asMap["semaphore_defaultRule"] = true
		}

		if combo&4 != 0 {
			item.Relay.SegmentStatus = model.SegmentStatusStoreError
			asMap["semaphore_segmentStatus"] = "STORE_ERROR"
		}

		want := model.OFREPFlagBulkEvaluateSuccessResponse{
			Key: "k", Reason: reasonStatic, Variant: "v", Value: nil, Metadata: asMap, ErrorCode: "",
			ErrorDetails: "", Relay: model.RelayMetadata{},
		}

		got, err := jsonv2.Marshal(&item, jsonkit.Wire())
		require.NoError(t, err)

		wantBytes, err := jsonv2.Marshal(&want, jsonkit.Wire())
		require.NoError(t, err)

		assert.JSONEq(t, string(wantBytes), string(got), "combo %d", combo)
		assert.Equal(t, string(wantBytes), string(got), "combo %d", combo)
	}
}
