package model_test

import (
	jsonv2 "encoding/json/v2"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

func TestOFREPEvaluateSuccessResponse_MarshalJSON(t *testing.T) {
	t.Parallel()

	const variantEmpty = "empty"

	tests := []struct {
		resp     model.OFREPEvaluateSuccessResponse
		name     string
		wantJSON string
	}{
		{
			name: "nil value omits value property",
			resp: model.OFREPEvaluateSuccessResponse{
				Key:      "disabled-flag",
				Reason:   flagdef.ReasonDisabled,
				Variant:  "SdkDefault",
				Value:    nil,
				Metadata: nil,
			},
			wantJSON: `{"key":"disabled-flag","reason":"DISABLED","variant":"SdkDefault"}`,
		},
		{
			name: "false boolean keeps value property",
			resp: model.OFREPEvaluateSuccessResponse{
				Key:      "bool-flag",
				Value:    false,
				Reason:   flagdef.ReasonStatic,
				Variant:  "off",
				Metadata: nil,
			},
			wantJSON: `{"key":"bool-flag","value":false,"reason":"STATIC","variant":"off"}`,
		},
		{
			name: "zero integer keeps value property",
			resp: model.OFREPEvaluateSuccessResponse{
				Key:      "int-flag",
				Value:    0,
				Reason:   flagdef.ReasonStatic,
				Variant:  "zero",
				Metadata: nil,
			},
			wantJSON: `{"key":"int-flag","value":0,"reason":"STATIC","variant":"zero"}`,
		},
		{
			name: "zero float keeps value property",
			resp: model.OFREPEvaluateSuccessResponse{
				Key:      "float-flag",
				Value:    0.0,
				Reason:   flagdef.ReasonStatic,
				Variant:  "zero",
				Metadata: nil,
			},
			wantJSON: `{"key":"float-flag","value":0,"reason":"STATIC","variant":"zero"}`,
		},
		{
			name: "empty string keeps value property",
			resp: model.OFREPEvaluateSuccessResponse{
				Key:      "str-flag",
				Value:    "",
				Reason:   flagdef.ReasonStatic,
				Variant:  variantEmpty,
				Metadata: nil,
			},
			wantJSON: `{"key":"str-flag","value":"","reason":"STATIC","variant":"empty"}`,
		},
		{
			name: "empty object keeps value property",
			resp: model.OFREPEvaluateSuccessResponse{
				Key:      "obj-flag",
				Value:    map[string]any{},
				Reason:   flagdef.ReasonStatic,
				Variant:  variantEmpty,
				Metadata: nil,
			},
			wantJSON: `{"key":"obj-flag","value":{},"reason":"STATIC","variant":"empty"}`,
		},
		{
			name: "empty slice keeps value property",
			resp: model.OFREPEvaluateSuccessResponse{
				Key:      "arr-flag",
				Value:    []any{},
				Reason:   flagdef.ReasonStatic,
				Variant:  variantEmpty,
				Metadata: nil,
			},
			wantJSON: `{"key":"arr-flag","value":[],"reason":"STATIC","variant":"empty"}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			raw, err := jsonv2.Marshal(tt.resp, jsonkit.Wire())
			require.NoError(t, err)
			assert.JSONEq(t, tt.wantJSON, string(raw))
		})
	}
}

func TestOFREPFlagBulkEvaluateSuccessResponse_MarshalJSON(t *testing.T) {
	t.Parallel()

	tests := []struct {
		resp     model.OFREPFlagBulkEvaluateSuccessResponse
		name     string
		wantJSON string
	}{
		{
			name: "disabled bulk item omits value property",
			resp: model.OFREPFlagBulkEvaluateSuccessResponse{
				Key:          "disabled-flag",
				Reason:       flagdef.ReasonDisabled,
				Value:        nil,
				Variant:      "",
				Metadata:     nil,
				ErrorCode:    "",
				ErrorDetails: "",
			},
			wantJSON: `{"key":"disabled-flag","reason":"DISABLED","variant":""}`,
		},
		{
			name: "error bulk item omits value property",
			resp: model.OFREPFlagBulkEvaluateSuccessResponse{
				Key:          "bucket-flag",
				Reason:       flagdef.ReasonError,
				ErrorCode:    flagdef.ErrorCodeTargetingKeyMissing,
				ErrorDetails: "Error: Empty targeting key",
				Value:        nil,
				Variant:      "",
				Metadata:     nil,
			},
			wantJSON: `{"key":"bucket-flag","reason":"ERROR","variant":"",` +
				`"errorCode":"TARGETING_KEY_MISSING","errorDetails":"Error: Empty targeting key"}`,
		},
		{
			name: "falsy value bulk item keeps value property",
			resp: model.OFREPFlagBulkEvaluateSuccessResponse{
				Key:          "bool-flag",
				Value:        false,
				Reason:       flagdef.ReasonStatic,
				Variant:      "off",
				Metadata:     nil,
				ErrorCode:    "",
				ErrorDetails: "",
			},
			wantJSON: `{"key":"bool-flag","value":false,"reason":"STATIC","variant":"off"}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			raw, err := jsonv2.Marshal(tt.resp, jsonkit.Wire())
			require.NoError(t, err)
			assert.JSONEq(t, tt.wantJSON, string(raw))
		})
	}
}

func TestOFREPCommonResponseError_Error(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		err  model.OFREPCommonResponseError
		want string
	}{
		{
			name: "formats error code and details",
			err: model.OFREPCommonResponseError{
				ErrorCode:    flagdef.ErrorCodeInvalidContext,
				ErrorDetails: "missing context",
				Reason:       "",
			},
			want: "[INVALID_CONTEXT] missing context",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.err.Error())
		})
	}
}

// A result whose value is a stored encoding is written with the bytes of the result that holds the value itself, the
// bulk item with its error fields too. The results are given by pointer: the encoder calls their streaming method only
// on a value that it can address.
func TestOFREPResponses_StoredValueSameBytes(t *testing.T) {
	t.Parallel()

	value := []any{map[string]any{"z": 1, "a": "<&>"}, nil, 1e21, "\u2028"}

	stored, err := flagstate.EncodeValue(value)
	require.NoError(t, err)

	single := func(v any) *model.OFREPEvaluateSuccessResponse {
		return &model.OFREPEvaluateSuccessResponse{
			Key: "k", Value: v, Reason: reasonStatic, Variant: "A", Metadata: map[string]any{"b": true, "a": 1},
		}
	}
	item := func(v any) model.OFREPFlagBulkEvaluateSuccessResponse {
		one := single(v)

		return model.OFREPFlagBulkEvaluateSuccessResponse{
			Key: one.Key, Value: one.Value, Reason: one.Reason, Variant: one.Variant,
			Metadata: map[string]any{"b": true, "a": 1}, ErrorCode: "CODE", ErrorDetails: "details",
		}
	}
	bulk := func(values ...any) *model.OFREPBulkEvaluateSuccessResponse {
		out := &model.OFREPBulkEvaluateSuccessResponse{
			Flags:        nil,
			EventStreams: nil,
		}
		for _, v := range values {
			out.Flags = append(out.Flags, item(v))
		}

		return out
	}

	tests := []struct {
		plain any
		store any
		name  string
	}{
		{name: "single", plain: single(value), store: single(stored)},
		{name: "bulk item with error fields", plain: new(item(value)), store: new(item(stored))},
		{name: "bulk answer", plain: bulk(value, 1), store: bulk(stored, 1)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			want, wantErr := jsonv2.Marshal(tt.plain, jsonkit.Wire())
			require.NoError(t, wantErr)

			got, gotErr := jsonv2.Marshal(tt.store, jsonkit.Wire())
			require.NoError(t, gotErr)

			assert.Equal(t, string(want), string(got))
		})
	}
}

// errBrokenWriter is the failure of the writer of a test.
var errBrokenWriter = errors.New("the writer is broken")

type brokenWriter struct{}

func (brokenWriter) Write([]byte) (int, error) { return 0, errBrokenWriter }

// A result that cannot be written is an error that names what was written, and not a short answer.
func TestOFREPEvaluateSuccessResponse_WriteFails(t *testing.T) {
	t.Parallel()

	stored, err := flagstate.EncodeValue("value")
	require.NoError(t, err)

	resp := &model.OFREPEvaluateSuccessResponse{Key: "k", Value: stored, Reason: "STATIC", Variant: "A", Metadata: nil}

	err = jsonv2.MarshalWrite(brokenWriter{}, resp, jsonkit.Wire())
	require.ErrorIs(t, err, errBrokenWriter)
}

func TestOFREPResponses_MarshalWireLine(t *testing.T) {
	t.Parallel()

	const (
		variantOff = "off"
		streamSSE  = "sse"
	)

	type unexportedStruct struct {
		x int //nolint:unused // non-exported field triggers marshal error
	}

	stored, err := flagstate.EncodeValue(map[string]any{"z": 1, "a": "<&>"})
	require.NoError(t, err)

	tests := []struct {
		target  any
		marshal func() ([]byte, error)
		name    string
		wantErr bool
	}{
		{
			name: "single unexported struct pointer",
			target: &model.OFREPEvaluateSuccessResponse{
				Key: "k0", Value: &unexportedStruct{}, Reason: reasonStatic, Variant: "on", Metadata: nil,
			},
			marshal: func() ([]byte, error) {
				return (&model.OFREPEvaluateSuccessResponse{
					Key: "k0", Value: &unexportedStruct{}, Reason: reasonStatic, Variant: "on", Metadata: nil,
				}).MarshalWireLine()
			},
			wantErr: true,
		},
		{
			name: "single success plain",
			target: &model.OFREPEvaluateSuccessResponse{
				Key: "k1", Value: false, Reason: reasonStatic, Variant: variantOff,
				Metadata: map[string]any{"b": 2, "a": "<x>"},
			},
			marshal: func() ([]byte, error) {
				return (&model.OFREPEvaluateSuccessResponse{
					Key: "k1", Value: false, Reason: reasonStatic, Variant: variantOff,
					Metadata: map[string]any{"b": 2, "a": "<x>"},
				}).MarshalWireLine()
			},
		},
		{
			name: "single success stored nil metadata",
			target: &model.OFREPEvaluateSuccessResponse{
				Key: "k2", Value: stored, Reason: reasonStatic, Variant: "on", Metadata: nil,
			},
			marshal: func() ([]byte, error) {
				return (&model.OFREPEvaluateSuccessResponse{
					Key: "k2", Value: stored, Reason: reasonStatic, Variant: "on", Metadata: nil,
				}).MarshalWireLine()
			},
		},
		{
			name: "single relay metadata all fields",
			target: &model.OFREPEvaluateRelayResponse{
				Key: "k3", Value: stored, Reason: "TARGETING_MATCH", Variant: "on",
				Metadata: &model.RelayMetadata{
					EvaluatedRuleName: "rule-1",
					LegacyCacheable:   true,
					Cacheable:         true,
					DefaultRule:       true,
					SegmentStatus:     model.SegmentStatusStale,
				},
			},
			marshal: func() ([]byte, error) {
				return (&model.OFREPEvaluateRelayResponse{
					Key: "k3", Value: stored, Reason: "TARGETING_MATCH", Variant: "on",
					Metadata: &model.RelayMetadata{
						EvaluatedRuleName: "rule-1",
						LegacyCacheable:   true,
						Cacheable:         true,
						DefaultRule:       true,
						SegmentStatus:     model.SegmentStatusStale,
					},
				}).MarshalWireLine()
			},
		},
		{
			name: "single relay default rule only",
			target: &model.OFREPEvaluateRelayResponse{
				Key: "k5", Value: stored, Reason: flagdef.ReasonTargetingMatch, Variant: variantOff,
				Metadata: &model.RelayMetadata{DefaultRule: true},
			},
			marshal: func() ([]byte, error) {
				return (&model.OFREPEvaluateRelayResponse{
					Key: "k5", Value: stored, Reason: flagdef.ReasonTargetingMatch, Variant: variantOff,
					Metadata: &model.RelayMetadata{DefaultRule: true},
				}).MarshalWireLine()
			},
		},
		{
			name: "single relay empty metadata",
			target: &model.OFREPEvaluateRelayResponse{
				Key: "k4", Value: nil, Reason: flagdef.ReasonDisabled, Variant: flagdef.VariationSDKDefault,
				Metadata: &model.RelayMetadata{},
			},
			marshal: func() ([]byte, error) {
				return (&model.OFREPEvaluateRelayResponse{
					Key: "k4", Value: nil, Reason: flagdef.ReasonDisabled, Variant: flagdef.VariationSDKDefault,
					Metadata: &model.RelayMetadata{},
				}).MarshalWireLine()
			},
		},
		{
			name: "bulk nil flags with eventStreams",
			target: &model.OFREPBulkEvaluateSuccessResponse{
				Flags: nil,
				EventStreams: []model.OFREPEventStream{
					{Type: streamSSE, URL: "https://relay.example/sse?k=1&b=2", InactivityDelaySec: 30},
					{Type: streamSSE, URL: "https://relay.example/sse2", InactivityDelaySec: 0},
				},
			},
			marshal: func() ([]byte, error) {
				return (&model.OFREPBulkEvaluateSuccessResponse{
					Flags: nil,
					EventStreams: []model.OFREPEventStream{
						{Type: streamSSE, URL: "https://relay.example/sse?k=1&b=2", InactivityDelaySec: 30},
						{Type: streamSSE, URL: "https://relay.example/sse2", InactivityDelaySec: 0},
					},
				}).MarshalWireLine()
			},
		},
		{
			name: "bulk mixed items",
			target: &model.OFREPBulkEvaluateSuccessResponse{
				Flags: []model.OFREPFlagBulkEvaluateSuccessResponse{
					{
						Key: "a", Value: stored, Reason: reasonStatic, Variant: "A",
						Metadata: map[string]any{"x": 1}, ErrorCode: "", ErrorDetails: "",
					},
					{
						Key: "b", Value: nil, Reason: flagdef.ReasonError, Variant: "",
						Metadata: nil, ErrorCode: "GENERAL", ErrorDetails: "oops",
					},
					{
						Key: "c", Value: 0, Reason: reasonStatic, Variant: "Z",
						Metadata: nil, ErrorCode: "", ErrorDetails: "",
					},
				},
				EventStreams: nil,
			},
			marshal: func() ([]byte, error) {
				return (&model.OFREPBulkEvaluateSuccessResponse{
					Flags: []model.OFREPFlagBulkEvaluateSuccessResponse{
						{
							Key: "a", Value: stored, Reason: reasonStatic, Variant: "A",
							Metadata: map[string]any{"x": 1}, ErrorCode: "", ErrorDetails: "",
						},
						{
							Key: "b", Value: nil, Reason: flagdef.ReasonError, Variant: "",
							Metadata: nil, ErrorCode: "GENERAL", ErrorDetails: "oops",
						},
						{
							Key: "c", Value: 0, Reason: reasonStatic, Variant: "Z",
							Metadata: nil, ErrorCode: "", ErrorDetails: "",
						},
					},
					EventStreams: nil,
				}).MarshalWireLine()
			},
		},
		{
			name: "invalid segment status errors",
			target: &model.OFREPEvaluateRelayResponse{
				Key: "bad", Value: true, Reason: reasonStatic, Variant: "A",
				Metadata: &model.RelayMetadata{SegmentStatus: model.SegmentStatus(99)},
			},
			marshal: func() ([]byte, error) {
				return (&model.OFREPEvaluateRelayResponse{
					Key: "bad", Value: true, Reason: reasonStatic, Variant: "A",
					Metadata: &model.RelayMetadata{SegmentStatus: model.SegmentStatus(99)},
				}).MarshalWireLine()
			},
			wantErr: true,
		},
		{
			name: "unheld encoded value errors",
			target: &model.OFREPEvaluateSuccessResponse{
				Key: "unheld", Value: flagstate.EncodedValue{}, Reason: reasonStatic, Variant: "A", Metadata: nil,
			},
			marshal: func() ([]byte, error) {
				return (&model.OFREPEvaluateSuccessResponse{
					Key: "unheld", Value: flagstate.EncodedValue{}, Reason: reasonStatic, Variant: "A", Metadata: nil,
				}).MarshalWireLine()
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			want, wantErr := jsonkit.MarshalWireLine(tt.target)
			got, gotErr := tt.marshal()

			if tt.wantErr {
				require.Error(t, wantErr)
				require.Error(t, gotErr)

				return
			}

			require.NoError(t, wantErr)
			require.NoError(t, gotErr)
			assert.Equal(t, string(want), string(got))
		})
	}
}
