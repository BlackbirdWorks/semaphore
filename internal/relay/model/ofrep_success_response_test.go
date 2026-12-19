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
		name     string
		wantJSON string
		resp     model.OFREPFlagBulkEvaluateSuccessResponse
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
				Relay:        model.RelayMetadata{},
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
				Relay:        model.RelayMetadata{},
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
				Relay:        model.RelayMetadata{},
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
			Relay: model.RelayMetadata{},
		}
	}
	bulk := func(values ...any) *model.OFREPBulkEvaluateSuccessResponse {
		out := &model.OFREPBulkEvaluateSuccessResponse{
			Flags:        nil,
			EventStreams: nil,
			Source:       nil,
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
