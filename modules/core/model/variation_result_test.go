package model_test

import (
	jsonv2 "encoding/json/v2"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/model"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

func TestVariationResultToJSONStr(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		result   any
		wantJSON string
	}{
		{
			name: "bool variation result with all fields",
			result: model.VariationResult[bool]{
				MetadataOwned: false,
				TrackEvents:   true,
				VariationType: flagdef.VariationSDKDefault,
				Failed:        false,
				Version:       fixtures.VersionOneZeroZero,
				Reason:        flagdef.ReasonDefault,
				ErrorCode:     flagdef.ErrorCodeGeneral,
				ErrorDetails:  "test error",
				Value:         true,
				Cacheable:     true,
				Metadata:      map[string]any{fixtures.MetadataKey: fixtures.MetadataValue},
				SegmentStatus: 0,
			},
			wantJSON: `{"trackEvents":true,"variationType":"SdkDefault","failed":false,"version":"1.0.0","reason":"DEFAULT` +
				`","errorCode":"GENERAL","errorDetails":"test error","value":true,"cacheable":true,"metadata":{"key":"value"` +
				`}}`,
		},
		{
			name: "string variation result",
			result: model.VariationResult[string]{
				MetadataOwned: false,
				TrackEvents:   false,
				VariationType: fixtures.VariationEnabled,
				Failed:        false,
				Version:       fixtures.VersionTwoZeroZero,
				Reason:        flagdef.ReasonTargetingMatch,
				ErrorCode:     flagdef.ErrorCodeFlagNotFound,
				Value:         "test-value",
				Cacheable:     false,
				ErrorDetails:  "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantJSON: `{"trackEvents":false,"variationType":"enabled","failed":false,"version":"2.0.0","reason":"TARGETING` +
				`_MATCH","errorCode":"FLAG_NOT_FOUND","value":"test-value","cacheable":false}`,
		},
		{
			name: "int variation result",
			result: model.VariationResult[int]{
				MetadataOwned: false,
				TrackEvents:   true,
				VariationType: fixtures.VariationDisabled,
				Failed:        true,
				Version:       "3.0.0",
				Reason:        flagdef.ReasonError,
				ErrorCode:     flagdef.ErrorCodeTypeMismatch,
				ErrorDetails:  "type error",
				Value:         42,
				Cacheable:     true,
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantJSON: `{"trackEvents":true,"variationType":"disabled","failed":true,"version":"3.0.0","reason":"ERROR","er` +
				`rorCode":"TYPE_MISMATCH","errorDetails":"type error","value":42,"cacheable":true}`,
		},
		{
			name: "float64 variation result",
			result: model.VariationResult[float64]{
				MetadataOwned: false,
				TrackEvents:   false,
				VariationType: flagdef.VariationSDKDefault,
				Failed:        false,
				Version:       "4.0.0",
				Reason:        flagdef.ReasonSplit,
				ErrorCode:     flagdef.ErrorCodeParseError,
				Value:         3.14,
				Cacheable:     false,
				ErrorDetails:  "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantJSON: `{"trackEvents":false,"variationType":"SdkDefault","failed":false,"version":"4.0.0","reason":"SPLIT"` +
				`,"errorCode":"PARSE_ERROR","value":3.14,"cacheable":false}`,
		},
		{
			name: "map variation result",
			result: model.VariationResult[map[string]any]{
				MetadataOwned: false,
				TrackEvents:   true,
				VariationType: fixtures.VariationEnabled,
				Failed:        false,
				Version:       "5.0.0",
				Reason:        flagdef.ReasonTargetingMatchSplit,
				ErrorCode:     flagdef.ErrorCodeInvalidContext,
				Value:         map[string]any{"nested": fixtures.MetadataValue, "number": 123},
				Cacheable:     true,
				Metadata:      map[string]any{"meta": "data"},
				ErrorDetails:  "",
				SegmentStatus: 0,
			},
			wantJSON: `{"trackEvents":true,"variationType":"enabled","failed":false,"version":"5.0.0","reason":"TARGETING_` +
				`MATCH_SPLIT","errorCode":"INVALID_CONTEXT","value":{"nested":"value","number":123},"cacheable":true,"metada` +
				`ta":{"meta":"data"}}`,
		},
		{
			name: "slice variation result",
			result: model.VariationResult[[]any]{
				MetadataOwned: false,
				TrackEvents:   false,
				VariationType: fixtures.VariationDisabled,
				Failed:        false,
				Version:       "6.0.0",
				Reason:        flagdef.ReasonStatic,
				ErrorCode:     flagdef.ErrorCodeTargetingKeyMissing,
				Value:         []any{"item1", "item2", 123},
				Cacheable:     true,
				ErrorDetails:  "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantJSON: `{"trackEvents":false,"variationType":"disabled","failed":false,"version":"6.0.0","reason":"STATIC",` +
				`"errorCode":"TARGETING_KEY_MISSING","value":["item1","item2",123],"cacheable":true}`,
		},
		{
			name: "variation result without optional fields",
			result: model.VariationResult[string]{
				MetadataOwned: false,
				TrackEvents:   true,
				VariationType: flagdef.VariationSDKDefault,
				Failed:        false,
				Version:       "",
				Reason:        flagdef.ReasonDisabled,
				ErrorCode:     flagdef.ErrorCodeProviderNotReady,
				Value:         "default",
				Cacheable:     false,
				ErrorDetails:  "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantJSON: `{"trackEvents":true,"variationType":"SdkDefault","failed":false,"version":"","reason":"DISABLED","e` +
				`rrorCode":"PROVIDER_NOT_READY","value":"default","cacheable":false}`,
		},
		{
			name: "variation result with empty metadata",
			result: model.VariationResult[bool]{
				MetadataOwned: false,
				TrackEvents:   true,
				VariationType: fixtures.VariationEnabled,
				Failed:        false,
				Version:       fixtures.VersionOneZeroZero,
				Reason:        flagdef.ReasonOffline,
				ErrorCode:     flagdef.ErrorFlagConfiguration,
				Value:         false,
				Cacheable:     true,
				Metadata:      map[string]any{},
				ErrorDetails:  "",
				SegmentStatus: 0,
			},
			wantJSON: `{"trackEvents":true,"variationType":"enabled","failed":false,"version":"1.0.0","reason":"OFFLINE","` +
				`errorCode":"FLAG_CONFIG","value":false,"cacheable":true}`,
		},
		{
			name: "variation result with unknown reason",
			result: model.VariationResult[int]{
				MetadataOwned: false,
				TrackEvents:   false,
				VariationType: flagdef.VariationSDKDefault,
				Failed:        true,
				Version:       fixtures.VersionOneZeroZero,
				Reason:        flagdef.ReasonUnknown,
				ErrorCode:     flagdef.ErrorCodeGeneral,
				Value:         0,
				Cacheable:     false,
				ErrorDetails:  "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantJSON: `{"trackEvents":false,"variationType":"SdkDefault","failed":true,"version":"1.0.0","reason":"UNKNOWN` +
				`","errorCode":"GENERAL","value":0,"cacheable":false}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var jsonStr string

			switch res := tt.result.(type) {
			case model.VariationResult[bool]:
				jsonStr = res.ToJSONStr()
			case model.VariationResult[string]:
				jsonStr = res.ToJSONStr()
			case model.VariationResult[int]:
				jsonStr = res.ToJSONStr()
			case model.VariationResult[float64]:
				jsonStr = res.ToJSONStr()
			case model.VariationResult[map[string]any]:
				jsonStr = res.ToJSONStr()
			case model.VariationResult[[]any]:
				jsonStr = res.ToJSONStr()
			}

			// Verify JSON is valid and matches expected
			var gotJSON map[string]any

			err := jsonv2.Unmarshal([]byte(jsonStr), &gotJSON, jsonkit.Lenient())
			require.NoError(t, err, "JSON should be valid")

			var wantJSON map[string]any

			err = jsonv2.Unmarshal([]byte(tt.wantJSON), &wantJSON, jsonkit.Lenient())
			require.NoError(t, err, "Expected JSON should be valid")

			assert.Equal(t, wantJSON, gotJSON, "JSON should match expected")
		})
	}
}

func TestVariationResultToJSONStr_MarshalError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		toJSON   func() string
		wantJSON string
	}{
		{
			name: "unmarshalable metadata",
			toJSON: func() string {
				return model.VariationResult[bool]{
					MetadataOwned: false,
					Metadata:      map[string]any{"bad": math.NaN()},
					TrackEvents:   false,
					VariationType: "",
					Failed:        false,
					Version:       "",
					Reason:        "",
					ErrorCode:     "",
					ErrorDetails:  "",
					Value:         false,
					Cacheable:     false,
					SegmentStatus: 0,
				}.ToJSONStr()
			},
			wantJSON: "",
		},
		{
			name: "unmarshalable float value",
			toJSON: func() string {
				return model.VariationResult[float64]{
					MetadataOwned: false,
					Value:         math.Inf(1),
					TrackEvents:   false,
					VariationType: "",
					Failed:        false,
					Version:       "",
					Reason:        "",
					ErrorCode:     "",
					ErrorDetails:  "",
					Cacheable:     false,
					Metadata:      nil,
					SegmentStatus: 0,
				}.ToJSONStr()
			},
			wantJSON: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.wantJSON, tt.toJSON())
		})
	}
}

func TestRawVarResultJSONSerialization(t *testing.T) {
	t.Parallel()

	tests := []struct {
		result   model.RawVarResult
		name     string
		wantJSON string
	}{
		{
			name: "raw var result with all fields",
			result: model.RawVarResult{
				MetadataOwned: false,
				TrackEvents:   true,
				VariationType: flagdef.VariationSDKDefault,
				Failed:        false,
				Version:       fixtures.VersionOneZeroZero,
				Reason:        flagdef.ReasonDefault,
				ErrorCode:     flagdef.ErrorCodeGeneral,
				ErrorDetails:  "test error",
				Value:         "test-value",
				Cacheable:     true,
				Metadata:      map[string]any{fixtures.MetadataKey: fixtures.MetadataValue},
				SegmentStatus: 0,
			},
			wantJSON: `{"trackEvents":true,"variationType":"SdkDefault","failed":false,"version":"1.0.0","reason":"DEFAULT` +
				`","errorCode":"GENERAL","errorDetails":"test error","value":"test-value","cacheable":true,"metadata":{"key"` +
				`:"value"}}`,
		},
		{
			name: "raw var result with bool value",
			result: model.RawVarResult{
				MetadataOwned: false,
				TrackEvents:   false,
				VariationType: fixtures.VariationEnabled,
				Failed:        false,
				Version:       fixtures.VersionTwoZeroZero,
				Reason:        flagdef.ReasonTargetingMatch,
				ErrorCode:     flagdef.ErrorCodeFlagNotFound,
				Value:         true,
				Cacheable:     false,
				ErrorDetails:  "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantJSON: `{"trackEvents":false,"variationType":"enabled","failed":false,"version":"2.0.0","reason":"TARGETING` +
				`_MATCH","errorCode":"FLAG_NOT_FOUND","value":true,"cacheable":false}`,
		},
		{
			name: "raw var result with int value",
			result: model.RawVarResult{
				MetadataOwned: false,
				TrackEvents:   true,
				VariationType: fixtures.VariationDisabled,
				Failed:        true,
				Version:       "3.0.0",
				Reason:        flagdef.ReasonError,
				ErrorCode:     flagdef.ErrorCodeTypeMismatch,
				ErrorDetails:  "type error",
				Value:         42,
				Cacheable:     true,
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantJSON: `{"trackEvents":true,"variationType":"disabled","failed":true,"version":"3.0.0","reason":"ERROR","er` +
				`rorCode":"TYPE_MISMATCH","errorDetails":"type error","value":42,"cacheable":true}`,
		},
		{
			name: "raw var result with float64 value",
			result: model.RawVarResult{
				MetadataOwned: false,
				TrackEvents:   false,
				VariationType: flagdef.VariationSDKDefault,
				Failed:        false,
				Version:       "4.0.0",
				Reason:        flagdef.ReasonSplit,
				ErrorCode:     flagdef.ErrorCodeParseError,
				Value:         3.14,
				Cacheable:     false,
				ErrorDetails:  "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantJSON: `{"trackEvents":false,"variationType":"SdkDefault","failed":false,"version":"4.0.0","reason":"SPLIT"` +
				`,"errorCode":"PARSE_ERROR","value":3.14,"cacheable":false}`,
		},
		{
			name: "raw var result with map value",
			result: model.RawVarResult{
				MetadataOwned: false,
				TrackEvents:   true,
				VariationType: fixtures.VariationEnabled,
				Failed:        false,
				Version:       "5.0.0",
				Reason:        flagdef.ReasonTargetingMatchSplit,
				ErrorCode:     flagdef.ErrorCodeInvalidContext,
				Value:         map[string]any{"nested": fixtures.MetadataValue, "number": 123},
				Cacheable:     true,
				Metadata:      map[string]any{"meta": "data"},
				ErrorDetails:  "",
				SegmentStatus: 0,
			},
			wantJSON: `{"trackEvents":true,"variationType":"enabled","failed":false,"version":"5.0.0","reason":"TARGETING_` +
				`MATCH_SPLIT","errorCode":"INVALID_CONTEXT","value":{"nested":"value","number":123},"cacheable":true,"metada` +
				`ta":{"meta":"data"}}`,
		},
		{
			name: "raw var result with slice value",
			result: model.RawVarResult{
				MetadataOwned: false,
				TrackEvents:   false,
				VariationType: fixtures.VariationDisabled,
				Failed:        false,
				Version:       "6.0.0",
				Reason:        flagdef.ReasonStatic,
				ErrorCode:     flagdef.ErrorCodeTargetingKeyMissing,
				Value:         []any{"item1", "item2", 123},
				Cacheable:     true,
				ErrorDetails:  "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantJSON: `{"trackEvents":false,"variationType":"disabled","failed":false,"version":"6.0.0","reason":"STATIC",` +
				`"errorCode":"TARGETING_KEY_MISSING","value":["item1","item2",123],"cacheable":true}`,
		},
		{
			name: "raw var result without optional fields",
			result: model.RawVarResult{
				MetadataOwned: false,
				TrackEvents:   true,
				VariationType: flagdef.VariationSDKDefault,
				Failed:        false,
				Version:       "",
				Reason:        flagdef.ReasonDisabled,
				ErrorCode:     flagdef.ErrorCodeProviderNotReady,
				Value:         "default",
				Cacheable:     false,
				ErrorDetails:  "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantJSON: `{"trackEvents":true,"variationType":"SdkDefault","failed":false,"version":"","reason":"DISABLED","e` +
				`rrorCode":"PROVIDER_NOT_READY","value":"default","cacheable":false}`,
		},
		{
			name: "raw var result with nil value",
			result: model.RawVarResult{
				MetadataOwned: false,
				TrackEvents:   false,
				VariationType: flagdef.VariationSDKDefault,
				Failed:        true,
				Version:       fixtures.VersionOneZeroZero,
				Reason:        flagdef.ReasonUnknown,
				ErrorCode:     flagdef.ErrorCodeGeneral,
				Value:         nil,
				Cacheable:     false,
				ErrorDetails:  "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantJSON: `{"trackEvents":false,"variationType":"SdkDefault","failed":true,"version":"1.0.0","reason":"UNKNOWN` +
				`","errorCode":"GENERAL","value":null,"cacheable":false}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// Test JSON serialization
			jsonBytes, err := jsonv2.Marshal(tt.result, jsonkit.Wire())
			require.NoError(t, err, "JSON marshaling should succeed")

			// Verify JSON matches expected
			var gotJSON map[string]any

			err = jsonv2.Unmarshal(jsonBytes, &gotJSON, jsonkit.Lenient())
			require.NoError(t, err, "JSON should be valid")

			var wantJSON map[string]any

			err = jsonv2.Unmarshal([]byte(tt.wantJSON), &wantJSON, jsonkit.Lenient())
			require.NoError(t, err, "Expected JSON should be valid")

			assert.Equal(t, wantJSON, gotJSON, "JSON should match expected")

			// Test JSON deserialization
			// Note: JSON unmarshaling converts numbers to float64, so we compare JSON strings instead
			var deserialized model.RawVarResult

			err = jsonv2.Unmarshal(jsonBytes, &deserialized, jsonkit.Lenient())
			require.NoError(t, err, "JSON unmarshaling should succeed")

			// Re-marshal both to compare JSON representation (handles float64 vs int conversion)
			deserializedJSON, err := jsonv2.Marshal(deserialized, jsonkit.Wire())
			require.NoError(t, err)

			originalJSON, err := jsonv2.Marshal(tt.result, jsonkit.Wire())
			require.NoError(t, err)

			assert.JSONEq(t, string(originalJSON), string(deserializedJSON), "Deserialized JSON should match original")
		})
	}
}

func TestVariationResultJSONDeserialization(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want    model.VariationResult[string]
		name    string
		jsonStr string
		wantErr bool
	}{
		{
			name: "deserialize valid JSON",
			jsonStr: `{"trackEvents":true,"variationType":"SdkDefault","failed":false,"version":"1.0.0","reason":"DEFAULT"` +
				`,"errorCode":"GENERAL","value":"test","cacheable":true}`,
			want: model.VariationResult[string]{
				MetadataOwned: false,
				TrackEvents:   true,
				VariationType: flagdef.VariationSDKDefault,
				Failed:        false,
				Version:       fixtures.VersionOneZeroZero,
				Reason:        flagdef.ReasonDefault,
				ErrorCode:     flagdef.ErrorCodeGeneral,
				Value:         "test",
				Cacheable:     true,
				ErrorDetails:  "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantErr: false,
		},
		{
			name: "deserialize JSON with metadata",
			jsonStr: `{"trackEvents":false,"variationType":"enabled","failed":false,"version":"2.0.0","reason":"TARGETING_` +
				`MATCH","errorCode":"FLAG_NOT_FOUND","value":"value","cacheable":false,"metadata":{"key":"value"}}`,
			want: model.VariationResult[string]{
				MetadataOwned: false,
				TrackEvents:   false,
				VariationType: fixtures.VariationEnabled,
				Failed:        false,
				Version:       fixtures.VersionTwoZeroZero,
				Reason:        flagdef.ReasonTargetingMatch,
				ErrorCode:     flagdef.ErrorCodeFlagNotFound,
				Value:         fixtures.MetadataValue,
				Cacheable:     false,
				Metadata:      map[string]any{fixtures.MetadataKey: fixtures.MetadataValue},
				ErrorDetails:  "",
				SegmentStatus: 0,
			},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var got model.VariationResult[string]

			err := jsonv2.Unmarshal([]byte(tt.jsonStr), &got, jsonkit.Lenient())
			if tt.wantErr {
				assert.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.want, got)
			}
		})
	}
}
