package flagstate_test

import (
	jsonv2 "encoding/json/v2"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// A state whose value is a stored encoding is written with the bytes of the state that holds the value itself: the
// same fields, order and escaping, whatever the optional fields hold.
func TestFlagState_MarshalJSONTo_SameBytesAsTheValue(t *testing.T) {
	t.Parallel()

	value := map[string]any{"b": []any{1.5, "<&>", nil}, "a": map[string]any{"deep": true}, "n": 9007199254740993}

	tests := []struct {
		name  string
		state flagstate.FlagState
	}{
		{name: "empty fields", state: flagstate.FlagState{
			Value:         nil,
			Timestamp:     0,
			VariationType: "",
			TrackEvents:   false,
			Failed:        false,
			ErrorCode:     "",
			ErrorDetails:  "",
			Reason:        "",
			Metadata:      nil,
			SegmentStatus: 0,
		}},
		{
			name: "every field",
			state: flagstate.FlagState{
				Timestamp: 1700000000, VariationType: "A", TrackEvents: true, ErrorDetails: "details <x>",
				Reason: "TARGETING_MATCH", Metadata: map[string]any{"z": 1, "a": "<b>"},
				Value:         nil,
				Failed:        false,
				ErrorCode:     "",
				SegmentStatus: 0,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stored, err := flagstate.EncodeValue(value)
			require.NoError(t, err)

			// the all flags answer is what reaches the streaming writer (a plain map of states does not); a second
			// flag with a scalar value sits beside the stored one, and sorts after it
			plain := flagstate.NewAllFlags()
			spliced := flagstate.NewAllFlags()

			for _, key := range []string{"flag", "other"} {
				state := tt.state
				state.Value = value

				if key == "other" {
					state.Value = "x"
				}

				plain.AddFlag(key, &state)

				if key == "flag" {
					state.Value = stored
				}

				spliced.AddFlag(key, &state)
			}

			want, err := jsonv2.Marshal(plain, jsonkit.Wire())
			require.NoError(t, err)

			got, err := jsonv2.Marshal(spliced, jsonkit.Wire())
			require.NoError(t, err)

			assert.JSONEq(t, string(want), string(got))
			assert.Equal(t, string(want), string(got), "the bytes, not only the content")
			assert.Contains(
				t,
				string(got),
				`"flags":{"flag":{"value":{"a":{"deep":true},"b":[1.5,"\u003c\u0026\u003e",null]`,
			)
		})
	}
}

// A state that holds no stored encoding is encoded as it always was, an unusable one included.
func TestFlagState_MarshalJSONTo_OtherStatesAreUnchanged(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		value any
		want  string
	}{
		{name: "scalar", value: "x", want: `{"value":"x","timestamp":0,"variationType":"","trackEvents":false,` +
			`"errorCode":"","reason":""}` + "\n"},
		{name: "nil", value: nil, want: `{"value":null,"timestamp":0,"variationType":"","trackEvents":false,` +
			`"errorCode":"","reason":""}` + "\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := jsonv2.Marshal(flagstate.FlagState{
				Value:         tt.value,
				Timestamp:     0,
				VariationType: "",
				TrackEvents:   false,
				Failed:        false,
				ErrorCode:     "",
				ErrorDetails:  "",
				Reason:        "",
				Metadata:      nil,
				SegmentStatus: 0,
			}, jsonkit.Wire())
			require.NoError(t, err)
			assert.JSONEq(t, tt.want, string(got))
		})
	}

	_, err := jsonv2.Marshal(flagstate.FlagState{
		Value:         flagstate.EncodedValue{},
		Timestamp:     0,
		VariationType: "",
		TrackEvents:   false,
		Failed:        false,
		ErrorCode:     "",
		ErrorDetails:  "",
		Reason:        "",
		Metadata:      nil,
		SegmentStatus: 0,
	}, jsonkit.Wire())
	require.ErrorIs(t, err, flagstate.ErrNoEncoding, "the zero encoding is still refused, as before")
}

// The raw bytes of a stored encoding cannot be extended in place: nothing appended to them reaches the stored bytes.
func TestEncodedValue_RawCannotBeAppendedInPlace(t *testing.T) {
	t.Parallel()

	stored, err := flagstate.EncodeValue(map[string]any{"a": 1})
	require.NoError(t, err)

	raw := stored.Raw()
	require.Equal(t, `{"a":1}`, string(raw))
	assert.Equal(t, len(raw), cap(raw), "no spare capacity to append into")

	_ = append(raw, "XXXX"...)

	assert.Equal(t, `{"a":1}`, string(stored.Raw()))
}
