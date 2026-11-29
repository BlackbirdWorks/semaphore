package flagstate_test

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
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
		{name: "empty fields", state: flagstate.FlagState{}},
		{
			name: "every field",
			state: flagstate.FlagState{
				Timestamp: 1700000000, VariationType: "A", TrackEvents: true, ErrorDetails: "details <x>",
				Reason: "TARGETING_MATCH", Metadata: map[string]any{"z": 1, "a": "<b>"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stored, err := flagstate.EncodeValue(value)
			require.NoError(t, err)

			plain := tt.state
			plain.Value = value

			spliced := tt.state
			spliced.Value = stored

			want, err := json.Marshal(map[string]flagstate.FlagState{"flag": plain})
			require.NoError(t, err)

			got, err := json.Marshal(map[string]flagstate.FlagState{"flag": spliced})
			require.NoError(t, err)

			assert.JSONEq(t, string(want), string(got))
			assert.Equal(t, string(want), string(got), "the bytes, not only the content")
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

			got, err := json.Marshal(flagstate.FlagState{Value: tt.value})
			require.NoError(t, err)
			assert.JSONEq(t, tt.want, string(got))
		})
	}

	_, err := json.Marshal(flagstate.FlagState{Value: flagstate.EncodedValue{}})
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
