package flagstate_test

import (
	jsonv2 "encoding/json/v2"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

func TestEncodeValue(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		value   any
		want    string
		wantErr bool
	}{
		{
			name:  "object with sorted keys",
			value: map[string]any{"b": 1, "a": []any{true, nil}},
			want:  `{"a":[true,null],"b":1}`,
		},
		{name: "array", value: []any{"x", 1.5, map[string]any{}}, want: `["x",1.5,{}]`},
		{name: "html and line separators", value: []any{"<>&\u2028\u2029"}, want: `["\u003c\u003e\u0026\u2028\u2029"]`},
		{
			name:  "numbers",
			value: []any{1e21, 1e-7, math.Copysign(0, -1), 100.0, 9007199254740993},
			want:  `[1e+21,1e-7,-0,100,9007199254740993]`,
		},
		{name: "empty object", value: map[string]any{}, want: `{}`},
		{name: "not a number", value: []any{math.NaN()}, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			encoded, err := flagstate.EncodeValue(tt.value)
			if tt.wantErr {
				require.Error(t, err)
				assert.False(t, encoded.Held())
				assert.Zero(t, encoded.Len())

				return
			}

			require.NoError(t, err)

			got, err := encoded.MarshalJSON()
			require.NoError(t, err)
			assert.Equal(t, tt.want, string(got))
			assert.True(t, encoded.Held())
			assert.Equal(t, len(tt.want), encoded.Len())

			// what the encoder writes for the value, and for the stored bytes in its place
			direct, err := jsonv2.Marshal(tt.value, jsonkit.Wire())
			require.NoError(t, err)

			spliced, err := jsonv2.Marshal(map[string]any{"value": encoded}, jsonkit.Wire())
			require.NoError(t, err)
			assert.JSONEq(t, `{"value":`+string(direct)+`}`, string(spliced))
			assert.Equal(t, `{"value":`+string(direct)+`}`, string(spliced))
		})
	}
}

func TestEncodedValue_Zero(t *testing.T) {
	t.Parallel()

	var zero flagstate.EncodedValue

	got, err := zero.MarshalJSON()
	require.ErrorIs(t, err, flagstate.ErrNoEncoding)
	assert.Empty(t, got)
	assert.False(t, zero.Held())
	assert.Zero(t, zero.Len())
}
