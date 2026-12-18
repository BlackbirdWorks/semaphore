package optyaml_test

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/optyaml"
)

type wide struct {
	Big   uint64
	Ratio float64
	Small float32
}

// An unsigned number is held to its range as the number it is (a uint64 is no longer taken for the largest int64),
// and a float is held to its range too.
func TestDecode_UnsignedAndFloatBounds(t *testing.T) {
	t.Parallel()

	bounded := optyaml.Policy{Bounds: map[string]optyaml.Range{
		"Big":   {Min: 1, Max: 256},
		"Ratio": {Min: 0, Max: 1},
		"Small": {Min: -2, Max: 2},
	}}
	maxBound := optyaml.Policy{Bounds: map[string]optyaml.Range{"Big": {Min: 0, Max: math.MaxInt64}}}

	tests := []struct {
		raw     map[string]any
		policy  optyaml.Policy
		name    string
		wantErr string
		want    wide
	}{
		{name: "a small uint64 inside the range", raw: map[string]any{"big": uint64(5)}, policy: bounded, want: wide{Big: 5}},
		{name: "uint64 at the minimum", raw: map[string]any{"big": uint64(1)}, policy: bounded, want: wide{Big: 1}},
		{name: "uint64 at the maximum", raw: map[string]any{"big": uint64(256)}, policy: bounded, want: wide{Big: 256}},
		{
			name: "uint64 below", raw: map[string]any{"big": uint64(0)}, policy: bounded,
			wantErr: "big: invalid client setting: expected an integer from 1 to 256",
		},
		{
			name: "uint64 above", raw: map[string]any{"big": uint64(257)}, policy: bounded,
			wantErr: "expected an integer from 1 to 256",
		},
		{name: "an int inside the range", raw: map[string]any{"big": 5}, policy: bounded, want: wide{Big: 5}},
		{
			name: "uint64 above int64 with the widest bound", raw: map[string]any{"big": uint64(1) << 63},
			policy: maxBound, wantErr: "expected an integer from 0 to 9223372036854775807",
		},
		{
			name: "uint64 above int64 with a bound", raw: map[string]any{"big": uint64(math.MaxUint64)},
			policy: bounded, wantErr: "expected an integer from 1 to 256",
		},
		{
			name: "uint64 above int64 with no bound", raw: map[string]any{"big": uint64(1) << 63},
			want: wide{Big: 1 << 63},
		},
		{name: "a small uint64 with no bound", raw: map[string]any{"big": uint64(5)}, want: wide{Big: 5}},
		{name: "float inside", raw: map[string]any{"ratio": 0.5}, policy: bounded, want: wide{Ratio: 0.5}},
		{name: "float at the minimum", raw: map[string]any{"ratio": 0.0}, policy: bounded, want: wide{}},
		{name: "float at the maximum", raw: map[string]any{"ratio": 1.0}, policy: bounded, want: wide{Ratio: 1}},
		{
			name: "float above", raw: map[string]any{"ratio": 1.5}, policy: bounded,
			wantErr: "ratio: invalid client setting: expected a number from 0 to 1",
		},
		{name: "float below", raw: map[string]any{"ratio": -0.5}, policy: bounded, wantErr: "expected a number from 0 to 1"},
		{name: "an int above for a float", raw: map[string]any{"ratio": 2}, policy: bounded, wantErr: "expected a number from 0 to 1"},
		{name: "float32 inside", raw: map[string]any{"small": -1.5}, policy: bounded, want: wide{Small: -1.5}},
		{name: "float32 above", raw: map[string]any{"small": 2.5}, policy: bounded, wantErr: "expected a number from -2 to 2"},
		{name: "float with no bound", raw: map[string]any{"ratio": 1e9}, want: wide{Ratio: 1e9}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var got wide

			err := optyaml.Decode(&got, tt.raw, tt.policy)
			if tt.wantErr != "" {
				require.ErrorIs(t, err, optyaml.ErrSetting)
				require.ErrorContains(t, err, tt.wantErr)
				assert.Zero(t, got)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}
