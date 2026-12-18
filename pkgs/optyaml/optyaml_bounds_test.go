package optyaml_test

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/optyaml"
)

const (
	// wantTo2p53 is the message of the range from 0 to 2^53.
	wantTo2p53 = "expected a number from 0 to 9007199254740992"
	goSmall    = "Small"
	keyHuge    = "huge"
	keyShare   = "share"
	keySmall   = "small"
)

type wide struct {
	Huge  uint64
	Share float64
	Small float32
}

// An unsigned number is held to its range as the number it is (a uint64 is no longer taken for the largest int64),
// and a float is held to its range too.
func TestDecode_UnsignedAndFloatBounds(t *testing.T) {
	t.Parallel()

	bounded := optyaml.Policy{Bounds: map[string]optyaml.Range{
		"Huge":  {Min: 1, Max: 256},
		"Share": {Min: 0, Max: 1},
		goSmall: {Min: -2, Max: 2},
	}}
	maxBound := optyaml.Policy{Bounds: map[string]optyaml.Range{"Huge": {Min: 0, Max: math.MaxInt64}}}

	tests := []struct {
		raw     map[string]any
		policy  optyaml.Policy
		name    string
		wantErr string
		want    wide
	}{
		{
			name:   "a small uint64 inside the range",
			raw:    map[string]any{keyHuge: uint64(5)},
			policy: bounded,
			want:   wide{Huge: 5},
		},
		{name: "uint64 at the minimum", raw: map[string]any{keyHuge: uint64(1)}, policy: bounded, want: wide{Huge: 1}},
		{
			name:   "uint64 at the maximum",
			raw:    map[string]any{keyHuge: uint64(256)},
			policy: bounded,
			want:   wide{Huge: 256},
		},
		{
			name: "uint64 below", raw: map[string]any{keyHuge: uint64(0)}, policy: bounded,
			wantErr: "huge: invalid client setting: expected an integer from 1 to 256",
		},
		{
			name: "uint64 above", raw: map[string]any{keyHuge: uint64(257)}, policy: bounded,
			wantErr: "expected an integer from 1 to 256",
		},
		{name: "an int inside the range", raw: map[string]any{keyHuge: 5}, policy: bounded, want: wide{Huge: 5}},
		{
			name: "uint64 above int64 with the widest bound", raw: map[string]any{keyHuge: uint64(1) << 63},
			policy: maxBound, wantErr: "expected an integer from 0 to 9223372036854775807",
		},
		{
			name: "uint64 above int64 with a bound", raw: map[string]any{keyHuge: uint64(math.MaxUint64)},
			policy: bounded, wantErr: "expected an integer from 1 to 256",
		},
		{
			name: "uint64 above int64 with no bound", raw: map[string]any{keyHuge: uint64(1) << 63},
			want: wide{Huge: 1 << 63},
		},
		{name: "a small uint64 with no bound", raw: map[string]any{keyHuge: uint64(5)}, want: wide{Huge: 5}},
		{name: "float inside", raw: map[string]any{keyShare: 0.5}, policy: bounded, want: wide{Share: 0.5}},
		{name: "float at the minimum", raw: map[string]any{keyShare: 0.0}, policy: bounded, want: wide{}},
		{name: "float at the maximum", raw: map[string]any{keyShare: 1.0}, policy: bounded, want: wide{Share: 1}},
		{
			name: "float above", raw: map[string]any{keyShare: 1.5}, policy: bounded,
			wantErr: "share: invalid client setting: expected a number from 0 to 1",
		},
		{
			name:    "float below",
			raw:     map[string]any{keyShare: -0.5},
			policy:  bounded,
			wantErr: "expected a number from 0 to 1",
		},
		{
			name:    "an int above for a float",
			raw:     map[string]any{keyShare: 2},
			policy:  bounded,
			wantErr: "expected a number from 0 to 1",
		},
		{name: "float32 inside", raw: map[string]any{keySmall: -1.5}, policy: bounded, want: wide{Small: -1.5}},
		{
			name:    "float32 above",
			raw:     map[string]any{keySmall: 2.5},
			policy:  bounded,
			wantErr: "expected a number from -2 to 2",
		},
		{name: "float with no bound", raw: map[string]any{keyShare: 1e9}, want: wide{Share: 1e9}},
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

// A float is compared with the bounds exactly: an integer bound that a float cannot hold (math.MaxInt64 is 2^63 as a
// float) does not admit a value outside it, and a float32 field is held to its range as the value it stores.
func TestDecode_FloatBoundsExact(t *testing.T) {
	t.Parallel()

	const twoTo63 = float64(1 << 63)

	share := func(minimum, maximum int64) optyaml.Policy {
		return optyaml.Policy{Bounds: map[string]optyaml.Range{"Share": {Min: minimum, Max: maximum}}}
	}

	tests := []struct {
		raw     map[string]any
		policy  optyaml.Policy
		name    string
		wantErr string
		want    wide
	}{
		{
			name: "2^63 above the largest int64", raw: map[string]any{keyShare: twoTo63},
			policy: share(0, math.MaxInt64), wantErr: "expected a number from 0 to 9223372036854775807",
		},
		{
			name: "below 2^63 at the largest int64", raw: map[string]any{keyShare: float64(1 << 62)},
			policy: share(0, math.MaxInt64), want: wide{Share: float64(1 << 62)},
		},
		{
			name: "-2^63 at the smallest int64", raw: map[string]any{keyShare: -twoTo63},
			policy: share(math.MinInt64, 0), want: wide{Share: -twoTo63},
		},
		{
			name: "-2^63 below a minimum that a float rounds down", raw: map[string]any{keyShare: -twoTo63},
			policy: share(math.MinInt64+1, 0), wantErr: "expected a number from -9223372036854775807 to 0",
		},
		{
			name: "a fraction below the minimum", raw: map[string]any{keyShare: 0.5},
			policy: share(1, 3), wantErr: "expected a number from 1 to 3",
		},
		{
			name: "a float32 that rounds above the maximum", raw: map[string]any{keySmall: 16777219.0},
			policy:  optyaml.Policy{Bounds: map[string]optyaml.Range{goSmall: {Min: 0, Max: 16777219}}},
			wantErr: "expected a number from 0 to 16777219",
		},
		{
			name: "a float32 that stays inside", raw: map[string]any{keySmall: 16777218.0},
			policy: optyaml.Policy{Bounds: map[string]optyaml.Range{goSmall: {Min: 0, Max: 16777219}}},
			want:   wide{Small: 16777218},
		},
		{
			name: "int64 2^53+1 above a maximum of 2^53", raw: map[string]any{keyShare: int64(1<<53 + 1)},
			policy: share(0, 1<<53), wantErr: wantTo2p53,
		},
		{
			name: "int 2^53+1 above a maximum of 2^53", raw: map[string]any{keyShare: int(1<<53 + 1)},
			policy: share(0, 1<<53), wantErr: wantTo2p53,
		},
		{
			name: "int64 2^53 at a maximum of 2^53", raw: map[string]any{keyShare: int64(1 << 53)},
			policy: share(0, 1<<53), want: wide{Share: 1 << 53},
		},
		{
			name: "uint64 2^53+1 above a maximum of 2^53", raw: map[string]any{keyShare: uint64(1<<53 + 1)},
			policy: share(0, 1<<53), wantErr: wantTo2p53,
		},
		{
			name: "uint64 above the int64 range with a range", raw: map[string]any{keyShare: uint64(math.MaxInt64) + 2},
			policy: share(0, math.MaxInt64), wantErr: "expected a number from 0 to 9223372036854775807",
		},
		{
			name: "uint64 above the int64 range with no range", raw: map[string]any{keyShare: uint64(1 << 63)},
			want: wide{Share: twoTo63},
		},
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
