package evalcore_test

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
)

func TestAsInt(t *testing.T) {
	t.Parallel()

	tests := []struct {
		value  any
		name   string
		want   int
		wantOK bool
	}{
		{name: "NaN", value: math.NaN()},
		{name: "+Inf", value: math.Inf(1)},
		{name: "-Inf", value: math.Inf(-1)},
		{name: "1e30", value: 1e30},
		{name: "-1e30", value: -1e30},
		{name: "2^63", value: 0x1p63},
		{name: "largest float below 2^63", value: math.Nextafter(0x1p63, 0), want: 1<<63 - 1<<10, wantOK: true},
		{name: "-2^63", value: -0x1p63, want: math.MinInt, wantOK: true},
		{name: "float below -2^63", value: math.Nextafter(-0x1p63, math.Inf(-1))},
		{name: "3.0", value: 3.0, want: 3, wantOK: true},
		{name: "3.7 loses its fraction", value: 3.7, want: 3, wantOK: true},
		{name: "-3.7 loses its fraction", value: -3.7, want: -3, wantOK: true},
		{name: "-0.0", value: math.Copysign(0, -1), want: 0, wantOK: true},
		{name: "float32 3.0", value: float32(3), want: 3, wantOK: true},
		{name: "float32 +Inf", value: float32(math.Inf(1))},
		{name: "float32 NaN", value: float32(math.NaN())},
		{name: "float32 1e30", value: float32(1e30)},
		{name: "uint64 above MaxInt64", value: uint64(math.MaxUint64)},
		{name: "uint64 MaxInt64", value: uint64(math.MaxInt64), want: math.MaxInt64, wantOK: true},
		{name: "int64 7", value: int64(7), want: 7, wantOK: true},
		{name: "a string", value: "7"},
		{name: "nil", value: nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, ok := evalcore.AsInt(tt.value)
			assert.Equal(t, tt.wantOK, ok)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestIsIntegral(t *testing.T) {
	t.Parallel()

	type args struct {
		val float64
	}

	tests := []struct {
		name string
		args args
		want bool
	}{
		{
			name: "1.0 is an integer",
			args: args{
				val: 1.0,
			},
			want: true,
		},
		{name: "2^53 is an integer", args: args{val: 0x1p53}, want: true},
		{name: "-2^63 is an integer", args: args{val: -0x1p63}, want: true},
		{name: "2^63 is not an integer an int holds", args: args{val: 0x1p63}, want: false},
		{name: "the largest float below 2^63 is an integer", args: args{val: math.Nextafter(0x1p63, 0)}, want: true},
		{name: "below -2^63 is not", args: args{val: math.Nextafter(-0x1p63, math.Inf(-1))}, want: false},
		{name: "NaN is not", args: args{val: math.NaN()}, want: false},
		{name: "+Inf is not", args: args{val: math.Inf(1)}, want: false},
		{name: "-Inf is not", args: args{val: math.Inf(-1)}, want: false},
		// check that 1.1 is not an integer
		{
			name: "1.1 is not an integer",
			args: args{
				val: 1.1,
			},
			want: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equalf(t, tt.want, evalcore.IsIntegral(tt.args.val), "IsIntegral(%v)", tt.args.val)
		})
	}
}
