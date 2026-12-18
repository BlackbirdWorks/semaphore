package evalcore_test

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
)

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
