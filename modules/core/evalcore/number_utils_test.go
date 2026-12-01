package evalcore_test

import (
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
