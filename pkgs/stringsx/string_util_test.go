package stringsx_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/pkgs/stringsx"
)

func TestStringToArray(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		input []string
		want  []string
	}{
		{
			name:  "single string with commas",
			input: []string{"a,b,c"},
			want:  []string{"a", "b", "c"},
		},
		{
			name:  "empty slice",
			input: []string{},
			want:  []string{},
		},
		{
			name:  "slice with one empty string",
			input: []string{""},
			want:  []string{""},
		},
		{
			name:  "slice with multiple elements (should split only first)",
			input: []string{"a,b", "c"},
			want:  []string{"a", "b"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			result := stringsx.StringToArray(tt.input)
			assert.Equal(t, tt.want, result, "StringToArray(%v)", tt.input)
		})
	}
}
