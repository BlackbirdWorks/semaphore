package jitter_test

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/pkgs/jitter"
)

func TestFraction(t *testing.T) {
	t.Parallel()

	const draws = 1000

	seen := map[float64]bool{}

	for range draws {
		value := jitter.Fraction()

		assert.GreaterOrEqual(t, value, 0.0)
		assert.Less(t, value, 1.0)

		seen[value] = true
	}

	assert.Greater(t, len(seen), draws/2, "the draws are not one repeated value")
}

func TestClamp(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		value float64
		want  float64
	}{
		{name: "negative", value: -1, want: 0},
		{name: "inside", value: 0.25, want: 0.25},
		{name: "one", value: 1, want: math.Nextafter(1, 0)},
		{name: "above one", value: 7, want: math.Nextafter(1, 0)},
		{name: "NaN", value: math.NaN(), want: 0},
		{name: "infinity", value: math.Inf(1), want: math.Nextafter(1, 0)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.InDelta(t, tt.want, jitter.Clamp(tt.value), 0)
		})
	}
}
