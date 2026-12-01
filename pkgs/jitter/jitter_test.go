package jitter_test

import (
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
