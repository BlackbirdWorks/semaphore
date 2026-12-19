package flagspec_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
)

const (
	aboveUint64   = "18446744073709551616"
	belowInt64    = "-9223372036854775809"
	thirtyDigitsN = "123456789012345678901234567890"
)

// TestBigIntegersInEveryPosition reads an integer that no 64 bit type holds in a variation value, in a metadata value
// and in the percentage of a rule, as GO Feature Flag reads it: the nearest float64, and the other flags of the file
// load too (issue #760).
func TestBigIntegersInEveryPosition(t *testing.T) {
	t.Parallel()

	numbers := []struct {
		name   string
		digits string
		want   float64
	}{
		{"above uint64", aboveUint64, 18446744073709551616.0},
		{"below int64", belowInt64, -9223372036854775808.0},
		{"thirty digits", thirtyDigitsN, 1.2345678901234568e29},
	}

	for _, number := range numbers {
		t.Run(number.name+" json", func(t *testing.T) {
			t.Parallel()

			text := `{"a":{"variations":{"v":` + number.digits + `,"w":1},"metadata":{"n":` + number.digits + `},` +
				`"targeting":[{"query":"a eq 1","percentage":{"v":` + number.digits + `,"w":1}}],` +
				`"defaultRule":{"variation":"w"}},` +
				`"b":{"variations":{"x":1,"y":2},"defaultRule":{"variation":"x"}}}`

			flags, _, err := flagspec.UnmarshalFlags([]byte(text), flagspec.FormatJSON)
			require.NoError(t, err)
			assertBig(t, flags, number.want)
		})

		t.Run(number.name+" yaml", func(t *testing.T) {
			t.Parallel()

			text := "a:\n  variations: {v: " + number.digits + ", w: 1}\n  metadata: {n: " + number.digits + "}\n" +
				"  targeting:\n    - query: a eq 1\n      percentage: {v: " + number.digits + ", w: 1}\n" +
				"  defaultRule: {variation: w}\n" +
				"b:\n  variations: {x: 1, y: 2}\n  defaultRule: {variation: x}\n"

			flags, _, err := flagspec.UnmarshalFlags([]byte(text), flagspec.FormatYAML)
			require.NoError(t, err)
			assertBig(t, flags, number.want)
		})
	}
}

func assertBig(t *testing.T, flags flagspec.Flags, want float64) {
	t.Helper()

	require.Len(t, flags, 2)
	assert.InDelta(t, want, flags["a"].Variations["v"], 0)
	assert.InDelta(t, want, flags["a"].Metadata["n"], 0)
	assert.InDelta(t, want, flags["a"].Targeting[0].Percentage["v"], 0)
	assert.Contains(t, flags, "b")
}
