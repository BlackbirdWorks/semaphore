package flagspec_test

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// TestNumbersBeyondInt64 holds the numbers that a variation can carry past 64 bits: an author's file that spells one as
// digits, as 1e20 or as 1.5e+20 reads as a float64 (as GO Feature Flag reads it), and what the JSON encoder writes for
// it (digits, up to 1e21) reads back to the same value, so the cache of a flag set never holds a file the relay refuses.
func TestNumbersBeyondInt64(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		format string
		number string
		want   any
	}{
		{"yaml digits", flagspec.FormatYAML, "150000000000000000000", 1.5e20},
		{"yaml exponent", flagspec.FormatYAML, "1e20", 1e20},
		{"yaml signed exponent", flagspec.FormatYAML, "1.5e+20", 1.5e20},
		{"json digits", flagspec.FormatJSON, "150000000000000000000", 1.5e20},
		{"json negative digits", flagspec.FormatJSON, "-150000000000000000000", -1.5e20},
		{"json exponent", flagspec.FormatJSON, "1e20", 1e20},
		{"json signed exponent", flagspec.FormatJSON, "1.5e+20", 1.5e20},
		{"json 2^64 as a float writes it", flagspec.FormatJSON, "18446744073709552000", 18446744073709551616.0},
		{"json largest float", flagspec.FormatJSON, "1.7976931348623157e308", math.MaxFloat64},
		{"json smallest float", flagspec.FormatJSON, "5e-324", math.SmallestNonzeroFloat64},
		{"json subnormal", flagspec.FormatJSON, "1e-320", 1e-320},
		{"json 2^63", flagspec.FormatJSON, "9223372036854775808", uint64(1 << 63)},
		{"json 2^64-1", flagspec.FormatJSON, "18446744073709551615", uint64(math.MaxUint64)},
		{"json 2^53+1", flagspec.FormatJSON, "9007199254740993", 9007199254740993},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			text := `{"a":{"variations":{"v":` + test.number + `},"defaultRule":{"variation":"v"}}}`
			if test.format == flagspec.FormatYAML {
				text = "a: {variations: {v: " + test.number + "}, defaultRule: {variation: v}}\n"
			}

			flags, _, err := flagspec.UnmarshalFlags([]byte(text), test.format)
			require.NoError(t, err)
			assert.Equal(t, test.want, flags["a"].Variations["v"])

			written, err := jsonkit.Marshal(flags)
			require.NoError(t, err)

			again, _, err := flagspec.UnmarshalFlags(written, flagspec.FormatJSON)
			require.NoError(t, err, "written: %s", written)
			assert.Equal(t, test.want, again["a"].Variations["v"])
		})
	}
}

// TestNumbersOutOfRange holds what stays refused: a number that is no float64 and an integer field beyond 64 bits.
func TestNumbersOutOfRange(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		text string
		want string
	}{
		{"digits a float rounds", `{"a":{"variations":{"v":123456789012345678901234567890},"defaultRule":{"variation":"v"}}}`, "integer out of range"},
		{"digits beyond float64", `{"a":{"variations":{"v":1` + zeros(400) + `},"defaultRule":{"variation":"v"}}}`, "integer out of range"},
		{"exponent beyond float64", `{"a":{"variations":{"v":1e999},"defaultRule":{"variation":"v"}}}`, "number out of range"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			_, _, err := flagspec.UnmarshalFlags([]byte(test.text), flagspec.FormatJSON)
			require.Error(t, err)
			assert.ErrorContains(t, err, test.want)
		})
	}
}

func zeros(count int) string {
	out := make([]byte, count)
	for i := range out {
		out[i] = '0'
	}

	return string(out)
}
