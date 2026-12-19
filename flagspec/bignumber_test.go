package flagspec_test

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// TestNumbersBeyondInt64 holds the numbers that a variation can carry past 64 bits: an author's file that spells one
// as digits, as 1e20 or as 1.5e+20 reads as a float64 (as GO Feature Flag reads it), and what the JSON encoder writes
// for it (digits, up to 1e21) reads back to the same value.
func TestNumbersBeyondInt64(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want   any
		name   string
		format string
		number string
	}{
		{name: "yaml digits", format: flagspec.FormatYAML, number: "150000000000000000000", want: 1.5e20},
		{name: "yaml exponent", format: flagspec.FormatYAML, number: "1e20", want: 1e20},
		{name: "yaml signed exponent", format: flagspec.FormatYAML, number: "1.5e+20", want: 1.5e20},
		{name: "json digits", format: flagspec.FormatJSON, number: "150000000000000000000", want: 1.5e20},
		{name: "json negative digits", format: flagspec.FormatJSON, number: "-150000000000000000000", want: -1.5e20},
		{name: "json exponent", format: flagspec.FormatJSON, number: "1e20", want: 1e20},
		{name: "json signed exponent", format: flagspec.FormatJSON, number: "1.5e+20", want: 1.5e20},
		{
			name:   "json 2^64 as a float writes it",
			format: flagspec.FormatJSON,
			number: "18446744073709552000",
			want:   18446744073709551616.0,
		},
		{
			name:   "json largest float",
			format: flagspec.FormatJSON,
			number: "1.7976931348623157e308",
			want:   math.MaxFloat64,
		},
		{name: "json smallest float", format: flagspec.FormatJSON, number: "5e-324", want: math.SmallestNonzeroFloat64},
		{name: "json subnormal", format: flagspec.FormatJSON, number: "1e-320", want: 1e-320},
		{name: "json 2^63", format: flagspec.FormatJSON, number: "9223372036854775808", want: uint64(1 << 63)},
		{
			name:   "json 2^64-1",
			format: flagspec.FormatJSON,
			number: "18446744073709551615",
			want:   uint64(math.MaxUint64),
		},
		{name: "json 2^53+1", format: flagspec.FormatJSON, number: "9007199254740993", want: 9007199254740993},
		// GO Feature Flag reads an integer beyond 64 bits as the nearest float64 (issue #760)
		{name: "yaml 2^64", format: flagspec.FormatYAML, number: "18446744073709551616", want: 18446744073709551616.0},
		{name: "json 2^64", format: flagspec.FormatJSON, number: "18446744073709551616", want: 18446744073709551616.0},
		{name: "yaml below int64", format: flagspec.FormatYAML, number: "-9223372036854775809", want: -9223372036854775808.0},
		{name: "json below int64", format: flagspec.FormatJSON, number: "-9223372036854775809", want: -9223372036854775808.0},
		{name: "yaml 30 digits", format: flagspec.FormatYAML, number: "123456789012345678901234567890", want: 1.2345678901234568e29},
		{name: "json 30 digits", format: flagspec.FormatJSON, number: "123456789012345678901234567890", want: 1.2345678901234568e29},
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

// TestNumbersOutOfRange holds what stays refused: a number that is no float64 (GO Feature Flag refuses it too).
func TestNumbersOutOfRange(t *testing.T) {
	t.Parallel()

	const head, tail = `{"a":{"variations":{"v":`, `},"defaultRule":{"variation":"v"}}}`

	tests := []struct {
		name   string
		number string
		want   string
	}{
		{name: "digits beyond float64", number: "1" + zeros(400), want: "number out of range"},
		{name: "exponent beyond float64", number: "1e999", want: "number out of range"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			_, _, err := flagspec.UnmarshalFlags([]byte(head+test.number+tail), flagspec.FormatJSON)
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
