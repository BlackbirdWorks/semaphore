package optyaml_test

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/optyaml"
)

type timed struct {
	Free    time.Duration
	Bounded time.Duration
	Count   int
}

// FuzzDecodeDuration holds the duration and integer fields of a client section (text and numbers from the bootstrap
// file) to their range: a field with a range never takes a value outside it, whatever the text (negative, past the
// range of int64, a unit that does not exist, a number where text is wanted); a refusal is an error of the package
// and does not repeat the value; a field that is refused leaves the target as it was.
func FuzzDecodeDuration(f *testing.F) {
	for _, seed := range []string{
		"1s", "100ms", "1h", "24h", "24h0m0.000000001s", "0s", "0", "-1s", "-0", "+1s", "9223372036854775807ns",
		"9223372036854775808ns", "1e100h", "1.5s", ".5s", "5.s", "", " 1s", "1s ", "1d", "１s", "1µs", "1μs",
		"1h1m1s1ms1us1ns", "0.0000001ns",
	} {
		f.Add(seed, int64(0))
	}

	f.Add("1s", int64(-1))
	f.Add("1s", int64(9223372036854775807))
	f.Add("1s", int64(-9223372036854775808))

	policy := optyaml.Policy{Bounds: map[string]optyaml.Range{
		"Bounded": {Min: int64(time.Second), Max: int64(time.Hour)},
		"Count":   {Min: 1, Max: 64},
	}}

	f.Fuzz(func(t *testing.T, text string, count int64) {
		target := timed{Bounded: 5 * time.Second, Count: 3}
		before := target

		err := optyaml.Decode(&target, map[string]any{"bounded": text, "free": text, "count": count}, policy)
		if err != nil {
			require.ErrorIs(t, err, optyaml.ErrSetting)
			assert.Equal(t, before, target, "a refused section changed the target")

			if len(text) > 3 {
				assert.NotContains(t, err.Error(), text, "the error repeats the value")
			}

			return
		}

		assert.GreaterOrEqual(t, target.Bounded, time.Second, "duration %q", text)
		assert.LessOrEqual(t, target.Bounded, time.Hour, "duration %q", text)
		assert.GreaterOrEqual(t, target.Count, 1)
		assert.LessOrEqual(t, target.Count, 64)

		parsed, parseErr := time.ParseDuration(text)
		require.NoError(t, parseErr)
		assert.Equal(t, parsed, target.Bounded)
		assert.Equal(t, parsed, target.Free)
		assert.False(t, strings.HasPrefix(text, "-") && parsed != 0, "a negative duration %q is accepted", text)
	})
}
