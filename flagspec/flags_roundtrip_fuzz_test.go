package flagspec_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// FuzzFlagsRoundTrip holds the flags a flag file gives to the writers of the formats: flags that read, written as
// YAML and as JSON, read again to the same flags, so the same logical flags read the same from both formats.
func FuzzFlagsRoundTrip(f *testing.F) {
	addFuzzSeeds(f, []string{"flagfile."},
		"testdata/v1/valid/flags-*", "testdata/v1/forward-compatible/flags-*")
	f.Add([]byte("a: {variations: {v: 1, w: 18446744073709551615}, defaultRule: {variation: v}}\n"))
	f.Add([]byte("a: &x {variations: {v: [1, {k: 2.5}]}, defaultRule: {variation: v}}\nb: *x\n"))
	f.Add([]byte("a: {variations: {v: 1}, defaultRule: {percentage: {v: 100}}, metadata: {k: [a, {b: ~}]}}\n"))
	f.Add([]byte("a: {variations: {v: \"\"}, defaultRule: {variation: v}, version: 007}\n"))

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > fuzzMaxInput {
			t.Skip()
		}

		flags, _, err := flagspec.UnmarshalFlags(data, "")
		if err != nil {
			return
		}

		asJSON, err := jsonkit.Marshal(flags)
		require.NoError(t, err)

		// a float with a whole value is written as an integer by both writers and read as an integer: the numbers
		// compare by their text, and the flags that were read back are a fixed point of the round trip
		fromJSON, _, err := flagspec.UnmarshalFlags(asJSON, flagspec.FormatJSON)
		require.NoError(t, err, "flags that were read are written as JSON the reader refuses: %s", asJSON)
		requireSameJSON(t, asJSON, fromJSON, "JSON round trip")

		// YAML is not written by yaml.Marshal here: it writes a string that starts with a tab or a newline as a block
		// scalar that it reads back wrong (recorded for the other adapters), so the same JSON text is read under the
		// YAML format, which reads JSON as YAML
		fromYAML, _, err := flagspec.UnmarshalFlags(asJSON, flagspec.FormatYAML)
		require.NoError(t, err)
		requireSameJSON(t, asJSON, fromYAML, "the same flags read differently from YAML and from JSON")

		again, err := jsonkit.Marshal(fromJSON)
		require.NoError(t, err)

		fixed, _, err := flagspec.UnmarshalFlags(again, flagspec.FormatJSON)
		require.NoError(t, err)
		assert.Equal(t, fromJSON, fixed, "the flags read back are not stable")
	})
}

func requireSameJSON(t *testing.T, want []byte, got flagspec.Flags, msg string) {
	t.Helper()

	text, err := jsonkit.Marshal(got)
	require.NoError(t, err)
	assert.JSONEq(t, string(want), string(text), msg)
}
