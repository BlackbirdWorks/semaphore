package flagfile_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec/flagfile"
)

const (
	notString    = "a map key that JSON cannot carry"
	variationKey = "variation a: " + notString
)

// A map with a null, a boolean or a float key, in a variation or in the metadata of a flag, cannot be put in an answer:
// JSON has object keys that are strings, and the encoder writes an integer as its digits. YAML reads {~: a}, {true: a}
// and {1.5: a} as such a map. The flag is refused by its name, with the variation or the metadata that holds it, and
// the other flags stay; a key that is a string or an integer is served.
func TestValidateFlags_NonStringMapKey(t *testing.T) {
	t.Parallel()

	flag := func(variations, extra string) string {
		return "good:\n  variations:\n    a: 1\n  defaultRule:\n    variation: a\n" +
			"bad:\n  variations:\n" + variations + "  defaultRule:\n    variation: a\n" + extra
	}

	tests := []struct {
		name string
		file string
		want string
	}{
		{"null key in a variation", flag("    a: {~: x}\n", ""), variationKey},
		{"boolean key in a variation", flag("    a: {true: x}\n", ""), variationKey},
		{"float key in a variation", flag("    a: {1.5: x}\n", ""), variationKey},
		{"key deep in a list", flag("    a: [1, {b: [{2.5: x}]}]\n", ""), variationKey},
		{"float key in the metadata", flag("    a: 1\n", "  metadata:\n    m: {1.5: x}\n"), "metadata: " + notString},
		{
			"null key in the metadata",
			flag("    a: 1\n", "  metadata:\n    m: [{~: x}]\n"),
			"metadata: " + notString,
		},
		{
			"key in a scheduled step variation",
			flag(
				"    a: 1\n",
				"  scheduledRollout:\n    - date: 2031-01-01T00:00:00Z\n      variations:\n        c: {true: x}\n",
			),
			"scheduled step 0: variation c: " + notString,
		},
		{
			"key in a scheduled step metadata",
			flag(
				"    a: 1\n",
				"  scheduledRollout:\n    - date: 2031-01-01T00:00:00Z\n      metadata:\n        m: {~: x}\n",
			),
			"scheduled step 0: metadata: " + notString,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			flags, err := flagfile.ParseConfig([]byte(tt.file), fileYAML)
			require.NoError(t, err)

			errs := flagfile.ValidateFlags(flags)
			require.Len(t, errs, 1, "exactly the flag with the key is refused")
			assert.Equal(t, "bad", errs[0].Flag)
			assert.ErrorContains(t, errs[0], tt.want)
		})
	}

	t.Run("string, integer and date keys are served", func(t *testing.T) {
		t.Parallel()

		file := flag("    a: {\"1\": x, 2: y, 2026-01-01: w, b: {c: [1]}}\n", "  metadata:\n    m: {3: z, \"4\": y}\n")

		flags, err := flagfile.ParseConfig([]byte(file), fileYAML)
		require.NoError(t, err)
		assert.Empty(t, flagfile.ValidateFlags(flags))
	})

	t.Run("a sequence as a key is not a file", func(t *testing.T) {
		t.Parallel()

		_, err := flagfile.ParseConfig([]byte(flag("    a: {[x]: y}\n", "")), fileYAML)
		require.Error(t, err)
	})
}
