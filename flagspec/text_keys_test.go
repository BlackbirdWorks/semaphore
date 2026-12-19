package flagspec_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
)

// A YAML key that is a boolean, a number or a date is a name by its source text where the format has a string-keyed map
// (variations, percentage, metadata), as GO Feature Flag reads it; the scalar of a variation reference is read the same
// way. The text is kept as written.
func TestUnmarshalFlags_TextKeys(t *testing.T) {
	t.Parallel()

	names := []string{
		"True", "true", "TRUE", "False", "false", "yes", "No", "on", "off", "y", "n",
		"1", "1.0", "0x10", "1e3", "2026-01-01", `"True"`,
	}

	for _, name := range names {
		want := name
		if name == `"True"` {
			want = "True"
		}

		t.Run(name, func(t *testing.T) {
			t.Parallel()

			doc := "f:\n  variations:\n    " + name + ": 5\n    other: 6\n  defaultRule:\n    percentage:\n      " + name +
				": 40\n      other: 60\n  targeting:\n    - name: r\n      query: a eq 1\n      variation: " + name +
				"\n  metadata:\n    " + name + ": m\n"

			flags, _, err := flagspec.UnmarshalFlags([]byte(doc), flagspec.FormatYAML)
			require.NoError(t, err)

			flag := flags["f"]
			assert.Equal(t, map[string]any{want: 5, "other": 6}, flag.Variations)
			assert.Equal(t, map[string]float64{want: 40, "other": 60}, flag.DefaultRule.Percentage)
			assert.Equal(t, map[string]any{want: "m"}, flag.Metadata)
			require.Len(t, flag.Targeting, 1)
			require.NotNil(t, flag.Targeting[0].Variation)
			assert.Equal(t, want, *flag.Targeting[0].Variation)
		})
	}
}

// A flag name that is a boolean or a number is a name too, and the bare names of the repository example file load.
func TestUnmarshalFlags_TextKeysTopLevel(t *testing.T) {
	t.Parallel()

	doc := "true:\n  variations: {True: true, False: false}\n  defaultRule: {variation: True}\n" +
		"1:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n"

	flags, _, err := flagspec.UnmarshalFlags([]byte(doc), flagspec.FormatYAML)
	require.NoError(t, err)
	assert.Contains(t, flags, "true")
	assert.Contains(t, flags, "1")
	assert.Equal(t, map[string]any{"True": true, "False": false}, flags["true"].Variations)
}

// Keys that are no scalar text stay refused, and so does a key that repeats after its text is taken (True and "True"
// are one name, as the YAML library reads them).
func TestUnmarshalFlags_TextKeysRefused(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		doc        string
		wantReason string
	}{
		{"null key", "f:\n  variations:\n    ~: 1\n", "keys must be strings"},
		{"null word key", "f:\n  variations:\n    null: 1\n", "keys must be strings"},
		{"list key", "f:\n  variations:\n    ? [a]\n    : 1\n", "keys must be strings"},
		{"mapping key", "f:\n  variations:\n    ? {a: 1}\n    : 1\n", "keys must be strings"},
		{"repeat in another spelling", "f:\n  variations:\n    True: 1\n    \"True\": 2\n", "duplicate key"},
		{"repeat in a percentage", "f:\n  defaultRule:\n    percentage:\n      1: 1\n      \"1\": 2\n", "duplicate key"},
		{
			"free-form value keeps string keys",
			"f:\n  variations:\n    a:\n      True: 1\n", "keys must be strings",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, _, err := flagspec.UnmarshalFlags([]byte(tt.doc), flagspec.FormatYAML)
			require.Error(t, err)
			assert.ErrorContains(t, err, tt.wantReason)
		})
	}
}
