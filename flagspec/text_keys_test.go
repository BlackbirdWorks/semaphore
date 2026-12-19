package flagspec_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
)

// The spellings of the keys that the tests below use.
const (
	tkTrue       = "True"
	tkLowerTrue  = "true"
	tkUpperTrue  = "TRUE"
	tkFalse      = "False"
	tkLowerFalse = "false"
	tkYes        = "yes"
	tkNo         = "No"
	tkOn         = "on"
	tkOff        = "off"
	tkY          = "y"
	tkN          = "n"
	tkOne        = "1"
	tkFloat      = "1.0"
	tkExp        = "1e3"
	tkOther      = "other"
	tkQuoted     = `"True"`
	tkNotString  = "keys must be strings"
	tkDuplicate  = "duplicate key"
)

// A YAML key that is a boolean, a number or a date is a name by its source text where the format has a string-keyed map
// (variations, percentage, metadata), as GO Feature Flag reads it; the scalar of a variation reference is read the same
// way. The text is kept as written.
func TestUnmarshalFlags_TextKeys(t *testing.T) {
	t.Parallel()

	names := []string{
		tkTrue, tkLowerTrue, tkUpperTrue, tkFalse, tkLowerFalse, tkYes, tkNo, tkOn, tkOff, tkY, tkN,
		tkOne, tkFloat, "0x10", tkExp, "2026-01-01", tkQuoted,
	}

	for _, name := range names {
		want := name
		if name == tkQuoted {
			want = tkTrue
		}

		t.Run(name, func(t *testing.T) {
			t.Parallel()

			doc := "f:\n  variations:\n    " + name + ": 5\n    other: 6\n  defaultRule:\n    percentage:\n      " + name +
				": 40\n      other: 60\n  targeting:\n    - name: r\n      query: a eq 1\n      variation: " + name +
				"\n  metadata:\n    " + name + ": m\n"

			flags, _, err := flagspec.UnmarshalFlags([]byte(doc), flagspec.FormatYAML)
			require.NoError(t, err)

			flag := flags["f"]
			assert.Equal(t, map[string]any{want: 5, tkOther: 6}, flag.Variations)
			assert.Equal(t, map[string]float64{want: 40, tkOther: 60}, flag.DefaultRule.Percentage)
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
	assert.Contains(t, flags, tkLowerTrue)
	assert.Contains(t, flags, tkOne)
	assert.Equal(t, map[string]any{tkTrue: true, tkFalse: false}, flags[tkLowerTrue].Variations)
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
		{"null tilde key", "f:\n  variations:\n    ~: 1\n", tkNotString},
		{"null word key", "f:\n  variations:\n    null: 1\n", tkNotString},
		{"list key", "f:\n  variations:\n    ? [a]\n    : 1\n", tkNotString},
		{"mapping key", "f:\n  variations:\n    ? {a: 1}\n    : 1\n", tkNotString},
		{"repeat in another spelling", "f:\n  variations:\n    True: 1\n    \"True\": 2\n", tkDuplicate},
		{"repeat in a percentage", "f:\n  defaultRule:\n    percentage:\n      1: 1\n      \"1\": 2\n", tkDuplicate},
		{
			"free-form value keeps string keys",
			"f:\n  variations:\n    a:\n      True: 1\n", tkNotString,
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

// A refused key is named in the message with its line, and the message says to quote it: this holds for the three
// classes that stay refused (a null key, a key inside a free-form value, a key where a field name is expected).
func TestUnmarshalFlags_TextKeysRefusedMessage(t *testing.T) {
	t.Parallel()

	const head = "f:\n  variations:\n    a: 1\n  defaultRule:\n    variation: a\n"

	const (
		wantTrue  = `the key True is not a string here, quote it ("True")`
		wantTilde = `the key ~ is not a string here, quote it ("~")`
	)

	tests := []struct {
		name     string
		doc      string
		wantText string
		wantLine string
	}{
		{"null tilde key", "f:\n  variations:\n    ~: 1\n", wantTilde, "line 3"},
		{"key in a free-form value", "f:\n  variations:\n    a:\n      True: 1\n", wantTrue, "line 4"},
		{"unknown field at flag level", head + "  True: 1\n", wantTrue, "line 6"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, _, err := flagspec.UnmarshalFlags([]byte(tt.doc), flagspec.FormatYAML)
			require.Error(t, err)
			require.ErrorContains(t, err, tt.wantText)
			require.ErrorContains(t, err, tt.wantLine)
		})
	}
}
