package flagspec_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
)

func TestYAMLDecodePanicRecovered(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name  string
		input string
	}{
		{name: "top level unhashable merge key", input: "{<<,000,{}}"},
		{name: "nested unhashable merge key", input: "my-flag: {variations: {a: {<<,000,{}}}}"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			data := []byte(tc.input)

			require.NotPanics(t, func() {
				_, _, err := flagspec.UnmarshalFlags(data, flagspec.FormatYAML)
				assert.Error(t, err)
			})

			require.NotPanics(t, func() {
				tree, err := flagspec.ParseFlagsTree(data)
				if err != nil {
					return
				}

				defer tree.Release()

				var raw map[string]any
				assert.Error(t, tree.Decode(&raw))

				entries, plain := tree.Entries()
				if plain && len(entries) > 0 {
					_, _, readErr := tree.ReadEntries(entries)
					assert.Error(t, readErr)

					_, checkErr := tree.CheckEntry(&entries[0])
					assert.Error(t, checkErr)
				}
			})
		})
	}
}
