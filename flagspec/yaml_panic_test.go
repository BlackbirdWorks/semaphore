package flagspec_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

func TestYAMLDecodePanicRecovered(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		fixture string
	}{
		{name: "top level unhashable merge key", fixture: "yaml_panic_top_level.yaml"},
		{name: "nested unhashable merge key", fixture: "yaml_panic_nested.yaml"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			data := fixture.Read(t, fixturesFS, tc.fixture)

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
