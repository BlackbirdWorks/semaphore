package docstest_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane"
)

const migrationPage = docsRoot + "/migration/from-go-feature-flag.md"

// The flag file and the flag-set document of the migration page are what `semaphore-cli publish` reads: the flag file
// is valid, and the flag set names the key of the old `authorizedKeys.evaluation` list.
func TestMigrationPageDocuments(t *testing.T) {
	t.Parallel()

	var flagFiles, flagSets int

	for _, block := range fences(t, migrationPage) {
		switch {
		case block.marker == "flags":
			flagFiles++

			flags, _, err := controlplane.UnmarshalFlags([]byte(block.body), controlplane.FormatYAML)
			require.NoError(t, err)
			require.NoError(t, controlplane.ValidateFlags(flags))

		case block.lang == langYAML && strings.Contains(block.body, "kind: FlagSet"):
			flagSets++

			set, _, err := controlplane.UnmarshalFlagSet([]byte(block.body))
			require.NoError(t, err)
			require.Len(t, set.FlagSets, 1)
			assert.Equal(t, "web", set.FlagSets[0].Name)
			assert.Equal(t, []string{"flags"}, set.FlagSets[0].Sources)
			assert.Equal(t, []string{"web-key"}, set.FlagSets[0].APIKeys)
		}
	}

	assert.Equal(t, 1, flagFiles)
	assert.Equal(t, 1, flagSets)
}
