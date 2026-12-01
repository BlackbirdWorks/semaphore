package docstest_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
	"github.com/blackbirdworks/semaphore/controlplane"
)

const migrationPage = docsRoot + "/migration/from-go-feature-flag.md"

// The flag file and the flag set file of the migration page are what the relay reads from the bucket: the flag file is
// valid, and the flag set file (read by the loader of the relay) names the key of the old `authorizedKeys.evaluation`
// list and the flag file.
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

		case block.lang == langYAML && strings.HasPrefix(block.body, "apiKeys:"):
			flagSets++

			set, err := flagsource.DecodeSetFile([]byte(block.body))
			require.NoError(t, err)
			assert.Equal(t, []string{"web-key"}, set.APIKeys)
			require.Len(t, set.Flags, 1)
			assert.Equal(t, "flags/flags.yaml", set.Flags[0].Key)
		}
	}

	assert.Equal(t, 1, flagFiles)
	assert.Equal(t, 1, flagSets)
}
