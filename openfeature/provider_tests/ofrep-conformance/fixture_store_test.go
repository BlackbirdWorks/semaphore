package ofrepconformance_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
)

// The committed file store of the scenarios (the Python suite copies it for its relay) is what its README says: the
// flag file is flags.yaml, and the flag set file names it and the key of the scenarios.
func TestFixtureStore(t *testing.T) {
	t.Parallel()

	scenarios := filepath.Join("..", "ofrep-scenarios")

	want, err := os.ReadFile(filepath.Join(scenarios, "flags.yaml"))
	require.NoError(t, err)

	got, err := os.ReadFile(filepath.Join(scenarios, "store", "flags", "integration.yaml"))
	require.NoError(t, err)
	assert.Equal(t, string(want), string(got), "the flag file of the store is flags.yaml")

	raw, err := os.ReadFile(filepath.Join(scenarios, "store", "flagsets", "integration.yaml"))
	require.NoError(t, err)

	set, err := flagsource.DecodeSetFile(raw)
	require.NoError(t, err)
	assert.Equal(t, "integration", set.Name)
	assert.Equal(t, []string{"authorized_token"}, set.APIKeys)
	assert.Equal(t, []flagsource.Entry{{Key: "flags/integration.yaml"}}, set.Flags)
}
