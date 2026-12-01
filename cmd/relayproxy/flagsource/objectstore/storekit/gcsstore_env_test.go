package storekit_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/gcsstore"
)

// TestNewGCSStore_EmulatorHostVariable: the library would send every request to the host of the variable, with no
// credentials and no check of its address, so the store refuses to start while it is set. It sets an environment
// variable, so it cannot run in parallel.
func TestNewGCSStore_EmulatorHostVariable(t *testing.T) {
	t.Setenv("STORAGE_EMULATOR_HOST", "attacker.example:80")

	for _, endpoint := range []string{"", loopback} {
		_, err := gcsstore.New(
			t.Context(),
			&gcsstore.Config{Bucket: "b", Endpoint: endpoint},
		)

		require.ErrorIs(t, err, gcsstore.ErrCloudEmulatorEnv)
		require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
	}
}
