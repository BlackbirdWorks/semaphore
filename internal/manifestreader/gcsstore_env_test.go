package manifestreader_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

// TestNewGCSStore_EmulatorHostVariable: the library would send every request to the host of the variable, with no
// credentials and no check of its address, so the store refuses to start while it is set. It sets an environment
// variable, so it cannot run in parallel.
func TestNewGCSStore_EmulatorHostVariable(t *testing.T) {
	t.Setenv("STORAGE_EMULATOR_HOST", "attacker.example:80")

	for _, endpoint := range []string{"", loopback} {
		_, err := manifestreader.NewGCSStore(
			t.Context(),
			&manifestreader.GCSStoreConfig{Bucket: "b", Endpoint: endpoint},
		)

		require.ErrorIs(t, err, manifestreader.ErrCloudEmulatorEnv)
		require.ErrorIs(t, err, manifestreader.ErrInvalidConfig)
	}
}
