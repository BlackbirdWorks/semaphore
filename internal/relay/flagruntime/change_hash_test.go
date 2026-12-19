package flagruntime_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// TestFlagSet_Change_PinnedHashes pins the hashes that origin/main computed for the same flags, so that the
// streaming hash of the table and of each flag can never report a change that main did not (or hide one).
func TestFlagSet_Change_PinnedHashes(t *testing.T) {
	t.Parallel()

	flags := map[string]*flagdef.InternalFlag{}
	for i := range 5 {
		flags[fmt.Sprintf("flag-%d", i)] = flagWithMetadata(map[string]any{"n": float64(i), "s": "é\"x"})
	}

	flags[`a"b`] = flagWithMetadata(nil)

	change, err := (&flagruntime.FlagSet{Flags: flags}).Change()
	require.NoError(t, err)

	assert.Equal(t, uint32(2699380915), change.Hash)
	assert.Equal(t, map[string]uint32{
		`a"b`:    1387829131,
		"flag-0": 1419343131,
		"flag-1": 15558568,
		"flag-2": 3680171853,
		"flag-3": 514844922,
		"flag-4": 3676723855,
	}, change.Flags)
}
