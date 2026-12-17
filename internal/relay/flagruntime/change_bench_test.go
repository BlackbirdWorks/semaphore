package flagruntime_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// BenchmarkChange is the first Change call of a flag set: it encodes and hashes every flag and the whole table.
func BenchmarkChange(b *testing.B) {
	flags := make(map[string]*flagdef.InternalFlag, 200)

	for i := range 200 {
		flags[fmt.Sprintf("flag-%03d", i)] = flagWithMetadata(map[string]any{
			"owner": "team-checkout", "description": "a flag with some metadata so that its encoding has a size",
			"n": float64(i),
		})
	}

	b.ReportAllocs()

	for b.Loop() {
		set := &flagruntime.FlagSet{Flags: flags}

		_, err := set.Change()
		require.NoError(b, err)
	}
}
