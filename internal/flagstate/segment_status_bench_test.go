package flagstate_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

// BenchmarkDefaultRuleStaleMetadata measures the metadata of a single answer that the default rule gave while the
// segment lookups were stale, as the OFREP handler builds it: the map of the flag is shared, so the keys go into a
// copy, one copy for both keys.
func BenchmarkDefaultRuleStaleMetadata(b *testing.B) {
	shared := map[string]any{"team": "core", "owner": "x", "tier": 1}

	var metadata map[string]any

	b.ReportAllocs()

	for b.Loop() {
		metadata = flagstate.WithDefaultRule(shared)
		metadata = flagstate.SetSegmentStatus(metadata, segment.StatusStale)
	}

	require.Len(b, metadata, len(shared)+2)
}
