package resolver_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
)

// BenchmarkResolverHeldVersusCache looks eight ids up in a segment that holds its set whole and in one that answers
// from the cache of lookups (the same ids, already cached). It reports the cost of each, it asserts nothing.
func BenchmarkResolverHeldVersusCache(b *testing.B) {
	for _, held := range []bool{true, false} {
		name := "cache"
		if held {
			name = "held"
		}

		b.Run(name, func(b *testing.B) {
			store := newHeldStore("id0", "id2", "id4", "id6")
			clk := newStepClock()

			res, err := resolver.New(store, &resolver.Options{
				Now: clk.Now,
				Segments: map[string]resolver.SegmentOptions{
					heldSeg: {Hold: held, MaxEntries: 16, Shards: 1},
				},
			})
			require.NoError(b, err)

			ctx := context.Background()
			if held {
				require.NoError(b, res.RefreshHeld(ctx, clk.Now(), store, store))
			}

			lookups := make([]segment.Lookup, 8)
			for i := range lookups {
				lookups[i] = segment.Lookup{Segment: heldSeg, ID: "id" + string(rune('0'+i))}
			}

			require.NoError(b, res.Contains(ctx, lookups)) // warms the cache of the second case

			b.ReportAllocs()

			for b.Loop() {
				_ = res.Contains(ctx, lookups)
			}
		})
	}
}
