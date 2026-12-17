//go:build bench

package dynamosegment_test

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamosegment"
)

// BenchmarkContains is one call of ten lookups, five of segments with a member item for each id and five of segments
// with their ids in one set item, against the in-memory fake of the table (one BatchGetItem). It reports; it asserts
// nothing.
func BenchmarkContains(b *testing.B) {
	fake := newFake()
	segs := map[string]dynamosegment.SegmentOptions{}
	lookups := make([]segment.Lookup, 10)

	for i := range lookups {
		name := "seg" + strconv.Itoa(i)
		lookups[i] = segment.Lookup{Segment: name, ID: memAlice}

		if i%2 == 0 {
			segs[name] = dynamosegment.SegmentOptions{}
			fake.member(name, memAlice)
		} else {
			segs[name] = dynamosegment.SegmentOptions{Layout: dynamosegment.LayoutSet}
			fake.set(name, memAlice, memBob)
		}
	}

	prov, err := dynamosegment.New(fake, &dynamosegment.Options{
		Table: testTable, Segments: segs, LookupTimeout: time.Minute, Wait: noWait,
	})
	require.NoError(b, err)

	ctx := context.Background()

	b.ReportAllocs()

	for b.Loop() {
		require.NoError(b, prov.Contains(ctx, lookups))
	}
}
