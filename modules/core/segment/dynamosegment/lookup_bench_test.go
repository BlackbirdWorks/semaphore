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
		name := benchSegment + strconv.Itoa(i)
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

// BenchmarkContainsOne is one call of one lookup, a member item and a set item, against the in-memory fake of the
// table. It reports; it asserts nothing.
func BenchmarkContainsOne(b *testing.B) {
	for _, layout := range []dynamosegment.Layout{dynamosegment.LayoutKeys, dynamosegment.LayoutSet} {
		b.Run(string(layout), func(b *testing.B) {
			fake := newFake()

			if layout == dynamosegment.LayoutSet {
				fake.set(benchSegment, memAlice, memBob)
			} else {
				fake.member(benchSegment, memAlice)
			}

			prov, err := dynamosegment.New(fake, &dynamosegment.Options{
				Table: testTable, Segments: map[string]dynamosegment.SegmentOptions{benchSegment: {Layout: layout}},
				LookupTimeout: time.Minute, Wait: noWait,
			})
			require.NoError(b, err)

			lookups := []segment.Lookup{{Segment: benchSegment, ID: memAlice}}
			ctx := context.Background()

			b.ReportAllocs()

			for b.Loop() {
				require.NoError(b, prov.Contains(ctx, lookups))
			}
		})
	}
}

// BenchmarkContainsManyIDs is one call of 2, 8 and 64 ids asked of one large set item (1,000 ids, every id a member
// or not in turn), against the in-memory fake of the table. It reports; it asserts nothing.
func BenchmarkContainsManyIDs(b *testing.B) {
	fake := newFake()
	ids := make([]string, 1000)

	for i := range ids {
		ids[i] = "member-" + strconv.Itoa(i)
	}

	fake.set(benchSegment, ids...)

	prov, err := dynamosegment.New(fake, &dynamosegment.Options{
		Table: testTable, LookupTimeout: time.Minute, Wait: noWait,
		Segments: map[string]dynamosegment.SegmentOptions{benchSegment: {Layout: dynamosegment.LayoutSet}},
	})
	require.NoError(b, err)

	ctx := context.Background()

	for _, asked := range []int{2, 8, 64} {
		b.Run("ids="+strconv.Itoa(asked), func(b *testing.B) {
			lookups := make([]segment.Lookup, asked)
			for i := range lookups {
				lookups[i] = segment.Lookup{Segment: benchSegment, ID: "member-" + strconv.Itoa(990+i%20)}
			}

			b.ReportAllocs()

			for b.Loop() {
				require.NoError(b, prov.Contains(ctx, lookups))
			}
		})
	}
}
