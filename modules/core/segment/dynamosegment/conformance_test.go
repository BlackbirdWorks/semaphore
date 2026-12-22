package dynamosegment_test

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamosegment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

const (
	conformTimeout = 2 * time.Second
	shutdownBound  = 5 * time.Second
	// conformMembers is the most members that the snapshot suite puts in one set: a DynamoDB item is 400 KB.
	conformMembers = 20_000
)

// seedLookup writes the members of the data in the layout and returns the options of the segments.
func seedLookup(
	fake *fakeClient, layout dynamosegment.Layout, data segmenttest.Data,
) map[string]dynamosegment.SegmentOptions {
	segs := map[string]dynamosegment.SegmentOptions{}

	for name, ids := range data {
		segs[name] = dynamosegment.SegmentOptions{Layout: layout}

		if layout == dynamosegment.LayoutSet {
			if len(ids) > 0 {
				fake.set(name, ids...)
			}

			continue
		}

		for _, id := range ids {
			fake.member(name, id)
		}
	}

	return segs
}

func TestProviderConforms(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		layout  dynamosegment.Layout
		missing segment.MissingKey
	}{
		// a segment that the provider does not hold answers the policy; a keys segment that has no member is not missing
		{name: "set layout", layout: dynamosegment.LayoutSet, missing: segment.MissingUnknown},
		{name: "keys layout", layout: dynamosegment.LayoutKeys, missing: segment.MissingUnknown},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			segmenttest.Run(t, func(data segmenttest.Data) (segmenttest.Fixture, error) {
				fake := newFake()
				segs := seedLookup(fake, tt.layout, data)

				prov, err := dynamosegment.New(fake, &dynamosegment.Options{
					Table:         testTable,
					Segments:      segs,
					Timeout:       conformTimeout,
					LookupTimeout: conformTimeout,
					Wait:          noWait,
					MissingKey:    tt.missing,
				})
				if err != nil {
					return segmenttest.Fixture{}, fmt.Errorf("new: %w", err)
				}

				return segmenttest.Fixture{
					Provider: prov,
					Backend:  fake,
					Missing:  tt.missing,
					Close: func() {
						fake.Release() // a held call must end before Shutdown waits for it

						ctx, cancel := context.WithTimeout(context.Background(), shutdownBound)
						defer cancel()

						//nolint:errcheck // best-effort cleanup in test teardown
						_ = prov.Shutdown(ctx)
					},
				}, nil
			}, nil)
		})
	}
}

// snapshotProvider serves the segments of the snapshot suites from a fake table: the ids are one set item, and the
// version is an item of its own, which every write raises (an explicit version.key).
func snapshotProvider(tb testing.TB) (*fakeClient, *dynamosegment.Provider) {
	tb.Helper()

	fake := newFake()
	segs := map[string]dynamosegment.SegmentOptions{}

	for _, name := range segmenttest.SnapshotSegments() {
		segs[name] = dynamosegment.SegmentOptions{Layout: dynamosegment.LayoutSet, VersionKey: "ver#" + name}
	}

	prov, err := dynamosegment.New(
		fake,
		&dynamosegment.Options{Table: testTable, Segments: segs, LookupTimeout: time.Minute, Wait: noWait},
	)
	require.NoError(tb, err)

	tb.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), shutdownBound)
		defer cancel()

		//nolint:errcheck // best-effort cleanup in test teardown
		_ = prov.Shutdown(ctx)
	})

	return fake, prov
}

// seedSnapshot replaces the set of the segment and raises its version. A set over the limit of one item is refused, as
// the service does.
func seedSnapshot(fake *fakeClient) segmenttest.Seed {
	var (
		mu       sync.Mutex
		counters = map[string]int{}
	)

	return func(name string, ids []string) error {
		if size := dynamoproto.SetItemBytes(name, ids); size > dynamoproto.MaxItemBytes {
			return fmt.Errorf("%w: %d bytes", dynamoproto.ErrSetTooLarge, size)
		}

		fake.remove(dynamoproto.MetaPK(name), dynamoproto.SKSet)

		if len(ids) > 0 { // a String Set cannot be empty: no member, no item
			fake.set(name, ids...)
		}

		mu.Lock()
		counters[name]++
		version := counters[name]
		mu.Unlock()

		fake.put("ver#"+name, dynamoproto.SKMeta,
			attrs{dynamoproto.AttrVersion: &types.AttributeValueMemberN{Value: strconv.Itoa(version)}})

		return nil
	}
}

func TestSnapshotSourceSuite(t *testing.T) {
	t.Parallel()

	segmenttest.RunSnapshotSource(t, func() (segmenttest.SnapshotFixture, error) {
		fake, prov := snapshotProvider(t)

		return segmenttest.SnapshotFixture{
			Source: prov, Seed: seedSnapshot(fake), NoEmptySet: true, MaxMembers: conformMembers,
		}, nil
	})
}

func TestVersionerSuite(t *testing.T) {
	t.Parallel()

	segmenttest.RunVersioner(t, func() (segmenttest.VersionerFixture, error) {
		fake, prov := snapshotProvider(t)

		return segmenttest.VersionerFixture{Versioner: prov, Seed: seedSnapshot(fake)}, nil
	})
}

func TestSeedRefusesASetOverTheItemLimit(t *testing.T) {
	t.Parallel()

	fake, _ := snapshotProvider(t)
	big := make([]string, conformMembers*4)

	for i := range big {
		big[i] = "member-" + strconv.Itoa(i)
	}

	require.ErrorIs(t, seedSnapshot(fake)("alpha", big), dynamoproto.ErrSetTooLarge)
}
