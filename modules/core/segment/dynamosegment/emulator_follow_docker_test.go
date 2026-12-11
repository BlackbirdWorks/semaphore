//go:build docker

package dynamosegment_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamosegment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// removeMember deletes a member item of the keys layout.
func (e *emulatorTable) removeMember(t *testing.T, id string) {
	t.Helper()

	partition, err := dynamoproto.MemberPK(segVIP, id)
	require.NoError(t, err)

	_, err = e.client.DeleteItem(t.Context(), &dynamodb.DeleteItemInput{
		TableName: aws.String(e.name), Key: itemKey(partition, dynamoproto.SKMember),
	})
	require.NoError(t, err)
}

// A lookup segment with no declared version follows the metadata that the writer raises: a negative answer that the
// resolver cached is dropped after one metadata poll, and the next evaluation is one call that answers the new state.
func TestEmulator_LookupFollowsTheMetadata(t *testing.T) {
	t.Parallel()

	for _, layout := range []dynamosegment.Layout{dynamosegment.LayoutKeys, dynamosegment.LayoutSet} {
		t.Run(string(layout), func(t *testing.T) {
			t.Parallel()

			tbl := newEmulatorTable(t)
			prov, counters := tbl.provider(t, map[string]dynamosegment.SegmentOptions{
				segVIP: {Layout: layout, MetaVersion: true},
			}, "")

			clk := &stepClock{now: clocktest.Instant()}
			res, err := resolver.New(prov, &resolver.Options{
				Segments: map[string]resolver.SegmentOptions{segVIP: {Versioned: true}}, Now: clk.Now,
			})
			require.NoError(t, err)

			add := func(id string) {
				if layout == dynamosegment.LayoutSet {
					tbl.addToSet(t, segVIP, id)

					return
				}

				tbl.putMember(t, id)
			}
			remove := func(id string) {
				if layout == dynamosegment.LayoutSet {
					tbl.removeFromSet(t, segVIP, id)

					return
				}

				tbl.removeMember(t, id)
			}
			poll := func() {
				require.NoError(t, prov.RefreshMeta(t.Context()))
				require.NoError(t, res.RefreshVersions(t.Context(), prov))
			}
			ask := func(id string) (segment.State, uint64) {
				before := counters.Snapshot().RoundTrips
				lookups := []segment.Lookup{look(id)}

				require.NoError(t, res.Contains(t.Context(), lookups))

				return lookups[0].State, counters.Snapshot().RoundTrips - before
			}

			add(memAlice)
			tbl.raiseVersion(t, segVIP, 1_796_000_000_001)
			poll()

			state, trips := ask(memBob)
			assert.Equal(t, segment.NotMember, state)
			assert.Equal(t, uint64(1), trips)

			state, trips = ask(memBob)
			assert.Equal(t, segment.NotMember, state, "the negative answer is cached")
			assert.Equal(t, uint64(0), trips)

			add(memBob)

			state, _ = ask(memBob)
			assert.Equal(t, segment.NotMember, state, "no new version yet: the cache still answers")

			tbl.raiseVersion(t, segVIP, 1_796_000_000_002)
			poll()

			state, trips = ask(memBob)
			assert.Equal(t, segment.Member, state, "one poll after the raise")
			assert.Equal(t, uint64(1), trips, "one call")

			remove(memBob)

			state, _ = ask(memBob)
			assert.Equal(t, segment.Member, state, "the removal is not announced yet")

			tbl.raiseVersion(t, segVIP, 1_796_000_000_003)
			poll()

			state, trips = ask(memBob)
			assert.Equal(t, segment.NotMember, state, "the removal, after one poll")
			assert.Equal(t, uint64(1), trips, "one call")
		})
	}
}
