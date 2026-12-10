package segmentruntime_test

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

const holdMissing = "zed"

var errHoldStore = errors.New("the store cannot count")

// holdSource is a source with one segment of two members.
func holdSource() *segmenttest.MemorySource {
	return segmenttest.NewMemorySource(map[string][]string{segLRUA: {memberAlice, memberBob}})
}

// holdDoc is one lookup segment with the given lines.
func holdDoc(extra string) string {
	return segHeader + "  - name: " + segLRUA + "\n    connection: audiences\n    mode: lookup\n" + extra
}

// A lookup segment of the set layout with a cache is held whole once the store can count and list it and the set
// fits in the cache; the other segments are looked up one id at a time.
func TestView_HoldsASmallSet(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		extra        string
		unsized      bool
		wantHeld     bool
		wantSizes    int
		wantMembers  int
		wantContains int
	}{
		{name: "the set layout is held", wantHeld: true, wantSizes: 1, wantMembers: 2},
		{name: "the set layout, written out", extra: "    layout: set\n", wantHeld: true, wantSizes: 1, wantMembers: 2},
		{
			name:         "a set over the capacity is not held",
			extra:        "    lru: {maxEntries: 1}\n",
			wantSizes:    1,
			wantContains: 1,
		},
		{name: "the keys layout is looked up", extra: "    layout: keys\n", wantContains: 1},
		{name: "hold: false keeps the lookups", extra: "    lru: {hold: false}\n", wantContains: 1},
		{name: "a segment without a cache is looked up", extra: "    lru: {enabled: false}\n", wantContains: 1},
		{name: "a store that cannot count is looked up", unsized: true, wantContains: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := holdSource()
			builder := viewBuilderWith(t, lifeEnv(&memBinder{source: source, sized: !tt.unsized}))
			view := buildAndCommit(t, builder, viewContent(t, holdDoc(tt.extra))).Runtime.FlagSets["a"].Segments.View
			require.NotNil(t, view)

			require.NoError(t, view.RefreshVersions(t.Context(), time.Unix(1_000, 0)))

			lookups := []segment.Lookup{{Segment: segLRUA, ID: memberAlice}, {Segment: segLRUA, ID: holdMissing}}
			require.NoError(t, view.Contains(t.Context(), lookups))

			assert.Equal(t, []segment.State{segment.Member, segment.NotMember},
				[]segment.State{lookups[0].State, lookups[1].State})
			assert.Equal(t, tt.wantSizes, source.Calls(segmenttest.OpSize), "size checks")
			assert.Equal(t, tt.wantContains, source.Calls(segmenttest.OpContains), "lookups that reached the store")

			status := view.LookupStatus()[segLRUA]
			assert.Equal(t, tt.wantHeld, status.Held)
			assert.Equal(t, tt.wantMembers, status.HeldMembers)
			assert.Equal(t, tt.wantHeld, !status.HeldAt.IsZero())
		})
	}
}

// The poll reads the set again once the shorter lifetime of a cached answer has passed (5s by default), not before; a
// change of the same size is seen then.
func TestView_RefreshesAHeldSetEveryPeriod(t *testing.T) {
	t.Parallel()

	start := time.Unix(1_000, 0)
	source := holdSource()
	builder := viewBuilderWith(t, lifeEnv(&memBinder{source: source, sized: true}))
	view := buildAndCommit(t, builder, viewContent(t, holdDoc(""))).Runtime.FlagSets["a"].Segments.View

	require.NoError(t, view.RefreshVersions(t.Context(), start))
	assert.Equal(t, 1, source.Calls(segmenttest.OpMembers))

	source.Set(segLRUA, []string{memberAlice, holdMissing}) // the same size, another member

	require.NoError(t, view.RefreshVersions(t.Context(), start.Add(4*time.Second)))
	assert.Equal(t, 1, source.Calls(segmenttest.OpSize), "not due")

	require.NoError(t, view.RefreshVersions(t.Context(), start.Add(5*time.Second)))
	assert.Equal(t, 2, source.Calls(segmenttest.OpSize))
	assert.Equal(t, 2, source.Calls(segmenttest.OpMembers))

	lookups := []segment.Lookup{{Segment: segLRUA, ID: memberBob}, {Segment: segLRUA, ID: holdMissing}}
	require.NoError(t, view.Contains(t.Context(), lookups))
	assert.Equal(t, []segment.State{segment.NotMember, segment.Member},
		[]segment.State{lookups[0].State, lookups[1].State})
	assert.Zero(t, source.Calls(segmenttest.OpContains))
}

// A failure of the size check is reported once while it lasts; the lookups go to the store meanwhile, and the set is
// held at the first poll that works.
func TestView_ReportsAHoldFailureOnce(t *testing.T) {
	t.Parallel()

	start := time.Unix(1_000, 0)
	source := holdSource()
	source.Fail(segmenttest.OpSize, errHoldStore)

	builder := viewBuilderWith(t, lifeEnv(&memBinder{source: source, sized: true}))
	view := buildAndCommit(t, builder, viewContent(t, holdDoc(""))).Runtime.FlagSets["a"].Segments.View

	require.ErrorIs(t, view.RefreshVersions(t.Context(), start), errHoldStore)
	require.NoError(
		t,
		view.RefreshVersions(t.Context(), start.Add(5*time.Second)),
		"the same failure is not reported again",
	)
	assert.False(t, view.LookupStatus()[segLRUA].Held)

	source.Fail(segmenttest.OpSize, nil)
	require.NoError(t, view.RefreshVersions(t.Context(), start.Add(10*time.Second)))
	assert.True(t, view.LookupStatus()[segLRUA].Held)
}
