package segmentruntime_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

// TestView_SnapshotKeepsThePreviousSetUntilTheChangeIsAnnounced: a writer that has written the members of a snapshot
// segment but has not announced the change (the metadata still holds the old version, with the pending mark, or no
// mark when the writer died before it) is not served: the relay keeps the set of the version it knows, pulls nothing,
// and serves the new members once the version moves. A writer that is slow, or dead, never half changes the answers.
func TestView_SnapshotKeepsThePreviousSetUntilTheChangeIsAnnounced(t *testing.T) {
	t.Parallel()

	start := time.Unix(1_000, 0)
	source := newMetaSource()
	builder := viewBuilderWith(t, lifeEnv(&metaBinder{source: source}))
	segments := buildAndCommit(t, builder, viewContent(t, segHeader+snapDef(""))).Runtime.FlagSets["a"].Segments
	catalog, view := segments.Catalog, segments.View

	steps := []struct {
		act         func()
		name        string
		wantVersion int64
		wantPulls   int
		wantAlice   segment.State
		wantBob     segment.State
		wantPending bool
	}{
		{
			name: "announced: v1 is served", act: func() { source.write(metaSnap, 1, memberAlice) },
			wantAlice: segment.Member, wantBob: segment.NotMember, wantPulls: 1, wantVersion: 1,
		},
		{
			name: "members written, change begun and not announced: v1 stays",
			act: func() {
				source.Set(metaSnap, []string{memberBob})
				source.setMeta(metaSnap, &segment.SDKMeta{
					Version: 1, UpdatedAt: time.Date(2026, 12, 1, 10, 0, 1, 0, time.UTC), Members: 1, HasMembers: true,
					Pending: true,
				})
			},
			wantAlice: segment.Member, wantBob: segment.NotMember, wantPulls: 1, wantVersion: 1, wantPending: true,
		},
		{
			name: "still not announced at the next refresh: v1 stays", act: func() {},
			wantAlice: segment.Member, wantBob: segment.NotMember, wantPulls: 1, wantVersion: 1, wantPending: true,
		},
		{
			name: "announced: v2 is served", act: func() { source.write(metaSnap, 2, memberBob) },
			wantAlice: segment.NotMember, wantBob: segment.Member, wantPulls: 2, wantVersion: 2,
		},
	}

	for i, step := range steps {
		step.act()

		require.NoError(t, view.RefreshVersions(t.Context(), start.Add(time.Duration(i)*5*time.Second)), step.name)

		alice, _, okAlice := catalog.Answer(metaSnap, memberAlice)
		bob, _, okBob := catalog.Answer(metaSnap, memberBob)

		require.True(t, okAlice && okBob, step.name)
		assert.Equal(t, [2]segment.State{step.wantAlice, step.wantBob}, [2]segment.State{alice, bob}, step.name)
		assert.Equal(t, step.wantPulls, source.Calls(segmenttest.OpMembers), step.name+": pulls")

		status := view.SnapshotStatus()[metaSnap]
		assert.Equal(t, step.wantVersion, status.SDK.Version, step.name+": version")
		assert.Equal(t, step.wantPending, status.SDK.Pending, step.name+": pending")
	}
}
