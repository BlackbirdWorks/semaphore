package segmentruntime_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

// TestSnapshotLookup_LimitCountsTheNormalisedID: a snapshot segment applies the rule of the writers (resolver.KeyWithin):
// the length that counts against maxIdBytes is the normalised one. An id padded with blanks that the writer stores is
// a member; an id over the limit is not a member, healthy, and counted.
func TestSnapshotLookup_LimitCountsTheNormalisedID(t *testing.T) {
	t.Parallel()

	const limit = 8

	pad := strings.Repeat(" ", 5*limit)

	tests := []struct {
		name          string
		normalize     string
		id            string
		wantState     segment.State
		wantOversized uint64
	}{
		{name: "trimLower, padded id at the limit", normalize: bootstrap.NormalizeTrimLower, id: pad + "AbcdefgH" + pad, wantState: segment.Member},
		{name: "trimLower, multi-byte id at the limit", normalize: bootstrap.NormalizeTrimLower, id: pad + "ÉÉÉÉ" + pad, wantState: segment.Member},
		{name: "trimLower, one byte over", normalize: bootstrap.NormalizeTrimLower, id: pad + "abcdefghi" + pad, wantState: segment.NotMember, wantOversized: 1},
		{name: "none, the raw length counts", normalize: bootstrap.NormalizeNone, id: pad + "abcdefgh" + pad, wantState: segment.NotMember, wantOversized: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			counters := &resolver.Counters{}
			source := segmenttest.NewMemorySource(map[string][]string{idsSnap: {"abcdefgh", "éééé"}})
			env := &segmentruntime.Env{
				Binder: &memBinder{source: source}, Observer: counters,
				Resolver: &bootstrap.SegmentResolver{
					MaxIDBytes: new(limit), Default: bootstrap.SegmentTuning{Normalize: tt.normalize},
				},
			}
			set := buildAndCommit(t, viewBuilderWith(t, env), viewContent(t, idsDoc)).Runtime.FlagSets["a"]
			rig := &idsRig{source: source, view: set.Segments.View, catalog: set.Segments.Catalog}
			rig.holderIn(t, idsLoaded)

			state, status, ok := rig.catalog.Answer(idsSnap, tt.id)

			require.True(t, ok)
			assert.Equal(t, tt.wantState, state)
			assert.Equal(t, segment.StatusHealthy, status)
			assert.Equal(t, tt.wantOversized, counters.Snapshot().Oversized)
		})
	}
}
