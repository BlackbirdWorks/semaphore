package segmentruntime_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

// A snapshot segment follows the missingKey of its own definition, as the docs say: a set that is absent from the
// store is nobody with notMember (the default), and the lookups go to the failure policy of the segment with unknown
// (the segment has onError member, so an unknown answer reads as a member). It holds at the first load and after a set
// that was there is deleted.
func TestSnapshotSegmentFollowsItsMissingKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		rule       string
		wantMember bool
	}{
		{name: "default", rule: ""},
		{name: "notMember", rule: ruleLenient},
		{name: "unknown", rule: ruleStrict, wantMember: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := startSnapshotRig(t, audienceDoc()+"    onError: member\n"+tt.rule)

			rig.tick.tick(t, 12) // the set is absent at the first load

			member, _ := rig.answer(t)
			assert.Equal(t, tt.wantMember, member, "absent at first load")

			rig.source.Set(audienceSegmentName, []string{memberAlice})
			rig.tick.tick(t, 12)

			member, status := rig.answer(t)
			assert.True(t, member, "present")
			assert.Equal(t, segment.StatusHealthy, status, "present")

			rig.source.Delete(audienceSegmentName)
			rig.tick.tick(t, 12)

			member, _ = rig.answer(t)
			assert.Equal(t, tt.wantMember, member, "gone later")
			assert.Zero(t, rig.source.Calls(segmenttest.OpContains))
		})
	}
}
