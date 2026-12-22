package flagruntime_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// scheduleSegmentFlags has a flag whose rules name a segment and whose step, due at 12:00, sets what the configuration
// route encodes as stored: the version, the metadata and the tracking of events.
const scheduleSegmentFlags = `
seg:
  variations: {a: 1, b: 2}
  targeting:
    - {name: members, query: 'targetingKey in segment("crowd")', variation: a}
  defaultRule: {variation: a}
  version: stored
  metadata: {origin: stored}
  trackEvents: true
  scheduledRollout:
    - date: 2030-01-01T12:00:00Z
      defaultRule: {variation: b}
      version: stepped
      metadata: {origin: stepped}
      trackEvents: false
`

// The notice of a step that falls due shows a flag that uses segments in the form the configuration route serves: the
// stored flag, refused. The step is what changed the answer of the flag, and a client that refetches reads the stored
// version, metadata and tracking of events, so the notice does not show those of the step.
func TestEngine_ScheduleTick_SegmentFlagIsShownAsStored(t *testing.T) {
	t.Parallel()

	r := newRig(t, flagruntime.Hooks{})
	r.start()

	r.feed(content(1, objs{
		"f":      obj(flagruntime.KindFlags, []byte(scheduleSegmentFlags)),
		setsName: setsObj(t, fset("a", src("f"), keyA)),
	}))
	require.Equal(t, "a", r.nextChange().FlagSet)
	require.Zero(t, r.eng.ScheduleTick(at(10, 0)))
	require.Equal(t, 1, r.eng.ScheduleTick(at(12, 0)))

	update, ok := r.nextChange().Diff.Updated["seg"]
	require.True(t, ok, "the step is a change of the flag")

	// the stored flag: the version, the metadata and the tracking of events of the definition, refused
	for name, side := range map[string]flagdef.Flag{"before": update.Before, "after": update.After} {
		shown, refused := side.InProcessForm()
		require.True(t, refused, name)
		require.NotNil(t, shown.Version, name)
		require.NotNil(t, shown.TrackEvents, name)
		require.NotNil(t, shown.Metadata, name)

		assert.Equal(t, "stored", *shown.Version, name)
		assert.True(t, *shown.TrackEvents, name)
		assert.Equal(t, "stored", (*shown.Metadata)["origin"], name)
		assert.Equal(t, flagdef.SegmentRefusal, (*shown.Metadata)[flagdef.MetadataInProcessRefused], name)
		assert.Nil(t, shown.Rules, name)
		assert.Nil(t, shown.Scheduled, name)
	}
}
