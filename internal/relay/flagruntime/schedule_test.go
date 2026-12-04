package flagruntime_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
)

// scheduleFlags has a flag that a step changes at 12:00, a flag whose step sets what it already is, and a flag with an
// experimentation window from 11:00 to 13:00.
const scheduleFlags = `
s:
  variations: {a: 1, b: 2}
  defaultRule: {variation: a}
  scheduledRollout:
    - date: 2030-01-01T12:00:00Z
      defaultRule: {variation: b}
n:
  variations: {a: 1, b: 2}
  defaultRule: {variation: a}
  scheduledRollout:
    - date: 2030-01-01T12:00:00Z
      defaultRule: {variation: a}
e:
  variations: {a: 1, b: 2}
  defaultRule: {variation: a}
  experimentation:
    start: 2030-01-01T11:00:00Z
    end: 2030-01-01T13:00:00Z
p:
  variations: {a: 1, b: 2}
  defaultRule: {variation: a}
`

func at(hour, minute, second int) time.Time {
	return time.Date(2030, time.January, 1, hour, minute, second, 0, time.UTC)
}

// A step that takes effect, or an experimentation window that opens or closes, between two ticks is one change of the
// flag set, in the shape of the change of a swap; a tick with nothing effective, a step that sets what the flag
// already is, and a flag with no date give none.
func TestEngine_ScheduleTick(t *testing.T) {
	t.Parallel()

	r := newRig(t, flagruntime.Hooks{})
	r.start()

	r.feed(content(1, objs{
		"f": obj(flagruntime.KindFlags, []byte(scheduleFlags)),
		setsName: setsObj(t, fset("a", src("f"), keyA)),
	}))
	require.Equal(t, "a", r.nextChange().FlagSet)

	steps := []struct {
		name        string
		now         time.Time
		wantUpdated []string
		wantSets    int
	}{
		{name: "the first tick only records its time", now: at(10, 0, 0)},
		{name: "the window opens", now: at(11, 30, 0), wantSets: 1, wantUpdated: []string{"e"}},
		{name: "nothing is due between the ticks", now: at(11, 45, 0)},
		{name: "the step takes effect", now: at(12, 0, 0), wantSets: 1, wantUpdated: []string{"s"}},
		{name: "a tick that moves back is no change", now: at(11, 0, 0)},
		{name: "the window closes", now: at(13, 30, 0), wantSets: 1, wantUpdated: []string{"e", "s"}},
		{name: "the same instant again", now: at(13, 30, 0)},
	}

	for _, step := range steps {
		assert.Equal(t, step.wantSets, r.eng.ScheduleTick(step.now), step.name)

		if step.wantSets == 0 {
			assert.Empty(t, r.eng.Changes(), step.name)

			continue
		}

		change := r.nextChange()
		assert.Equal(t, "a", change.FlagSet, step.name)
		assert.Equal(t, step.wantUpdated, sortedKeys(change.Diff.Updated), step.name)
		assert.Empty(t, change.Diff.Added, step.name)
		assert.Empty(t, change.Diff.Deleted, step.name)
		assert.Equal(t, uint64(1), change.Snapshot, step.name)
		assert.NotEmpty(t, change.Config.ETag, step.name)
	}
}
