package flagruntime_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
)

// Flag sets whose flags all step at the same instant do not make a herd of changes: the one tick that finds the date
// queues one change for each flag set, and that change names every flag of the set that stepped, once; the next ticks
// queue nothing, so no step is announced twice, neither to the streams nor to the notifiers.
func TestEngine_ScheduleTick_ManyFlagSetsStepAtOnce(t *testing.T) {
	t.Parallel()

	const flagsPerSet = 4

	var flags strings.Builder

	for i := range flagsPerSet {
		fmt.Fprintf(&flags, `
step-%d:
  variations: {a: 1, b: 2}
  defaultRule: {variation: a}
  scheduledRollout:
    - date: 2030-01-01T12:00:00Z
      defaultRule: {variation: b}
`, i)
	}

	r := newRig(t, flagruntime.Hooks{})
	r.start()

	r.feed(content(1, objs{
		"f": obj(flagruntime.KindFlags, []byte(flags.String())),
		setsName: setsObj(t,
			fset("a", src("f"), keyA), fset("b", src("f"), keyB), fset("c", src("f"), keyC)),
	}))

	for range 3 {
		r.nextChange()
	}

	steps := []struct {
		name     string
		hour     int
		minute   int
		wantSets int
	}{
		{name: "the first tick only records its time", hour: 11, minute: 59, wantSets: 0},
		{name: "the date: one change for each flag set", hour: 12, minute: 0, wantSets: 3},
		{name: "the next second: nothing is news again", hour: 12, minute: 1, wantSets: 0},
		{name: "much later: nothing is news again", hour: 13, minute: 30, wantSets: 0},
	}

	wantFlags := []string{"step-0", "step-1", "step-2", "step-3"}

	for _, step := range steps {
		assert.Equal(t, step.wantSets, r.eng.ScheduleTick(at(step.hour, step.minute)), step.name)

		// the engine hands its changes to the channel from its own goroutine, so the channel cannot say "nothing is
		// coming": the number of flag sets that the tick returns is the guard for a step that is not news, and
		// the check below for one change per flag set of a step that is.
		if step.wantSets == 0 {
			continue
		}

		got := map[string][]string{}

		for range step.wantSets {
			change := r.nextChange()

			require.NotContains(t, got, change.FlagSet, "%s: one change for flag set %s", step.name, change.FlagSet)
			got[change.FlagSet] = sortedKeys(change.Diff.Updated)
		}

		assert.Equal(t, map[string][]string{"a": wantFlags, "b": wantFlags, "c": wantFlags}, got, step.name)
	}
}
