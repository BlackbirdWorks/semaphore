package flagruntime_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
)

// A change notification carries the date of the flag set that changed: the newest modification time that the store
// reported among its objects.
func TestEngineChangeCarriesTheDateOfTheFlagSet(t *testing.T) {
	t.Parallel()

	r := newRig(t, flagruntime.Hooks{})
	r.start()

	stamped := func(valueA, hoursA int) objs {
		return objs{
			"fa": flagsAt(hoursA, valueA, "f"), "fb": flagsAt(3, 2, "g"),
			setsName: setsAt(t, 2, fset("a", src("fa"), keyA), fset("b", src("fb"), keyB)),
		}
	}

	r.feed(content(1, stamped(1, 5)))

	want := map[string]time.Time{"a": hoursAfter(5), "b": hoursAfter(3)}

	for _, change := range drain(t, r, 2) {
		require.NotNil(t, change.Config)
		assert.Equal(t, want[change.FlagSet], change.Config.ModifiedAt, change.FlagSet)
	}

	r.feed(content(2, stamped(10, 9)))

	changed := r.nextChange()

	assert.Equal(t, "a", changed.FlagSet, "only the flag set of the changed flags is rebuilt")
	require.NotNil(t, changed.Config)
	assert.Equal(t, hoursAfter(9), changed.Config.ModifiedAt)
}

// The same flag data written again (a new modification time, the same bytes) moves the date of the flag set at the same
// generation, keeps its flags, and announces no change: every replica that reads the same store gives the same date.
func TestEngineSameBytesWrittenAgainMovesTheDateAndAnnouncesNothing(t *testing.T) {
	t.Parallel()

	r := newRig(t, flagruntime.Hooks{})
	r.start()

	stamped := func(hours int) objs {
		return objs{
			"fa": flagsAt(hours, 1, "f"), "fb": flagsAt(3, 2, "g"),
			setsName: setsAt(t, hours, fset("a", src("fa"), keyA), fset("b", src("fb"), keyB)),
		}
	}

	first := content(1, stamped(5))
	first.Revision = 1
	r.feed(first)
	drain(t, r, 2)

	before := r.holder.Load()
	require.Equal(t, hoursAfter(5), before.FlagSets["a"].ModifiedAt)

	// the same generation and the same bytes, written later
	again := content(1, stamped(9))
	again.Revision = 2

	res := r.feed(again)

	assert.Equal(t, flagruntime.OutcomeApplied, res.Outcome, "a new date is no duplicate")
	assert.Zero(t, res.Events, "no change is announced")

	after := r.holder.Load()

	assert.Equal(t, hoursAfter(9), after.FlagSets["a"].ModifiedAt)
	assert.Equal(
		t,
		hoursAfter(9),
		after.FlagSets["b"].ModifiedAt,
		"the flag set document is shared: both sets are dated by it",
	)
	assert.Equal(t, before.FlagSets["a"].Flags["f"], after.FlagSets["a"].Flags["f"], "the same flags")
	assert.Equal(t, before.FlagSets["a"].ConfigETag(), after.FlagSets["a"].ConfigETag())
	assert.Equal(t, uint64(1), after.Generation)
	assert.Same(t, after.FlagSets["a"], after.ByKey[keyA], "the key is routed to the flag set with the new date")
}
