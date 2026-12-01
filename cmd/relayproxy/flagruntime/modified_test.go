package flagruntime_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// flagsAt is a flags object of the flag names valued value, with a modification time that the store reported.
func flagsAt(hours, value int, names ...string) flagruntime.Object {
	object := flagsObj(value, names...)
	object.Modified = hoursAfter(hours)

	return object
}

// setsAt is a flag set document with a modification time that the store reported.
func setsAt(tb testing.TB, hours int, sets ...controlplane.FlagSet) flagruntime.Object {
	tb.Helper()

	object := setsObj(tb, sets...)
	object.Modified = hoursAfter(hours)

	return object
}

func hoursAfter(hours int) time.Time {
	return clocktest.Instant().Add(time.Duration(hours) * time.Hour)
}

// ModifiedAt of a flag set is the newest modification time that the store reported among the document of the flag
// set and the objects it is made of. It never depends on the clock of the process, so every replica that reads the
// same content gives the same date; a flag set none of whose objects has a time has none.
func TestFlagSet_ModifiedAt(t *testing.T) {
	t.Parallel()

	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{
		Now: func() time.Time { return hoursAfter(1000) },
	})
	build := func(gen uint64, in objs) *flagruntime.Runtime {
		return buildAndCommit(t, builder, content(gen, in)).Runtime
	}
	sets := func(hours int) flagruntime.Object {
		return setsAt(t, hours,
			fset("a", src("fa"), keyA), fset("b", src("fb"), keyB), fset(pendingSet, src("nope"), "key-p"),
			fset("unstamped", src("fc"), "key-c"))
	}
	objects := func(valueA, hoursA int) objs {
		return objs{
			"fa": flagsAt(hoursA, valueA, "f"), "fb": flagsAt(3, 2, "g"),
			"fc": flagsObj(3, "h"), setsName: sets(2),
		}
	}

	first := build(1, objects(1, 5))

	assert.Equal(t, hoursAfter(5), first.FlagSets["a"].ModifiedAt, "the newest of the document and the flag file")
	assert.Equal(t, hoursAfter(3), first.FlagSets["b"].ModifiedAt)
	assert.Equal(
		t,
		hoursAfter(2),
		first.FlagSets[pendingSet].ModifiedAt,
		"a pending flag set has the date of its document",
	)
	assert.Equal(
		t,
		hoursAfter(2),
		first.FlagSets["unstamped"].ModifiedAt,
		"an object with no time does not date the set",
	)

	// a flag file changes: only the flag set that holds it is dated by it
	second := build(2, objects(10, 9))

	assert.Same(t, first.FlagSets["b"], second.FlagSets["b"])
	assert.Equal(t, hoursAfter(3), second.FlagSets["b"].ModifiedAt, "carried over with its date")
	assert.Equal(t, hoursAfter(9), second.FlagSets["a"].ModifiedAt)

	// the same content in a runtime that has another history gives the same dates
	other := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{
		Now: func() time.Time { return hoursAfter(1) },
	})
	fresh := buildAndCommit(t, other, content(7, objects(10, 9))).Runtime

	for _, name := range []string{"a", "b", pendingSet, "unstamped"} {
		assert.Equal(t, second.FlagSets[name].ModifiedAt, fresh.FlagSets[name].ModifiedAt, name)
	}
}

// A store that reports no time gives no date, and never the clock of the process.
func TestFlagSet_ModifiedAtNoStoreTime(t *testing.T) {
	t.Parallel()

	set := runtimeOf(t, flagsYAML(1, "f"), "yaml")

	assert.True(t, set.ModifiedAt.IsZero())
}

// An invalid entry that keeps the flags the flag set had, and one that never had any, are dated by their objects too.
func TestFlagSet_ModifiedAtOfFrozenAndPlaceholder(t *testing.T) {
	t.Parallel()

	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
	build := func(gen uint64, in objs) *flagruntime.Runtime {
		return buildAndCommit(t, builder, content(gen, in)).Runtime
	}

	first := build(1, objs{
		"fa": flagsAt(1, 1, "f"), setsName: setsAt(t, 2, fset("a", src("fa"), keyA)),
	})
	assert.Equal(t, hoursAfter(2), first.FlagSets["a"].ModifiedAt)

	// the entry now lists a source that the content does not have: the flag set keeps its flags (frozen), and a new
	// flag set with the same problem has none (a placeholder)
	second := build(2, objs{
		"fa": flagsAt(1, 1, "f"),
		setsName: setsAt(t, 4,
			fset("a", src("fa", "absent"), keyA), fset("fresh", src("absent"), "key-fresh")),
	})

	assert.Equal(t, flagruntime.StateDegraded, second.FlagSets["a"].State)
	assert.Len(t, second.FlagSets["a"].Flags, 1)
	assert.Equal(t, hoursAfter(4), second.FlagSets["a"].ModifiedAt)
	assert.Equal(t, flagruntime.StatePending, second.FlagSets["fresh"].State)
	assert.Equal(t, hoursAfter(4), second.FlagSets["fresh"].ModifiedAt)
}
