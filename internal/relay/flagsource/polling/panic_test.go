package polling_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// errPanicValue is a panic value of another type than the string of the first panic.
var errPanicValue = errors.New("another panic value")

// A store that panics while it reads one object is the failed read of that object: the flag set keeps its last good
// content (no event with the new content), the other set is served during the failed pass, and the next pass applies
// the new content.
func TestSource_Run_AReadThatPanicsKeepsTheLastGoodContent(t *testing.T) {
	t.Parallel()

	rig, storeA, storeB := twoSources(t)
	refA := flagsource.Ref{Connection: "a", Key: setsPrefix + "a.yaml"}
	refB := flagsource.Ref{Connection: "b", Key: setsPrefix + "b.yaml"}

	storeA.panicOnBody(flagFile(9))
	storeA.put(fileA, flagFile(9))
	storeB.put(fileB, flagFile(3))

	ctx, cancel := context.WithTimeout(t.Context(), lanesBound)
	defer cancel()

	// the loop is not dead: pass after pass the read fails, the failure shows in the stats, the healthy set is served
	for range 5 {
		require.Error(t, rig.src.Refresh(ctx), "the pass with the panicking read fails")
		assert.NotEmpty(t, rig.src.Stats().LastError, "the failure is visible to an operator")
	}

	rig.awaitSet(t, refB, 3)

	// the pass is over: whatever it sent is in the queue by now, and none of it is a new content of the set a
	for _, event := range append(rig.seen, queued(rig.out)...) {
		assert.False(t, event.Kind == flagsource.KindSet && event.Set == refA, "the set that panicked got an event")
	}

	storeA.panicOnBody("")
	require.NoError(t, rig.src.Refresh(ctx))
	rig.awaitSet(t, refA, 9)
	assert.Empty(t, rig.src.Stats().LastError, "the first good pass clears the failure")
}

// queued returns the events that are queued now.
func queued(events <-chan flagsource.Event) []flagsource.Event {
	var out []flagsource.Event

	for {
		select {
		case event := <-events:
			out = append(out, event)
		default:
			return out
		}
	}
}

// A panic is the failed read of its object, not of the connection: with more panicking objects than the connection
// may fail before it is taken as down, a healthy object of the same connection is still read in the pass.
func TestSource_Run_PanickingObjectsDoNotHideAHealthyOne(t *testing.T) {
	t.Parallel()

	const objects = 5

	files := map[string]string{}
	refs := make([]flagsource.Ref, objects)

	for i := range objects {
		name := fmt.Sprintf("f%d", i)
		files[setsPrefix+name+".yaml"] = fmt.Sprintf("apiKeys: [key-%d]\nflags:\n  - {key: flags/%s.yaml}\n", i, name)
		files["flags/"+name+".yaml"] = flagFile(1)
		refs[i] = flagsource.Ref{Connection: "a", Key: setsPrefix + name + ".yaml"}
	}

	store := newGatedStore(files)
	rig := startLanes(t, map[string]*gatedStore{"a": store},
		[]polling.SourceSpec{{Connection: "a", Prefix: setsPrefix}})

	for _, ref := range refs {
		rig.awaitSet(t, ref, 1)
	}

	store.panicOnBody(flagFile(9))

	for i := range objects - 1 {
		store.put(fmt.Sprintf("flags/f%d.yaml", i), flagFile(9))
	}

	store.put(fmt.Sprintf("flags/f%d.yaml", objects-1), flagFile(2))

	ctx, cancel := context.WithTimeout(t.Context(), lanesBound)
	defer cancel()

	require.Error(t, rig.src.Refresh(ctx), "the pass with panicking reads fails")
	rig.awaitSet(t, refs[objects-1], 2)
}

// The stack of a panicking read is logged when the object starts to panic and when the type of the panic changes,
// not at every pass; the first read that works again is logged once.
func TestSource_Run_AReadThatPanicsIsLoggedOnAChange(t *testing.T) {
	t.Parallel()

	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	rig, storeA, _ := twoSourcesLogged(t, logger)
	refA := flagsource.Ref{Connection: "a", Key: setsPrefix + "a.yaml"}

	ctx, cancel := context.WithTimeout(t.Context(), lanesBound)
	defer cancel()

	storeA.panicOnBody(flagFile(9))
	storeA.put(fileA, flagFile(9))

	tests := []struct {
		value          any
		name           string
		wantStacks     int
		wantRecoveries int
	}{
		{name: "first panic", wantStacks: 1},
		{name: "same panic again", wantStacks: 1},
		{name: "another type", value: errPanicValue, wantStacks: 2},
		{name: "again", value: errPanicValue, wantStacks: 2},
	}

	for _, tt := range tests {
		storeA.panicWith(tt.value)

		require.Error(t, rig.src.Refresh(ctx), tt.name)

		stacks := logs.FilterMessage(panicguard.Message).All()
		require.Len(t, stacks, tt.wantStacks, tt.name)

		last := stacks[len(stacks)-1]
		assert.Equal(t, slog.LevelError, last.Level)
		assert.NotEmpty(t, last.ContextMap()["stack"])
		assert.NotContains(t, fmt.Sprint(last.ContextMap()), "the store panics on this object",
			"the value is not logged")
	}

	storeA.panicOnBody("")
	require.NoError(t, rig.src.Refresh(ctx))
	rig.awaitSet(t, refA, 9)

	assert.Equal(t, 2, logs.FilterMessage(panicguard.Message).Len(), "no stack once the store works again")
	assert.Equal(t, 1, logs.FilterMessageSnippet("is read again").Len())
}

// A pass that panics ends as a failed pass: it is not running, the waiter is released with an error, and the next pass
// works.
func TestSource_Run_APassThatPanicsEndsFailed(t *testing.T) {
	t.Parallel()

	rig, storeA, _ := twoSources(t)
	refA := flagsource.Ref{Connection: "a", Key: setsPrefix + "a.yaml"}

	storeA.panicOnList(true)
	storeA.put(fileA, flagFile(9))

	ctx, cancel := context.WithTimeout(t.Context(), lanesBound)
	defer cancel()

	err := rig.src.Refresh(ctx)
	require.Error(t, err)
	require.NotErrorIs(t, err, context.DeadlineExceeded, "the waiter is released by the failed pass, not by its bound")

	stats := rig.src.Stats()
	assert.Zero(t, stats.Running, "the pass that panicked is not left running")
	assert.NotEmpty(t, stats.LastError, "the failure is visible to an operator")

	storeA.panicOnList(false)
	require.NoError(t, rig.src.Refresh(ctx))
	rig.awaitSet(t, refA, 9)
}
