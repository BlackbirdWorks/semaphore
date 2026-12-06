package polling_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
)

// A store that panics while it reads one object is the failed read of that object: the flag set keeps its last good
// content, the other source is served during the failed pass, and the next pass serves the change.
func TestSource_Run_AReadThatPanicsIsAFailedRead(t *testing.T) {
	t.Parallel()

	rig, storeA, storeB := twoSources(t)
	refA := flagsource.Ref{Connection: "a", Key: setsPrefix + "a.yaml"}
	refB := flagsource.Ref{Connection: "b", Key: setsPrefix + "b.yaml"}

	storeA.panicOnBody(flagFile(9))
	storeA.put(fileA, flagFile(9))
	storeB.put(fileB, flagFile(3))

	ctx, cancel := context.WithTimeout(t.Context(), lanesBound)
	defer cancel()

	require.Error(t, rig.src.Refresh(ctx), "the pass with the panicking read fails")
	rig.awaitSet(t, refB, 3)

	storeA.panicOnBody("")
	require.NoError(t, rig.src.Refresh(ctx))
	rig.awaitSet(t, refA, 9)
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
