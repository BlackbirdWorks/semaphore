package polling_test

import (
	"context"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

const deepKey = setsPrefix + "sub/x.yaml"

const setAB = "apiKeys: [key-a]\nflags:\n  - {key: flags/a.yaml}\n  - {key: flags/b.yaml}\n"

// The hand-overs of one flag set file between the lanes of overlapping sources: the outlet keeps what it sent of each
// file, so the states come in the order they were read whichever lane sends them (see the model test for the random
// form of these rows).

func otherSpec() polling.SourceSpec { return polling.SourceSpec{Connection: "c", Prefix: otherPrefix} }

// lastValue is the value of the last state of the flag set file in the events, 0 when there is none.
func lastValue(evs []flagsource.Event) int {
	states := values(evs)
	if len(states) == 0 {
		return 0
	}

	return states[len(states)-1]
}

// The file goes to the other lane and changes there, then goes back to the first lane with the content that the first
// lane sent last: the first lane sends it again, as the consumer holds the content of the other lane.
func TestSource_Run_AFileThatGoesBackToItsOldOwnerWithItsOldContentIsSent(t *testing.T) {
	t.Parallel()

	rig, store := overlapRig(t, prefixSpec(), keySpec())

	_, err := rig.src.SetSources([]polling.SourceSpec{keySpec(), prefixSpec()})
	require.NoError(t, err)
	require.NoError(t, rig.src.Refresh(t.Context()))
	require.NoError(t, rig.src.Refresh(t.Context()))

	store.put(fileA, flagFile(2))
	require.NoError(t, rig.src.Refresh(t.Context()))

	got := drainEvents(rig.out)
	require.Equal(t, 2, lastValue(got), "%v", describe(got))

	store.put(fileA, flagFile(1))

	_, err = rig.src.SetSources([]polling.SourceSpec{prefixSpec(), keySpec()})
	require.NoError(t, err)

	for range 3 {
		require.NoError(t, rig.src.Refresh(t.Context()))
	}

	got = append(got, drainEvents(rig.out)...)

	assert.Equal(t, 1, lastValue(got), "the consumer is on 2 while the store has 1: %v", describe(got))
	assertContinuous(t, got)
	rig.stop(t)
}

// The order of the sources changes (a source is added at the end) while the owner has read a new state: the state is
// sent at once, and a store that then hangs does not hold it back.
func TestSource_Run_AnOrderChangeThatKeepsTheOwnerLosesNoState(t *testing.T) {
	t.Parallel()

	rig, store := overlapRig(t, prefixSpec(), keySpec())

	store.slowRead(flagFile(2))
	store.put(fileA, flagFile(2))
	require.True(t, rig.src.Nudge())
	awaitEntered(t, store)

	_, err := rig.src.SetSources([]polling.SourceSpec{prefixSpec(), keySpec(), otherSpec()})
	require.NoError(t, err)

	store.hangOn("get", "head")
	store.release()

	got := collect(t, rig, hasSet(2))

	assertContinuous(t, got)
	store.open()
	rig.stop(t)
}

func deepRef() flagsource.Ref { return flagsource.Ref{Connection: "c", Key: deepKey} }

// deepValues are the values of the states of the file that three sources contain, in the order they came.
func deepValues(evs []flagsource.Event) []int {
	var out []int

	for i := range evs {
		if evs[i].Kind == flagsource.KindSet && evs[i].Set == deepRef() {
			out = append(out, valueOf(&evs[i]))
		}
	}

	return out
}

// Three overlapping sources (a prefix, the prefix of its folder, and the key) are rotated twice while a read of the
// first owner is slow, and the file changes: the states never go back, and the consumer ends on the last one.
func TestSource_Run_ThreeSourcesRotatedWhileAReadIsSlow(t *testing.T) {
	t.Parallel()

	outer, nested := prefixSpec(), polling.SourceSpec{Connection: "c", Prefix: setsPrefix + "sub/"}
	key := polling.SourceSpec{Connection: "c", Key: deepKey}
	store := newGatedStore(map[string]string{fileA: flagFile(1), deepKey: setA})
	rig := startLanes(t, map[string]*gatedStore{"c": store}, []polling.SourceSpec{outer, nested, key})

	rig.awaitSet(t, deepRef(), 1)
	require.NoError(t, rig.src.Refresh(t.Context()))
	drainEvents(rig.out)

	store.slowRead(flagFile(2))
	store.put(fileA, flagFile(2))
	require.True(t, rig.src.Nudge())
	awaitEntered(t, store)

	_, err := rig.src.SetSources([]polling.SourceSpec{key, nested, outer})
	require.NoError(t, err)

	store.put(fileA, flagFile(3))
	require.True(t, rig.src.Nudge())

	got := collect(t, rig, func(got []flagsource.Event) bool { return slices.Contains(deepValues(got), 3) })

	_, err = rig.src.SetSources([]polling.SourceSpec{nested, outer, key})
	require.NoError(t, err)

	store.release()
	require.NoError(t, rig.src.Refresh(t.Context()))
	require.NoError(t, rig.src.Refresh(t.Context()))

	got = append(got, drainEvents(rig.out)...)

	states := deepValues(got)
	assert.True(t, slices.IsSorted(states), "a state came after a newer one: %v", describe(got))
	require.NotEmpty(t, states)
	assert.Equal(t, 3, states[len(states)-1], "%v", describe(got))
	rig.stop(t)
}

// The owner reads a state and is slow; the file goes to the other lane, which sends a newer state; the file goes back
// to the first lane while its old read is still on its way. The old read ends: it is not sent after the newer state.
func TestSource_Run_AnOldReadThatEndsAfterTheFileCameBackIsNotSent(t *testing.T) {
	t.Parallel()

	rig, store := overlapRig(t, prefixSpec(), keySpec())

	store.slowRead(flagFile(2))
	store.put(fileA, flagFile(2))
	require.True(t, rig.src.Nudge())
	awaitEntered(t, store)

	// the newer state is in the store before the new owner looks: the new owner (which wakes when the sources change)
	// cannot read the older one
	store.put(fileA, flagFile(3))

	_, err := rig.src.SetSources([]polling.SourceSpec{keySpec(), prefixSpec()})
	require.NoError(t, err)

	require.True(t, rig.src.Nudge())

	got := collect(t, rig, hasSet(3))

	_, err = rig.src.SetSources([]polling.SourceSpec{prefixSpec(), keySpec()})
	require.NoError(t, err)

	store.release()
	require.NoError(t, rig.src.Refresh(t.Context()))
	require.NoError(t, rig.src.Refresh(t.Context()))

	got = append(got, drainEvents(rig.out)...)

	assert.Equal(t, []int{3}, slices.Compact(values(got)), "the old read was sent: %v", describe(got))
	assertContinuous(t, got)
	rig.stop(t)
}

// The lane that owns the file after a source is removed has not looked since the file came back: the file is not gone,
// and no end of a pass leaves it out.
func TestSource_Run_ANewOwnerThatHasNotListedYetKeepsTheFile(t *testing.T) {
	t.Parallel()

	rig, store := overlapRig(t, keySpec(), prefixSpec())

	// the key source keeps the last state of a file that is gone; the listing of the prefix says it is not there
	store.remove(ownedKey)

	//nolint:errcheck // test checks concurrency or faults; return error not under test
	_ = rig.src.Refresh(t.Context())
	//nolint:errcheck // test checks concurrency or faults; return error not under test
	_ = rig.src.Refresh(t.Context())

	drainEvents(rig.out)

	store.put(ownedKey, setA)

	_, err := rig.src.SetSources([]polling.SourceSpec{prefixSpec()})
	require.NoError(t, err)

	got := collect(t, rig, passes(2))

	require.NoError(t, rig.src.Refresh(t.Context()))

	got = append(got, drainEvents(rig.out)...)

	assertContinuous(t, got)
	rig.stop(t)
}

// A source is removed and added again while its lane still answers late: the late answer is not sent, and the consumer
// ends on the last state.
func TestSource_Run_ARemovedAndAddedSourceRacesItsRetiredLane(t *testing.T) {
	t.Parallel()

	rig, store := overlapRig(t, prefixSpec(), keySpec())

	store.slowRead(flagFile(2))
	store.put(fileA, flagFile(2))
	require.True(t, rig.src.Nudge())
	awaitEntered(t, store)

	_, err := rig.src.SetSources([]polling.SourceSpec{keySpec()})
	require.NoError(t, err)

	store.put(fileA, flagFile(3))

	_, err = rig.src.SetSources([]polling.SourceSpec{prefixSpec(), keySpec()})
	require.NoError(t, err)

	require.True(t, rig.src.Nudge())
	store.release()

	got := collect(t, rig, hasSet(3))

	require.NoError(t, rig.src.Refresh(t.Context()))

	got = append(got, drainEvents(rig.out)...)

	assert.True(t, slices.IsSorted(values(got)), "a state came after a newer one: %v", describe(got))
	assert.Equal(t, 3, lastValue(got), "%v", describe(got))
	assertContinuous(t, got)
	rig.stop(t)
}

// Two sources contain the file: the one listed first owns it, whichever sends, and the other never says anything of it.
func TestSource_Run_TheSourceListedFirstOwnsTheFile(t *testing.T) {
	t.Parallel()

	rig, store := overlapRig(t, prefixSpec(), keySpec())

	orders := [][]polling.SourceSpec{
		{prefixSpec(), keySpec()}, {keySpec(), prefixSpec()}, {prefixSpec(), keySpec()},
	}

	got := make([]flagsource.Event, 0, len(orders))

	for idx, order := range orders {
		_, err := rig.src.SetSources(order)
		require.NoError(t, err)

		store.put(fileA, flagFile(idx+2))
		require.NoError(t, rig.src.Refresh(t.Context()))
		require.NoError(t, rig.src.Refresh(t.Context()))

		got = append(got, drainEvents(rig.out)...)
	}

	assert.Equal(t, []int{2, 3, 4}, values(got), "one state of each version: %v", describe(got))

	for i := range got {
		if got[i].Kind == flagsource.KindSet {
			assert.Equal(t, 1, got[i].Rank, "the file has the rank of the first source: %v", describe(got))
		}
	}

	assertContinuous(t, got)
	rig.stop(t)
}

// The file moves between two prefixes whose listings say the same: the state that was sent is not sent again, and an
// order change that does not concern the file sends nothing.
func TestSource_Run_AnOwnerChangeThatChangesNothingSendsNothing(t *testing.T) {
	t.Parallel()

	nested := polling.SourceSpec{Connection: "c", Prefix: setsPrefix + "sub/"}
	key := setsPrefix + "sub/y.yaml"
	ref := flagsource.Ref{Connection: "c", Key: key}
	store := newGatedStore(map[string]string{fileA: flagFile(1), key: setA})
	rig := startLanes(t, map[string]*gatedStore{"c": store}, []polling.SourceSpec{prefixSpec(), nested})

	rig.awaitSet(t, ref, 1)
	require.NoError(t, rig.src.Refresh(t.Context()))
	drainEvents(rig.out)

	for _, order := range [][]polling.SourceSpec{
		{nested, prefixSpec()}, {prefixSpec(), nested}, {prefixSpec(), nested, otherSpec()}, {prefixSpec(), nested},
	} {
		_, err := rig.src.SetSources(order)
		require.NoError(t, err)
		require.NoError(t, rig.src.Refresh(t.Context()))
		require.NoError(t, rig.src.Refresh(t.Context()))
	}

	got := drainEvents(rig.out)

	for i := range got {
		assert.Equal(t, flagsource.KindPass, got[i].Kind, "a state was sent again: %v", describe(got))
	}

	rig.stop(t)
}

// A flag set file that is gone everywhere is gone once, and the file that comes back is a new state.
func TestSource_Run_AGoneFileIsGoneOnceAndComesBack(t *testing.T) {
	t.Parallel()

	rig, store := overlapRig(t, prefixSpec())

	store.remove(ownedKey)

	for range 3 {
		require.NoError(t, rig.src.Refresh(t.Context()))
	}

	got := drainEvents(rig.out)
	gone := 0

	for i := range got {
		if got[i].Kind == flagsource.KindGone && got[i].Set == ownedRef() {
			gone++
		}
	}

	assert.Equal(t, 1, gone, "%v", describe(got))

	store.put(ownedKey, setA)
	require.NoError(t, rig.src.Refresh(t.Context()))

	got = drainEvents(rig.out)
	assert.Equal(t, []int{1}, values(got), "%v", describe(got))
	rig.stop(t)
}

// Refresh right after a source was removed answers for the lanes that stay: the retired lane is not waited for, and its
// stopped pass is no error.
func TestSource_Refresh_AfterASourceWasRemoved(t *testing.T) {
	t.Parallel()

	rig, store := overlapRig(t, prefixSpec(), keySpec())

	// the lane of the prefix is in a listing that hangs when the source is removed
	store.hangOn("list")
	require.True(t, rig.src.Nudge())
	awaitEntered(t, store)

	_, err := rig.src.SetSources([]polling.SourceSpec{keySpec()})
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), lanesBound)
	defer cancel()

	require.NoError(t, rig.src.Refresh(ctx))

	store.open()
	rig.stop(t)
}

// The lane of the source that owned the file read a new state, and the order of the sources changed before it could
// send: it is not the owner any more, so it sends nothing. The new owner, which is held back by its store, sends the
// state when it has read it.
func TestSource_Run_ALaneThatDoesNotOwnTheFileAnyMoreSendsNothing(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		rig, store := overlapRig(t, prefixSpec(), keySpec())

		store.slowRead(flagFile(2))
		store.put(fileA, flagFile(2))
		require.True(t, rig.src.Nudge())
		awaitEntered(t, store)

		// the new owner is held at its first request: it is held before the sources change, so that it cannot read the
		// file while the change is made
		store.hangOn("get", "head")

		_, err := rig.src.SetSources([]polling.SourceSpec{keySpec(), prefixSpec()})
		require.NoError(t, err)

		store.release()
		synctest.Wait()

		got := drainEvents(rig.out)
		assert.Empty(t, values(got), "a lane that does not own the file sent a state: %v", describe(got))

		store.open()
		synctest.Wait()

		got = drainEvents(rig.out)
		assert.Equal(t, []int{2}, values(got), "%v", describe(got))
		rig.stop(t)
	})
}

// setsOf are the states of the file in the events, as they came.
func setsOf(evs []flagsource.Event) []flagsource.Event {
	var out []flagsource.Event

	for i := range evs {
		if evs[i].Kind == flagsource.KindSet && evs[i].Set == ownedRef() {
			out = append(out, evs[i])
		}
	}

	return out
}

// A source is added in front of the owner: the owner stays the owner with the next rank. A read that started under the
// old order and ends after the change is not sent with the old rank; the state comes once, with the rank of now.
func TestSource_Run_ARankThatChangedWhileTheOwnerReadsIsNotSentWithTheOldRank(t *testing.T) {
	t.Parallel()

	rig, store := overlapRig(t, prefixSpec(), keySpec())

	store.slowRead(flagFile(2))
	store.put(fileA, flagFile(2))
	require.True(t, rig.src.Nudge())
	awaitEntered(t, store)

	_, err := rig.src.SetSources([]polling.SourceSpec{otherSpec(), prefixSpec(), keySpec()})
	require.NoError(t, err)

	store.release()
	require.NoError(t, rig.src.Refresh(t.Context()))
	require.NoError(t, rig.src.Refresh(t.Context()))

	got := setsOf(drainEvents(rig.out))

	require.Len(t, got, 1, "one state, not one for each rank")
	assert.Equal(t, 2, valueOf(&got[0]))
	assert.Equal(t, 2, got[0].Rank, "the rank of the order now")
	rig.stop(t)
}

// The rank is part of the state: a source added in front moves the rank of the file, and the consumer is told, although
// the content did not change.
func TestSource_Run_ANewRankOfAnUnchangedFileIsSent(t *testing.T) {
	t.Parallel()

	rig, _ := overlapRig(t, prefixSpec(), keySpec())

	_, err := rig.src.SetSources([]polling.SourceSpec{otherSpec(), prefixSpec(), keySpec()})
	require.NoError(t, err)
	require.NoError(t, rig.src.Refresh(t.Context()))
	require.NoError(t, rig.src.Refresh(t.Context()))

	got := setsOf(drainEvents(rig.out))

	require.Len(t, got, 1)
	assert.Equal(t, 1, valueOf(&got[0]))
	assert.Equal(t, 2, got[0].Rank)
	rig.stop(t)
}

// The date of a flag set file is part of the state: a file written again with the same bytes is a new state with its
// new date (the date of its flag set moves on every replica).
func TestSource_Run_AFileWrittenAgainWithTheSameBytesIsSentWithItsNewDate(t *testing.T) {
	t.Parallel()

	rig, store := overlapRig(t, prefixSpec())
	when := time.Date(2026, time.December, 1, 10, 0, 0, 0, time.UTC)

	store.mu.Lock()
	store.modified[ownedKey] = when
	store.mu.Unlock()

	require.NoError(t, rig.src.Refresh(t.Context()))

	got := setsOf(drainEvents(rig.out))

	require.Len(t, got, 1)
	assert.Equal(t, 1, valueOf(&got[0]))
	assert.True(t, when.Equal(got[0].Modified), "the date of the file: %v", got[0].Modified)
	rig.stop(t)
}

// A file that does not change is sent once, however often its owner alternates between a key source (which reads the
// file and gets its tag as the store says it) and a prefix source (which gets the tag from a listing, with the size).
func TestSource_Run_AnUnchangedFileThatChangesOwnerBetweenAKeyAndAPrefixSourceIsSentOnce(t *testing.T) {
	t.Parallel()

	rig, _ := overlapRig(t, prefixSpec(), keySpec())

	got := make([]flagsource.Event, 0, 10)

	for idx := range 10 {
		order := []polling.SourceSpec{keySpec(), prefixSpec()}
		if idx%2 == 1 {
			order = []polling.SourceSpec{prefixSpec(), keySpec()}
		}

		_, err := rig.src.SetSources(order)
		require.NoError(t, err)
		require.NoError(t, rig.src.Refresh(t.Context()))
		require.NoError(t, rig.src.Refresh(t.Context()))

		got = append(got, drainEvents(rig.out)...)
	}

	assert.Empty(t, setsOf(got), "an unchanged file was sent again: %v", describe(got))
	assertContinuous(t, got)
	rig.stop(t)
}

// firstFileValues are the values of the first flag file in the Set events of the owned flag set file, with or without a
// second file that failed.
func firstFileValues(evs []flagsource.Event) []int {
	var out []int

	for i := range evs {
		if evs[i].Kind != flagsource.KindSet || evs[i].Set != ownedRef() {
			continue
		}

		for value := 1; value <= 9; value++ {
			if len(evs[i].Files) > 0 && string(evs[i].Files[0].Bytes) == flagFile(value) {
				out = append(out, value)
			}
		}
	}

	return out
}

// A flag set file of two files: the owner reads file a at version 2 (and b) and is slow; b is deleted and a changes to
// version 3, which the other lane sends with b as a failed file; then the old read ends. Its older state (a at 2, b
// read) is not sent: a never goes back (newest wins), also when the newer state has a failed file.
func TestSource_Run_AnOldReadOfASetWithAFailedFileIsNotSentAfterTheNewerState(t *testing.T) {
	t.Parallel()

	rig, store := overlapRig(t, prefixSpec(), keySpec())

	store.put(ownedKey, setAB)
	store.put(fileB, flagFile(1))
	require.True(t, rig.src.Nudge())
	collect(t, rig, func(got []flagsource.Event) bool { return slices.Contains(firstFileValues(got), 1) })

	store.slowRead(flagFile(2))
	store.put(fileA, flagFile(2))
	require.True(t, rig.src.Nudge())
	awaitEntered(t, store)

	store.put(fileA, flagFile(3))
	store.remove(fileB)

	_, err := rig.src.SetSources([]polling.SourceSpec{keySpec(), prefixSpec()})
	require.NoError(t, err)

	require.True(t, rig.src.Nudge())

	got := collect(t, rig, func(got []flagsource.Event) bool { return slices.Contains(firstFileValues(got), 3) })

	_, err = rig.src.SetSources([]polling.SourceSpec{prefixSpec(), keySpec()})
	require.NoError(t, err)

	store.release()
	require.NoError(t, rig.src.Refresh(t.Context()))
	require.NoError(t, rig.src.Refresh(t.Context()))

	got = append(got, drainEvents(rig.out)...)

	states := firstFileValues(got)
	assert.True(t, slices.IsSorted(states), "a state came after a newer one: %v", describe(got))
	assert.Equal(t, 3, states[len(states)-1], "%v", describe(got))
	rig.stop(t)
}
