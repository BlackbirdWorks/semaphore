package polling_test

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

// One flag set file that two sources contain (a prefix and a key): for every flag set file, the states that the
// consumer receives are in the order in which the versions of the file were read, whatever SetSources does and however
// the lanes are timed, and a file that a live lane lists is never gone.

const ownedKey = setsPrefix + "x.yaml"

func ownedRef() flagsource.Ref { return flagsource.Ref{Connection: "c", Key: ownedKey} }

func prefixSpec() polling.SourceSpec { return polling.SourceSpec{Connection: "c", Prefix: setsPrefix} }

func keySpec() polling.SourceSpec { return polling.SourceSpec{Connection: "c", Key: ownedKey} }

// overlapRig runs the sources on one store and waits for the first state of the flag set file.
func overlapRig(t *testing.T, specs ...polling.SourceSpec) (*laneRig, *gatedStore) {
	t.Helper()

	store := newGatedStore(map[string]string{fileA: flagFile(1), ownedKey: setA})
	rig := startLanes(t, map[string]*gatedStore{"c": store}, specs)
	rig.awaitSet(t, ownedRef(), 1)
	// every lane has ended a pass: what is left on the channel belongs to the first look
	require.NoError(t, rig.src.Refresh(t.Context()))
	drainEvents(rig.out)

	return rig, store
}

func describe(evs []flagsource.Event) []string {
	out := make([]string, 0, len(evs))

	for i := range evs {
		if evs[i].Kind == flagsource.KindPass {
			out = append(out, fmt.Sprintf("pass present=%v incomplete=%d", evs[i].Present, len(evs[i].Incomplete)))

			continue
		}

		out = append(out, fmt.Sprintf("kind%d %s %d", evs[i].Kind, evs[i].Set, valueOf(&evs[i])))
	}

	return out
}

// valueOf is the value of the flag file that a Set event holds, 0 when it holds none of the known values.
func valueOf(event *flagsource.Event) int {
	if len(event.Files) != 1 {
		return 0
	}

	for value := 1; value <= 9; value++ {
		if string(event.Files[0].Bytes) == flagFile(value) {
			return value
		}
	}

	return 0
}

// collect reads events until done says so, and returns all of them.
func collect(t *testing.T, rig *laneRig, done func([]flagsource.Event) bool) []flagsource.Event {
	t.Helper()

	var got []flagsource.Event

	timeout := time.After(lanesBound)

	for !done(got) {
		select {
		case event := <-rig.out:
			got = append(got, event)
		case <-timeout:
			require.FailNow(t, "the events did not come", "%v", describe(got))
		}
	}

	return got
}

func hasSet(value int) func([]flagsource.Event) bool {
	return func(got []flagsource.Event) bool {
		return slices.ContainsFunc(got, func(event flagsource.Event) bool {
			return event.Kind == flagsource.KindSet && event.Set == ownedRef() && valueOf(&event) == value
		})
	}
}

func passes(want int) func([]flagsource.Event) bool {
	return func(got []flagsource.Event) bool {
		count := 0

		for i := range got {
			if got[i].Kind == flagsource.KindPass {
				count++
			}
		}

		return count >= want
	}
}

// values are the states of the flag set file in the order that the consumer got them.
func values(evs []flagsource.Event) []int {
	var out []int

	for i := range evs {
		if evs[i].Kind == flagsource.KindSet && evs[i].Set == ownedRef() {
			out = append(out, valueOf(&evs[i]))
		}
	}

	return out
}

// assertContinuous: the flag set file is never gone, and no end of a pass leaves it out (the consumer drops a flag set
// that the end of a pass does not list).
func assertContinuous(t *testing.T, evs []flagsource.Event) {
	t.Helper()

	for i := range evs {
		assert.False(t, evs[i].Kind == flagsource.KindGone && evs[i].Set == ownedRef(),
			"the flag set file is gone while a source holds it: %v", describe(evs))

		if evs[i].Kind == flagsource.KindPass {
			assert.Contains(
				t,
				evs[i].Present,
				ownedRef(),
				"an end of a pass leaves out the flag set: %v",
				describe(evs),
			)
		}
	}
}

// A change of the sources that moves a flag set file from one lane to another keeps it: no Gone, no pass without it,
// and the state that the consumer holds is not sent again (the content, the rank and the date are the same).
func TestSource_Run_ChangingSourcesKeepsAFlagSet(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		initial     []polling.SourceSpec
		next        []polling.SourceSpec
		until       func([]flagsource.Event) bool
		wantValues  []int
		wantChanged bool
	}{
		{
			name:    "the owner is removed: the other source takes the file",
			initial: []polling.SourceSpec{prefixSpec(), keySpec()}, next: []polling.SourceSpec{keySpec()},
			until: passes(2), wantValues: nil, wantChanged: true,
		},
		{
			name:    "an earlier source that holds the file is added: it takes the file",
			initial: []polling.SourceSpec{keySpec()}, next: []polling.SourceSpec{prefixSpec(), keySpec()},
			until: passes(2), wantValues: nil, wantChanged: true,
		},
		{
			name:    "a source that does not own the file is removed: nothing changes",
			initial: []polling.SourceSpec{prefixSpec(), keySpec()}, next: []polling.SourceSpec{prefixSpec()},
			until: passes(2), wantValues: nil, wantChanged: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig, _ := overlapRig(t, tt.initial...)

			changed, err := rig.src.SetSources(tt.next)
			require.NoError(t, err)
			assert.Equal(t, tt.wantChanged, changed)

			got := collect(t, rig, tt.until)
			require.NoError(t, rig.src.Refresh(t.Context()))

			got = append(got, drainEvents(rig.out)...)

			assertContinuous(t, got)
			assert.Equal(t, tt.wantValues, values(got), "%v", describe(got))
			rig.stop(t)
		})
	}
}

// The order of two sources that contain the same file is swapped while the read of the old owner is slow: the late
// state of the old owner must not replace the newer one of the new owner.
func TestSource_Run_ASwapOfTheOrderNeverBringsAStaleState(t *testing.T) {
	t.Parallel()

	rig, store := overlapRig(t, prefixSpec(), keySpec())

	store.slowRead(flagFile(2))
	store.put(fileA, flagFile(2))
	require.True(t, rig.src.Nudge())
	awaitEntered(t, store)

	changed, err := rig.src.SetSources([]polling.SourceSpec{keySpec(), prefixSpec()})
	require.NoError(t, err)
	require.True(t, changed)

	store.put(fileA, flagFile(3))
	require.True(t, rig.src.Nudge())

	got := collect(t, rig, hasSet(3))

	store.release()
	require.NoError(t, rig.src.Refresh(t.Context()))
	require.NoError(t, rig.src.Refresh(t.Context()))

	got = append(got, drainEvents(rig.out)...)

	states := values(got)
	require.NotEmpty(t, states, "%v", describe(got))
	assert.True(t, slices.IsSorted(states), "a state came after a newer one: %v", describe(got))
	assert.Equal(t, 3, states[len(states)-1], "the consumer ends on a stale state: %v", describe(got))
	assertContinuous(t, got)
	rig.stop(t)
}

// The owner is hung on its listing while the sources are reordered: the healthy lane is served, and the late answer
// of the hung lane is dropped.
func TestSource_Run_AHungOwnerDoesNotHoldTheFileWhenItMoves(t *testing.T) {
	t.Parallel()

	rig, store := overlapRig(t, prefixSpec(), keySpec())

	store.hangOn("list")
	store.put(fileA, flagFile(2))
	require.True(t, rig.src.Nudge())
	awaitEntered(t, store)

	changed, err := rig.src.SetSources([]polling.SourceSpec{keySpec(), prefixSpec()})
	require.NoError(t, err)
	require.True(t, changed)

	got := collect(t, rig, hasSet(2))

	// the file moves on while the hung lane waits, and then it answers
	store.put(fileA, flagFile(3))
	store.open()
	require.True(t, rig.src.Nudge())

	got = append(got, collect(t, rig, hasSet(3))...)
	require.NoError(t, rig.src.Refresh(t.Context()))

	got = append(got, drainEvents(rig.out)...)

	states := values(got)
	assert.True(t, slices.IsSorted(states), "a state came after a newer one: %v", describe(got))
	assert.Equal(t, 3, states[len(states)-1], "%v", describe(got))
	assertContinuous(t, got)
	rig.stop(t)
}

// The file goes back and forth between two lanes twice, and changes in between: each state is sent, in order, and the
// lane that gets the file back sends it again whatever it sent before.
func TestSource_Run_AFileThatMovesBackAndForthKeepsItsOrder(t *testing.T) {
	t.Parallel()

	rig, store := overlapRig(t, prefixSpec(), keySpec())
	orders := [][]polling.SourceSpec{
		{keySpec(), prefixSpec()}, {prefixSpec(), keySpec()}, {keySpec(), prefixSpec()}, {prefixSpec(), keySpec()},
	}

	got := make([]flagsource.Event, 0, len(orders))

	for idx, order := range orders {
		value := idx + 2

		_, err := rig.src.SetSources(order)
		require.NoError(t, err)

		store.put(fileA, flagFile(value))
		require.True(t, rig.src.Nudge())

		got = append(got, collect(t, rig, hasSet(value))...)
	}

	require.NoError(t, rig.src.Refresh(t.Context()))

	got = append(got, drainEvents(rig.out)...)

	assert.Equal(t, []int{2, 3, 4, 5}, slices.Compact(values(got)), "%v", describe(got))
	assertContinuous(t, got)
	rig.stop(t)
}

// A lane that was stopped and answers late sends nothing: the read of the old owner ignores its context and ends after
// the source was removed.
func TestSource_Run_ARetiredLanesLateAnswerIsDropped(t *testing.T) {
	t.Parallel()

	rig, store := overlapRig(t, prefixSpec(), keySpec())

	store.slowReadBlind(flagFile(2))
	store.put(fileA, flagFile(2))
	require.True(t, rig.src.Nudge())
	awaitEntered(t, store)

	_, err := rig.src.SetSources([]polling.SourceSpec{keySpec()})
	require.NoError(t, err)

	select {
	case <-store.sawCancel:
	case <-time.After(lanesBound):
		require.FailNow(t, "the lane was not stopped")
	}

	// the lane that stays owns the file now and reads it (the state of the file is 2); then the file changes, and the old
	// lane answers with its late read of the state 2
	require.NoError(t, rig.src.Refresh(t.Context()))

	got := drainEvents(rig.out)

	store.put(fileA, flagFile(3))
	store.release()

	got = append(got, collect(t, rig, hasSet(3))...)
	require.NoError(t, rig.src.Refresh(t.Context()))

	got = append(got, drainEvents(rig.out)...)

	assert.Equal(t, []int{2, 3}, values(got), "the old lane's late state was sent: %v", describe(got))
	assertContinuous(t, got)
	rig.stop(t)
}

// A source that is removed and added again has one pass at a time: the pass of the first lane ended before the second
// lane starts.
func TestSource_Run_ASourceRemovedAndAddedHasOnePass(t *testing.T) {
	t.Parallel()

	rig, store := overlapRig(t, prefixSpec(), keySpec())

	store.hangOn("list")
	require.True(t, rig.src.Nudge())
	awaitEntered(t, store)
	assert.Equal(t, int64(1), store.held.Load())

	_, err := rig.src.SetSources([]polling.SourceSpec{keySpec()})
	require.NoError(t, err)

	// the retired lane ended: its request is gone
	select {
	case <-store.stopped:
	case <-time.After(lanesBound):
		require.FailNow(t, "the request of the removed source was not stopped")
	}

	assert.Equal(t, int64(0), store.held.Load())

	_, err = rig.src.SetSources([]polling.SourceSpec{prefixSpec(), keySpec()})
	require.NoError(t, err)
	awaitEntered(t, store)

	assert.Equal(t, int64(1), store.held.Load(), "one request for the source")

	snapshot := rig.src.Stats()
	stats := statsOf(&snapshot)

	assert.Equal(t, uint64(1), stats[flagsource.Scope{Connection: "c", Prefix: setsPrefix}.String()].Attempts)
	assert.True(t, stats[flagsource.Scope{Connection: "c", Prefix: setsPrefix}.String()].Running)

	store.open()
	rig.stop(t)
}

// A pass that fails says so at once, with one lane too: the end of a pass names the place as incomplete, and a lane
// that keeps failing does not send it again.
func TestSource_Run_AFailedPassIsSentAtOnce(t *testing.T) {
	t.Parallel()

	rig, store := overlapRig(t, prefixSpec())

	store.mu.Lock()
	store.failList, store.failErr = true, errDown
	store.mu.Unlock()

	require.Error(t, rig.src.Refresh(t.Context()))

	got := drainEvents(rig.out)
	require.Len(t, got, 1, "%v", describe(got))
	assert.Equal(t, flagsource.KindPass, got[0].Kind)
	assert.Contains(t, got[0].Present, ownedRef(), "the flag set stays")
	require.Len(t, got[0].Incomplete, 1)
	assert.Equal(t, flagsource.Scope{Connection: "c", Prefix: setsPrefix}, got[0].Incomplete[0].Scope)

	require.Error(t, rig.src.Refresh(t.Context()))
	assert.Empty(t, drainEvents(rig.out), "the same failure is not sent twice")

	// the store is back: the next pass ends the incomplete state
	store.mu.Lock()
	store.failList = false
	store.mu.Unlock()

	require.NoError(t, rig.src.Refresh(t.Context()))

	got = drainEvents(rig.out)
	require.Len(t, got, 1, "%v", describe(got))
	assert.Empty(t, got[0].Incomplete)
	rig.stop(t)
}

// Two prefixes that list the same file: the owner is removed, and the other source, which lists the file too, keeps it.
func TestSource_Run_ARemovedOwnerThatAnotherPrefixListsLeavesTheFile(t *testing.T) {
	t.Parallel()

	nested := polling.SourceSpec{Connection: "c", Prefix: setsPrefix + "sub/"}
	key := setsPrefix + "sub/y.yaml"
	ref := flagsource.Ref{Connection: "c", Key: key}
	store := newGatedStore(map[string]string{fileA: flagFile(1), key: setA})
	rig := startLanes(t, map[string]*gatedStore{"c": store}, []polling.SourceSpec{prefixSpec(), nested})

	rig.awaitSet(t, ref, 1)
	require.NoError(t, rig.src.Refresh(t.Context()))
	drainEvents(rig.out)

	_, err := rig.src.SetSources([]polling.SourceSpec{nested})
	require.NoError(t, err)

	// the retired lane ends with one view, and the lane that owns the file now ends a pass: the state of the file is the
	// same, so it is not sent again
	got := collect(t, rig, passes(2))

	for i := range got {
		assert.NotEqual(
			t,
			flagsource.KindGone,
			got[i].Kind,
			"the file is listed by the other source: %v",
			describe(got),
		)

		if got[i].Kind == flagsource.KindPass {
			assert.Contains(t, got[i].Present, ref, "%v", describe(got))
		}
	}

	rig.stop(t)
}

// The source that takes the file could not list yet: the file stays, as the place of that source is not known.
func TestSource_Run_ARemovedOwnerKeepsTheFileWhenTheOtherSourceCannotList(t *testing.T) {
	t.Parallel()

	store := newGatedStore(map[string]string{fileA: flagFile(1), ownedKey: setA})
	store.mu.Lock()
	store.failList, store.failErr = true, errDown
	store.mu.Unlock()

	rig := startLanes(t, map[string]*gatedStore{"c": store}, []polling.SourceSpec{keySpec(), prefixSpec()})
	rig.awaitSet(t, ownedRef(), 1)
	require.Error(t, rig.src.Refresh(t.Context()))
	drainEvents(rig.out)

	_, err := rig.src.SetSources([]polling.SourceSpec{prefixSpec()})
	require.NoError(t, err)

	got := collect(t, rig, passes(1))

	for i := range got {
		assert.NotEqual(
			t,
			flagsource.KindGone,
			got[i].Kind,
			"the other source has not listed the place: %v",
			describe(got),
		)
	}

	rig.stop(t)
}

// Refresh before the lanes exist waits for the first pass of the lanes of Run, for the pass of Poll, or for its
// context: never for a lane that nobody runs.
func TestSource_Refresh_BeforeRun(t *testing.T) {
	t.Parallel()

	tests := []struct {
		after   func(t *testing.T, src *polling.Source, cancel context.CancelFunc)
		name    string
		wantErr bool
	}{
		{
			name: "Run makes the lanes",
			after: func(t *testing.T, src *polling.Source, _ context.CancelFunc) {
				t.Helper()

				//nolint:errcheck // test checks concurrency or faults; return error not under test
				go func() { _ = src.Run(t.Context(), make(chan flagsource.Event, 64)) }()
			},
		},
		{
			name: "a pass of Poll answers",
			after: func(t *testing.T, src *polling.Source, _ context.CancelFunc) {
				t.Helper()

				assert.NoError(t, src.Poll(t.Context(), make(chan flagsource.Event, 64)))
			},
		},
		{
			name:    "the context ends",
			after:   func(_ *testing.T, _ *polling.Source, cancel context.CancelFunc) { cancel() },
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				store := newGatedStore(map[string]string{fileA: flagFile(1), ownedKey: setA})
				src, err := polling.New(&polling.Config{
					Backends: map[string]polling.Backend{"c": {Store: store, Lister: store}},
					Sources:  []polling.SourceSpec{prefixSpec()}, Concurrency: 2, DisableJitter: true,
				})
				require.NoError(t, err)

				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()

				refreshed := make(chan error, 1)

				go func() { refreshed <- src.Refresh(ctx) }()

				// Refresh waits: nothing runs yet
				synctest.Wait()
				assert.Empty(t, refreshed)

				tt.after(t, src, cancel)
				synctest.Wait()

				if tt.wantErr {
					require.Error(t, <-refreshed)

					return
				}

				require.NoError(t, <-refreshed)
				assert.GreaterOrEqual(t, src.Stats().Passes, uint64(1))
				cancel()
				synctest.Wait()
			})
		})
	}
}

// A lane has one pass at a time: while a pass waits for the store, the next call of Poll waits for it and makes no
// request of its own, and when it ends it finds the state that the first one sent.
func TestSource_Poll_OnePassAtATime(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		store := newGatedStore(map[string]string{fileA: flagFile(1), ownedKey: setA})
		src, err := polling.New(&polling.Config{
			Backends: map[string]polling.Backend{"c": {Store: store, Lister: store}},
			Sources:  []polling.SourceSpec{prefixSpec()}, Concurrency: 2,
		})
		require.NoError(t, err)

		store.hangOn("list")

		out := make(chan flagsource.Event, 64)

		var wg sync.WaitGroup

		for range 2 {
			wg.Go(func() { assert.NoError(t, src.Poll(t.Context(), out)) })
		}

		// both calls wait: one on the store, the other for the first
		synctest.Wait()
		assert.Equal(t, int64(1), store.inflight.Load(), "two passes at once")
		assert.Equal(t, int64(1), store.waited.Load())

		store.open()
		wg.Wait()

		sets := 0

		for _, event := range drainEvents(out) {
			if event.Kind == flagsource.KindSet {
				sets++
			}
		}

		assert.Equal(t, 1, sets, "the second pass sent what the first one had sent")
	})
}

// A source that holds the file is added before the one that reads it, while that read is slow: the late state of the
// old owner must not replace the newer one of the new owner.
func TestSource_Run_AnEarlierSourceAddedDuringASlowReadWins(t *testing.T) {
	t.Parallel()

	rig, store := overlapRig(t, keySpec())

	store.slowRead(flagFile(2))
	store.put(fileA, flagFile(2))
	require.True(t, rig.src.Nudge())
	awaitEntered(t, store)

	_, err := rig.src.SetSources([]polling.SourceSpec{prefixSpec(), keySpec()})
	require.NoError(t, err)

	store.put(fileA, flagFile(3))
	require.True(t, rig.src.Nudge())

	got := collect(t, rig, hasSet(3))

	store.release()
	require.NoError(t, rig.src.Refresh(t.Context()))
	require.NoError(t, rig.src.Refresh(t.Context()))

	got = append(got, drainEvents(rig.out)...)

	states := values(got)
	require.NotEmpty(t, states, "%v", describe(got))
	assert.True(t, slices.IsSorted(states), "a state came after a newer one: %v", describe(got))
	assert.Equal(t, 3, states[len(states)-1], "%v", describe(got))
	assertContinuous(t, got)
	rig.stop(t)
}

// A flag set file whose name starts with a dot is skipped by the listing of a prefix, so a source that names its key is
// the only one that reads it, also when a prefix source before it covers the key.
func TestSource_Run_AnExplicitDotKeyUnderAnEarlierPrefixIsRead(t *testing.T) {
	t.Parallel()

	const hidden = setsPrefix + ".private.yaml"

	tests := []struct {
		name  string
		specs []polling.SourceSpec
	}{
		{"prefix before the key", []polling.SourceSpec{prefixSpec(), {Connection: "c", Key: hidden}}},
		{"key before the prefix", []polling.SourceSpec{{Connection: "c", Key: hidden}, prefixSpec()}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newGatedStore(map[string]string{fileA: flagFile(1), hidden: setA})
			rig := startLanes(t, map[string]*gatedStore{"c": store}, tt.specs)

			rig.awaitSet(t, flagsource.Ref{Connection: "c", Key: hidden}, 1)

			store.put(fileA, flagFile(2))
			require.True(t, rig.src.Nudge())
			rig.awaitSet(t, flagsource.Ref{Connection: "c", Key: hidden}, 2)
			rig.stop(t)
		})
	}
}

// A flag set file that another source lists too is gone when its owner (the first source that contains it) looks and
// does not find it, whatever a later source that lists it says: that source hangs, and its old view of the place does
// not keep the file for ever.
func TestSource_Run_AFileThatTheOwnerNoLongerFindsIsGoneWhileAnotherSourceHangs(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		nested := polling.SourceSpec{Connection: "c", Prefix: setsPrefix + "sub/"}
		ref := flagsource.Ref{Connection: "c", Key: modelXKey}

		store := newGatedStore(map[string]string{fileA: flagFile(1), modelXKey: setA})
		rig := startLanes(t, map[string]*gatedStore{"c": store}, []polling.SourceSpec{prefixSpec(), nested})
		rig.awaitSet(t, ref, 1)
		require.NoError(t, rig.src.Refresh(t.Context()))
		drainEvents(rig.out)

		// the second source hangs at its next listing
		store.hangOn("list:" + nested.Prefix)
		store.remove(modelXKey)
		require.True(t, rig.src.Nudge())
		awaitEntered(t, store)
		synctest.Wait()

		var gone []flagsource.Ref

		afterGone := false

		for _, event := range drainEvents(rig.out) {
			switch {
			case event.Kind == flagsource.KindGone:
				gone = append(gone, event.Set)
				afterGone = true
			case event.Kind == flagsource.KindPass && afterGone:
				assert.NotContains(t, event.Present, ref, "the pass that follows the Gone does not list the file")
			}
		}

		assert.Equal(t, []flagsource.Ref{ref}, gone, "the owner looked and the file is not there: gone, once")
		assert.True(t, afterGone)

		store.open()
		synctest.Wait()

		for _, event := range drainEvents(rig.out) {
			assert.NotEqual(t, flagsource.KindGone, event.Kind, "gone once: %v", describe([]flagsource.Event{event}))
		}

		rig.stop(t)
	})
}
