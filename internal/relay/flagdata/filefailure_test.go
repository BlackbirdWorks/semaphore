package flagdata_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
)

const (
	twoFileSet = "apiKeys: [key-a]\nflags:\n  - {key: flags/a.yaml}\n  - {key: flags/b.yaml}\n"
	failingLog = "flag data: a flag set file is not usable"
	healedLog  = "flag data: a file of a flag set is not failing any more"
)

// partialSet is the event of a flag set file whose file a could not be read: only b is in it, and a is in Failed.
func partialSet(reason flagsource.Reason, detail string, valueB int) flagsource.Event {
	event := setEvent(setOne, twoFileSet, map[string]string{fileB: flagFile(valueB)})
	event.Failed = []flagsource.FileFailure{{
		Ref: ref(fileA), Kind: flagsource.FileFlags, Reason: reason, Detail: detail, Position: 0,
	}}

	return event
}

// A file that the source could not read is sent in Failed: the flag set is served with the files that were read, the
// failing file is told once as a problem of its own and once when it is well again, and its last good content stays.
func TestConsumer_Handle_FailedFileOfASet(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		reason     flagsource.Reason
		wantKept   bool
		firstGood  bool
		wantObject int
	}{
		{name: "never loaded", reason: flagsource.ReasonNotFound, firstGood: false, wantObject: 2},
		{name: "loaded before", reason: flagsource.ReasonUnavailable, firstGood: true, wantKept: true, wantObject: 3},
		{name: "a read that hung, never loaded", reason: flagsource.ReasonTimeout, firstGood: false, wantObject: 2},
		{
			name:       "a read that hung, loaded before",
			reason:     flagsource.ReasonTimeout,
			firstGood:  true,
			wantKept:   true,
			wantObject: 3,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			rig, logs := newLoggedRig(t)

			if test.firstGood {
				both := map[string]string{fileA: flagFile(1), fileB: flagFile(1)}
				rig.feed(setEvent(setOne, twoFileSet, both), pass(setOne))
			}

			failure := partialSet(test.reason, "flags src/flags/a.yaml: the store said no", 2)
			rig.feed(failure, pass(setOne))
			rig.feed(failure, pass(setOne))
			rig.feed(failure, pass(setOne))

			status := rig.cons.Status()
			assert.True(t, status.Ready)
			assert.Equal(t, 1, status.FlagSets)
			assert.Len(t, status.Objects, test.wantObject)

			require.Len(t, status.Invalid, 1)
			assert.Equal(t, connSrc+"/"+setOne+" / flags "+connSrc+"/"+fileA, status.Invalid[0].File)
			assert.Equal(t, test.wantKept, status.Invalid[0].KeptPrevious)
			assert.Len(t, logs.lines(failingLog), 1, "told once, not once per pass")
			assert.Empty(t, logs.lines(healedLog))

			healed := map[string]string{fileA: flagFile(3), fileB: flagFile(2)}
			rig.feed(setEvent(setOne, twoFileSet, healed), pass(setOne))

			assert.Empty(t, rig.cons.Status().Invalid)
			assert.Len(t, logs.lines(healedLog), 1)
		})
	}
}

// A file that keeps failing with another cause: the status says the new cause, so the failure is part of the version
// of the event (the files read are the same).
func TestConsumer_Handle_FailedFileChangesCause(t *testing.T) {
	t.Parallel()

	rig := newRig(t)

	missing := "flags src/flags/a.yaml: the object does not exist"
	rig.feed(partialSet(flagsource.ReasonNotFound, missing, 2), pass(setOne))
	require.Len(t, rig.cons.Status().Invalid, 1)
	assert.Equal(t, missing, rig.cons.Status().Invalid[0].Reason)

	rig.feed(partialSet(flagsource.ReasonNotFound, "flags src/flags/a.yaml: the store said no", 2), pass(setOne))
	require.Len(t, rig.cons.Status().Invalid, 1)
	assert.Equal(t, "flags src/flags/a.yaml: the store said no", rig.cons.Status().Invalid[0].Reason)
}

// A flag set file that cannot be read at all clears the details of its failing files, but a file that was failing is
// not well because of that: the recovery is told once, when the file reads again.
func TestConsumer_Handle_FailingFileIsNotHealedByAnUnreadableSet(t *testing.T) {
	t.Parallel()

	rig, logs := newLoggedRig(t)

	both := map[string]string{fileA: flagFile(1), fileB: flagFile(1)}
	rig.feed(setEvent(setOne, twoFileSet, both), pass(setOne))
	rig.feed(partialSet(flagsource.ReasonUnavailable, "flags src/flags/a.yaml: down", 2), pass(setOne))
	assert.Len(t, logs.lines(failingLog), 1)

	rig.feed(unreadable("the flag set file is gone for now"), pass(setOne))
	assert.Empty(t, logs.lines(healedLog), "a is still failing: nothing says it reads again")

	rig.feed(partialSet(flagsource.ReasonUnavailable, "flags src/flags/a.yaml: down", 3), pass(setOne))
	assert.Empty(t, logs.lines(healedLog))

	rig.feed(setEvent(setOne, twoFileSet, map[string]string{fileA: flagFile(4), fileB: flagFile(3)}), pass(setOne))
	assert.Len(t, logs.lines(healedLog), 1)
}
