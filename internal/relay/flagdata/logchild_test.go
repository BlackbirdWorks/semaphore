package flagdata_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
)

// flagFileMissing is the flag set file of alpha whose one flag file is not there (yet).
func flagFileMissing() flagsource.Event {
	event := setEvent(setOne, setNamed, nil)
	event.Failed = []flagsource.FileFailure{{
		Ref: ref(fileA), Kind: flagsource.FileFlags, Reason: flagsource.ReasonNotFound,
		Detail: "flags " + connSrc + "/" + fileA + ": the object does not exist", Position: 0,
	}}

	return event
}

func TestLogs_AMissingFlagFileSettlesLikeInvalidContent(t *testing.T) {
	t.Parallel()

	complete := logPass(nil, nil, setOne)
	partial := logPass(nil, []flagsource.Scope{setPlace()}, setOne)

	childMissing := func() flagsource.Event {
		return partialSet(flagsource.ReasonNotFound, "flags src/flags/a.yaml: the object does not exist", 2)
	}
	bothGood := func() flagsource.Event {
		return setEvent(setOne, twoFileSet, map[string]string{fileA: flagFile(1), fileB: flagFile(2)})
	}

	tests := []struct {
		name        string
		events      []flagsource.Event
		wantWarn    int
		wantHealed  int
		wantSetGood int
	}{
		{
			name:   "flag set file first, flag file on the next pass: no line",
			events: []flagsource.Event{flagFileMissing(), complete, goodNamed(), complete},
		},
		{
			name: "the flag file never arrives: one line after the second complete pass",
			events: []flagsource.Event{
				flagFileMissing(), complete, flagFileMissing(), complete, flagFileMissing(), complete,
			},
			wantWarn: 1,
		},
		{
			name: "it arrives after it was told: one recovery line",
			events: []flagsource.Event{
				flagFileMissing(), complete, flagFileMissing(), complete, goodNamed(), complete,
			},
			wantWarn: 1, wantSetGood: 1,
		},
		{
			name:   "a file of two that arrives on the next pass: no line",
			events: []flagsource.Event{childMissing(), complete, bothGood(), complete},
		},
		{
			name:     "a file of two that never arrives: one line, and one when it does",
			events:   []flagsource.Event{childMissing(), complete, childMissing(), complete, bothGood(), complete},
			wantWarn: 1, wantHealed: 1,
		},
		{
			name:   "a one pass gap of a file of two that is fixed has no recovery line",
			events: []flagsource.Event{childMissing(), complete, bothGood(), complete, bothGood(), complete},
		},
		{
			name:   "an incomplete pass is not the second observation of a file of two",
			events: []flagsource.Event{childMissing(), complete, childMissing(), partial},
		},
		{
			name: "a told file of two keeps its mark through an incomplete pass",
			events: []flagsource.Event{
				childMissing(), complete, childMissing(), complete, childMissing(), partial, bothGood(), complete,
			},
			wantWarn: 1, wantHealed: 1,
		},
		{
			name:   "a one pass gap that is fixed has no recovery line",
			events: []flagsource.Event{flagFileMissing(), complete, goodNamed(), complete, goodNamed(), complete},
		},
		{
			name:   "an incomplete pass between two complete ones is not a second observation",
			events: []flagsource.Event{flagFileMissing(), complete, flagFileMissing(), partial},
		},
		{
			name: "an incomplete pass does not reset what was told",
			events: []flagsource.Event{
				flagFileMissing(), complete, flagFileMissing(), complete, flagFileMissing(), partial,
				flagFileMissing(), complete,
			},
			wantWarn: 1,
		},
		{
			name: "invalid content that is unreadable for one pass is still told valid again",
			events: []flagsource.Event{
				noSource(setNamed), complete, noSource(setNamed), complete,
				logUnreadableAs(flagsource.ReasonRefused, "the store said no"), complete, goodNamed(), complete,
			},
			wantWarn: 2, wantSetGood: 1,
		},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			rig, logs := newLoggedRig(t)
			rig.feed(tcase.events...)

			assert.Equal(t, tcase.wantWarn, logs.warnings(t), "not usable records")
			assert.Len(t, logs.lines(healedLog), tcase.wantHealed, "recovered file records")
			assert.Len(t, logs.lines(msgSetValid), tcase.wantSetGood, "valid again records")
		})
	}
}

func TestLogs_AFileProblemOfAFlagSetNamesTheSetAndWhatIsServed(t *testing.T) {
	t.Parallel()

	rig, logs := newLoggedRig(t)
	complete := logPass(nil, nil, setOne)
	rig.feed(partialSet(flagsource.ReasonNotFound, "flags src/flags/a.yaml: the object does not exist", 2), pass(setOne),
		partialSet(flagsource.ReasonNotFound, "flags src/flags/a.yaml: the object does not exist", 2), complete)

	lines := logs.lines(failingLog)
	require.Len(t, lines, 1)

	assert.Contains(t, lines[0], `"flagSet":"one"`)
	assert.Contains(t, lines[0], `"serving":"the file is not served until it is fixed, the other files of the flag set are served"`)
	assert.NotContains(t, lines[0], "the flag set is not served")
}
