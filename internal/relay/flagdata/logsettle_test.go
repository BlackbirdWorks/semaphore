package flagdata_test

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
)

const (
	msgSetValid = "flag data: a flag set file that was reported is valid again"
	setNamed    = "name: alpha\napiKeys: [key-a]\nflags:\n  - {key: flags/a.yaml}\n"
)

// noSource is a flag set file whose flag file is not there: the flag set has no source, which is invalid.
func noSource(body string) flagsource.Event { return setEvent(setOne, body, nil) }

func goodNamed() flagsource.Event {
	return setEvent(setOne, setNamed, map[string]string{fileA: flagFile(1)})
}

func TestLogs_ABadFlagSetFileIsToldOnceAfterItSettles(t *testing.T) {
	t.Parallel()

	repeat := func(count int, events ...flagsource.Event) []flagsource.Event {
		out := make([]flagsource.Event, 0, len(events)*count)
		for range count {
			out = append(out, events...)
		}

		return out
	}

	complete := logPass(nil, nil, setOne)

	// changing is a tool that rewrites the file with a new stamp before every pass, the rule broken the same
	changing := func(count int, build func(string) flagsource.Event, end flagsource.Event) []flagsource.Event {
		out := make([]flagsource.Event, 0, 2*count)
		for i := range count {
			out = append(out, build(setNamed+"# stamp "+strconv.Itoa(i)+"\n"), end)
		}

		return out
	}

	tests := []struct {
		name      string
		events    []flagsource.Event
		wantWarn  int
		wantValid int
	}{
		{
			name:     "invalid and unchanged over ten passes",
			events:   repeat(10, noSource(setNamed), complete),
			wantWarn: 1,
		},
		{
			name:   "a gap between two writes: invalid for one pass, valid on the next",
			events: []flagsource.Event{noSource(setNamed), complete, goodNamed(), complete},
		},
		{
			name: "changed and still invalid with the same rule is told once",
			events: []flagsource.Event{
				noSource(setNamed), complete, noSource(setNamed), complete,
				noSource(setNamed + "# edited\n"), complete, noSource(setNamed + "# edited\n"), complete,
			},
			wantWarn: 1,
		},
		{
			name:     "invalid with other content on every pass, one rule: told once, not never and not every time",
			events:   changing(10, noSource, complete),
			wantWarn: 1,
		},
		{
			name: "invalid with other content on every pass and then fixed: told valid again",
			events: append(changing(4, noSource, complete),
				goodNamed(), complete, goodNamed(), complete),
			wantWarn: 1, wantValid: 1,
		},
		{
			name: "a pass that cannot list the place between two complete ones does not reset the wait",
			events: []flagsource.Event{
				noSource(setNamed), complete,
				noSource(setNamed), logPass(nil, []flagsource.Scope{setPlace()}, setOne),
				noSource(setNamed), complete,
			},
			wantWarn: 1,
		},
		{
			name: "told, then a pass that cannot list the place, then complete again: not told twice",
			events: []flagsource.Event{
				noSource(setNamed), complete, noSource(setNamed), complete,
				noSource(setNamed), logPass(nil, []flagsource.Scope{setPlace()}, setOne),
				noSource(setNamed), complete, noSource(setNamed), complete,
			},
			wantWarn: 1,
		},
		{
			name: "another rule broken is told once more",
			events: []flagsource.Event{
				noSource(setNamed), complete, noSource(setNamed), complete,
				noSource("name: Not_Valid\napiKeys: [key-a]\n"), complete,
				noSource("name: Not_Valid\napiKeys: [key-a]\n"), complete,
			},
			wantWarn: 2,
		},
		{
			name: "fixed after it was told is told valid again once",
			events: []flagsource.Event{
				noSource(setNamed), complete, noSource(setNamed), complete,
				goodNamed(), complete, goodNamed(), complete,
			},
			wantWarn: 1, wantValid: 1,
		},
		{
			name:   "fixed before it was told says nothing",
			events: []flagsource.Event{noSource(setNamed), complete, goodNamed(), complete, goodNamed(), complete},
		},
		{
			name: "the file is deleted after it was told: no line",
			events: []flagsource.Event{
				noSource(setNamed), complete, noSource(setNamed), complete, gone(setOne), logPass(nil, nil),
				logPass(nil, nil),
			},
			wantWarn: 1,
		},
		{
			name: "the file is deleted while it settles and comes back the same: it settles again",
			events: []flagsource.Event{
				noSource(setNamed), complete, gone(setOne), logPass(nil, nil), noSource(setNamed), complete,
			},
		},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			rig, logs := newLoggedRig(t)
			rig.feed(tcase.events...)

			assert.Equal(t, tcase.wantWarn, logs.warnings(t), "not usable records")
			assert.Len(t, logs.lines(msgSetValid), tcase.wantValid, "valid again records")
		})
	}
}

func TestLogs_AnInvalidFlagSetFileDoesNotStopOthersAndTheReportNamesIt(t *testing.T) {
	t.Parallel()

	const other = "sets/other.yaml"

	rig, logs := newLoggedRig(t)
	otherSet := setEvent(other, "apiKeys: [key-o]\nflags:\n  - {key: flags/o.yaml}\n",
		map[string]string{"flags/o.yaml": flagFile(2)})
	complete := logPass(nil, nil, setOne, other)

	rig.feed(otherSet, noSource(setNamed), complete)
	assert.Equal(t, 1, rig.cons.Status().FlagSets, "the other flag set serves from the first pass")
	assert.Zero(t, logs.warnings(t), "nothing is told on the first pass")

	rig.feed(otherSet, noSource(setNamed), complete)
	assert.Equal(t, 1, rig.cons.Status().FlagSets, "the other flag set still serves")

	lines := logs.lines(msgNotUsable)
	require.Len(t, lines, 1, "only the invalid file is told")

	line := lines[0]
	assert.Contains(t, line, `"file":"src/`+setOne+`"`)
	assert.Contains(t, line, `"flagSet":"alpha"`)
	assert.Contains(t, line, "needs at least one source")
	assert.Contains(t, line, `"serving":"the flag set is not served until the file is fixed"`)
	assert.NotContains(t, line, other)
}

// Files that come and go leave nothing behind: after ten thousand invalid files were told and deleted, a file of the
// same name starts its wait afresh (it is not told on its first pass, and it is told on its second), and every one of
// the ten thousand was told exactly once.
func TestLogs_TheMemoryOfToldFilesGoesWithTheFiles(t *testing.T) {
	t.Parallel()

	const files = 10000

	rig, logs := newLoggedRig(t)

	key := func(i int) string { return "sets/f" + strconv.Itoa(i) + ".yaml" }

	for i := range files {
		complete := logPass(nil, nil, key(i))
		rig.feed(setEvent(key(i), setNamed, nil), complete, setEvent(key(i), setNamed, nil), complete, gone(key(i)),
			logPass(nil, nil))
	}

	assert.Len(t, logs.lines(msgNotUsable), files, "each file told once")

	again := logPass(nil, nil, key(0))
	rig.feed(setEvent(key(0), setNamed, nil), again)
	assert.Len(t, logs.lines(msgNotUsable), files, "a first pass of a returning file is not told")

	rig.feed(setEvent(key(0), setNamed, nil), again)
	assert.Len(t, logs.lines(msgNotUsable), files+1, "its second pass is")
}
