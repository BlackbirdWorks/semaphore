package flagdata_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
)

const (
	msgNotUsable = "flag data: a flag set file is not usable"
	msgMore      = "flag data: more flag set files are not usable than this log names; /info lists the first ones"
	connOther    = "other"
	brokenA      = "a: [unclosed"
	brokenB      = "a: {unclosed"
)

// logRecords is a log that a test reads back: one JSON record per line.
type logRecords struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

func (l *logRecords) Write(data []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	got, err := l.buf.Write(data)
	if err != nil {
		return got, fmt.Errorf("write: %w", err)
	}

	return got, nil
}

// String is everything that was logged.
func (l *logRecords) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.buf.String()
}

// warnings is the number of WARN records about a flag set file that is not usable.
func (l *logRecords) warnings(t *testing.T) int {
	t.Helper()

	l.mu.Lock()
	defer l.mu.Unlock()

	var total int

	for line := range strings.SplitSeq(strings.TrimSpace(l.buf.String()), "\n") {
		if line == "" {
			continue
		}

		if strings.Contains(line, `"msg":"`+msgNotUsable+`"`) && strings.Contains(line, `"level":"WARN"`) {
			total++
		}
	}

	return total
}

func (l *logRecords) levelCount(t *testing.T, level string) int {
	t.Helper()

	l.mu.Lock()
	defer l.mu.Unlock()

	return strings.Count(l.buf.String(), `"level":"`+level+`"`)
}

func newLoggedRig(t *testing.T) (*rig, *logRecords) {
	t.Helper()

	logs := &logRecords{}
	rec := &recorder{}
	clk := newFakeClock()

	cons := flagdata.New(&flagdata.Config{
		Applier: rec, Now: clk.Now, Logger: slog.New(slog.NewJSONHandler(logs, nil)),
	})

	return &rig{cons: cons, rec: rec, clk: clk}, logs
}

func otherPlace() flagsource.Scope {
	return flagsource.Scope{Connection: connOther, Prefix: "flagsets/"}
}

func setPlace() flagsource.Scope { return flagsource.Scope{Connection: connSrc, Prefix: dirSets} }

// logPass is the end of a pass with the places that are waiting and the places that could not be listed.
func logPass(waiting, down []flagsource.Scope, keys ...string) flagsource.Event {
	event := pass(keys...)
	event.Waiting = waiting

	for _, scope := range waiting {
		event.Incomplete = append(event.Incomplete, flagsource.Incomplete{Scope: scope})
	}

	for _, scope := range down {
		event.Incomplete = append(
			event.Incomplete,
			flagsource.Incomplete{Scope: scope, Reason: flagsource.ReasonUnavailable},
		)
	}

	return event
}

func logGoodSet() flagsource.Event {
	return setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)})
}

func logMissing(detail string) flagsource.Event { return unreadable(detail) }

// logBroken is a flag set file whose flag file does not parse: what is wrong is the content, the same bytes give the
// same version.
func logBroken(content string) flagsource.Event {
	return setEvent(setOne, setNoName, map[string]string{fileA: content})
}

// logBrokenAs is the flag set file of logBroken with the version of another event: the bytes differ, the version is the
// same (the store reported the same marker).
func logUnreadableAs(reason flagsource.Reason, detail string) flagsource.Event {
	event := unreadable(detail)
	event.Reason = reason

	return event
}

// logBrokenAt is logBroken whose store says it was modified at the given second (the marker is the content's).
func logBrokenAt(content string, second int) flagsource.Event {
	event := logBroken(content)
	event.Modified = time.Unix(int64(second), 0).UTC()

	for i := range event.Files {
		event.Files[i].Modified = event.Modified
	}

	return event
}

func noMarker(content string, second int) flagsource.Event {
	event := logBrokenAt(content, second)

	return *withoutMarker(&event)
}

func withoutMarker(event *flagsource.Event) *flagsource.Event {
	event.Marker = ""

	return event
}

func logBrokenAs(content string, same *flagsource.Event) flagsource.Event {
	event := logBroken(content)
	event.Marker = same.Marker

	return event
}

func TestLogs_BadFlagSetFilesAreToldOnceAReadIsComplete(t *testing.T) {
	t.Parallel()

	open := []flagsource.Scope{otherPlace()}
	missingA := "flags " + connSrc + "/" + fileA + ": the object does not exist"
	sameVersion := logBroken(brokenA)

	repeat := func(count int, events ...flagsource.Event) []flagsource.Event {
		out := make([]flagsource.Event, 0, len(events)*count)
		for range count {
			out = append(out, events...)
		}

		return out
	}

	tests := []struct {
		name     string
		events   []flagsource.Event
		wantWarn int
	}{
		{
			name: "the flag file arrives later in the first pull",
			events: []flagsource.Event{
				logMissing(missingA), logPass(open, nil, setOne),
				logGoodSet(), logPass(nil, nil, setOne),
			},
			wantWarn: 0,
		},
		{
			name:     "the flag file is still missing when the first pull completes",
			events:   []flagsource.Event{logMissing(missingA), logPass(open, nil, setOne), logPass(nil, nil, setOne)},
			wantWarn: 1,
		},
		{
			name: "ten more complete passes change nothing",
			events: append([]flagsource.Event{logMissing(missingA), logPass(nil, nil, setOne)},
				repeat(10, logPass(nil, nil, setOne))...),
			wantWarn: 1,
		},
		{
			name: "the problem clears and returns",
			events: []flagsource.Event{
				logMissing(missingA), logPass(nil, nil, setOne),
				logGoodSet(), logPass(nil, nil, setOne),
				logMissing(missingA), logPass(nil, nil, setOne),
			},
			wantWarn: 2,
		},
		{
			name: "the wording of the reason changes and the kind stays",
			events: []flagsource.Event{
				logMissing("flags a: timeout"), logPass(nil, nil, setOne),
				logMissing(missingA), logPass(nil, nil, setOne),
				logMissing("flags a: another wording"), logPass(nil, nil, setOne),
			},
			wantWarn: 1,
		},
		{
			name: "a missing file that becomes invalid content is told again",
			events: []flagsource.Event{
				logMissing(missingA), logPass(nil, nil, setOne),
				logBroken(brokenA), logPass(nil, nil, setOne),
				logBroken(brokenA), logPass(nil, nil, setOne),
			},
			wantWarn: 2,
		},
		{
			name: "two different parse errors of one version are told once",
			events: []flagsource.Event{
				logBroken(brokenA), logPass(nil, nil, setOne),
				logBrokenAs(brokenB, &sameVersion), logPass(nil, nil, setOne),
			},
			wantWarn: 1,
		},
		{
			name: "a problem that moves between two kinds that are not invalid is told again",
			events: []flagsource.Event{
				logMissing(missingA), logPass(nil, nil, setOne),
				logUnreadableAs(flagsource.ReasonRefused, "flags a: refused"), logPass(nil, nil, setOne),
			},
			wantWarn: 2,
		},
		{
			name: "the same broken content with a modification time that moves every pass is told once",
			events: []flagsource.Event{
				logBrokenAt(brokenA, 1), logPass(nil, nil, setOne),
				logBrokenAt(brokenA, 2), logPass(nil, nil, setOne),
				logBrokenAt(brokenA, 3), logPass(nil, nil, setOne),
			},
			wantWarn: 1,
		},
		{
			name: "broken content whose marker changes while the time moves is told once, its rule is the same",
			events: []flagsource.Event{
				logBrokenAt(brokenA, 1), logPass(nil, nil, setOne),
				logBrokenAt(brokenA, 2), logPass(nil, nil, setOne),
				logBrokenAt(brokenB, 3), logPass(nil, nil, setOne),
				logBrokenAt(brokenB, 4), logPass(nil, nil, setOne),
			},
			wantWarn: 1,
		},
		{
			name: "a source without a marker is judged by file and kind alone",
			events: []flagsource.Event{
				noMarker(brokenA, 1), logPass(nil, nil, setOne),
				noMarker(brokenB, 2), logPass(nil, nil, setOne),
			},
			wantWarn: 1,
		},
		{
			name: "a re-uploaded file that is still broken the same way is told once",
			events: []flagsource.Event{
				logBroken(brokenA), logPass(nil, nil, setOne),
				logBroken(brokenA), logPass(nil, nil, setOne),
				logBroken(brokenB), logPass(nil, nil, setOne),
				logBroken(brokenB), logPass(nil, nil, setOne),
			},
			wantWarn: 1,
		},
		{
			name: "a held file that is fixed and broken the same way again is told once",
			events: []flagsource.Event{
				logBroken(brokenA), logPass(nil, nil, setOne),
				logGoodSet(), logPass(nil, []flagsource.Scope{setPlace()}, setOne),
				logBroken(brokenA), logPass(nil, []flagsource.Scope{setPlace()}, setOne),
				logPass(nil, nil, setOne),
			},
			wantWarn: 1,
		},
		{
			name: "a held file that is fixed and broken again with the same rule is told once",
			events: []flagsource.Event{
				logBroken(brokenA), logPass(nil, nil, setOne),
				logBroken(brokenA), logPass(nil, nil, setOne),
				logGoodSet(), logPass(nil, []flagsource.Scope{setPlace()}, setOne),
				logBroken(brokenB), logPass(nil, []flagsource.Scope{setPlace()}, setOne),
				logPass(nil, nil, setOne),
				logPass(nil, nil, setOne),
			},
			wantWarn: 1,
		},
		{
			name: "a place that cannot be listed is not judged until it can",
			events: []flagsource.Event{
				logGoodSet(), logPass(nil, nil, setOne),
				logMissing(missingA), logPass(nil, []flagsource.Scope{setPlace()}, setOne),
				logPass(nil, []flagsource.Scope{setPlace()}, setOne),
			},
			wantWarn: 0,
		},
		{
			name: "a place that comes back is judged",
			events: []flagsource.Event{
				logGoodSet(), logPass(nil, nil, setOne),
				logMissing(missingA), logPass(nil, []flagsource.Scope{setPlace()}, setOne),
				logPass(nil, nil, setOne),
			},
			wantWarn: 1,
		},
		{
			name: "a problem that stays is not told again after a partial pass",
			events: []flagsource.Event{
				logMissing(missingA), logPass(nil, nil, setOne),
				logPass(nil, []flagsource.Scope{setPlace()}, setOne),
				logPass(nil, nil, setOne),
			},
			wantWarn: 1,
		},
		{
			name: "the place of the file is still waiting",
			events: []flagsource.Event{
				logMissing(missingA), logPass([]flagsource.Scope{setPlace()}, nil, setOne),
				logPass([]flagsource.Scope{setPlace()}, nil, setOne),
			},
			wantWarn: 0,
		},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			rig, logs := newLoggedRig(t)
			rig.feed(tcase.events...)

			assert.Equal(t, tcase.wantWarn, logs.warnings(t), "not usable records")

			if tcase.wantWarn > 0 || len(rig.cons.Status().Invalid) > 0 {
				// the status shows the truth at every moment, the log only waits
				assert.NotEmpty(t, rig.cons.Status().Invalid, "the status still names the problem")
			}
		})
	}
}

// The status names the problem while the log is silent.
func TestLogs_StatusShowsTheProblemWhileTheLogWaits(t *testing.T) {
	t.Parallel()

	rig, logs := newLoggedRig(t)
	rig.feed(logMissing("flags x: the object does not exist"), logPass([]flagsource.Scope{otherPlace()}, nil, setOne))

	status := rig.cons.Status()
	require.Len(t, status.Invalid, 1)
	assert.False(t, status.Ready)
	assert.Equal(t, 0, logs.levelCount(t, "WARN"))

	rig.feed(logPass(nil, nil, setOne))
	assert.Equal(t, 1, logs.levelCount(t, "WARN"))
}

func TestLogs_TheStartDeadlineTellsWhatIsStillWrong(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		logs := &logRecords{}
		rec := &recorder{}
		clk := newFakeClock()
		bound := time.Minute

		cons := flagdata.New(&flagdata.Config{
			Applier: rec, Now: clk.Now, Logger: slog.New(slog.NewJSONHandler(logs, nil)),
			StartDeadline: time.Now().Add(bound), Expected: []flagsource.Scope{otherPlace()},
		})

		events := make(chan flagsource.Event, 8)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})

		go func() {
			defer close(done)

			//nolint:errcheck // test checks concurrency or faults; return error not under test
			_ = cons.Run(ctx, events)
		}()

		events <- logMissing("flags a: the object does not exist")

		events <- logPass([]flagsource.Scope{otherPlace()}, nil, setOne)

		synctest.Wait()
		assert.Equal(t, 0, logs.warnings(t), "before the deadline")

		time.Sleep(bound)
		synctest.Wait()

		assert.True(t, cons.Status().StartTimedOut)
		assert.Equal(t, 0, logs.warnings(t), "at the deadline the one record is the error of the start")
		assert.Equal(t, 1, logs.levelCount(t, "ERROR"), "at the deadline")

		// the first pull ends later: what is still wrong is told once
		events <- logPass(nil, nil, setOne)

		synctest.Wait()
		assert.Equal(t, 1, logs.warnings(t), "after the first pull")

		cancel()
		<-done
	})
}

func (l *logRecords) lines(msg string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()

	var out []string

	for line := range strings.SplitSeq(strings.TrimSpace(l.buf.String()), "\n") {
		if strings.Contains(line, `"msg":"`+msg+`"`) {
			out = append(out, line)
		}
	}

	return out
}

func manyBroken(from, to int) ([]flagsource.Event, []string) {
	events := make([]flagsource.Event, 0, to-from)
	keys := make([]string, 0, to-from)

	for n := from; n < to; n++ {
		key := fmt.Sprintf("sets/f%03d.yaml", n)
		body := fmt.Sprintf("apiKeys: [key-%d]\nflags:\n  - {key: flags/a.yaml}\n", n)
		events = append(events, setEvent(key, body, map[string]string{fileA: brokenA}))
		keys = append(keys, key)
	}

	return events, keys
}

// The rule: at most 20 files are named at any moment; the rest are counted in one summary that is written when the
// count changes; an unchanged pass writes nothing; a file is named when a named one has cleared and a slot is free.
func TestLogs_ManyBadFilesAreSummarised(t *testing.T) {
	t.Parallel()

	rig, logs := newLoggedRig(t)

	events, keys := manyBroken(0, 25)
	rig.feed(events...)
	rig.feed(logPass(nil, nil, keys...))
	assert.Zero(t, logs.warnings(t), "nothing is told before the same content is seen on a second pass")

	rig.feed(logPass(nil, nil, keys...))
	assert.Equal(t, 20, logs.warnings(t), "named files")

	summary := logs.lines(msgMore)
	require.Len(t, summary, 1)
	assert.Contains(t, summary[0], `"more":5`)

	rig.feed(logPass(nil, nil, keys...))
	assert.Equal(t, 20, logs.warnings(t), "named files after a repeated pass")
	assert.Len(t, logs.lines(msgMore), 1, "summaries after a repeated pass")

	more, moreKeys := manyBroken(25, 26)
	rig.feed(more...)
	rig.feed(logPass(nil, nil, append(keys, moreKeys...)...), logPass(nil, nil, append(keys, moreKeys...)...))

	assert.Equal(t, 20, logs.warnings(t), "a new file past the cap is not named")
	assert.Len(t, logs.lines(msgMore), 2, "the count changed, so a second summary")
	assert.Contains(t, logs.lines(msgMore)[1], `"more":6`)
	assert.Len(t, rig.cons.Status().Invalid, 20, "the status lists the first problems")

	rig.feed(logPass(nil, nil, append(keys, moreKeys...)...))
	assert.Len(t, logs.lines(msgMore), 2, "the same count says nothing again")
}

// When the named files are fixed, the files that were not named get their names.
func TestLogs_FilesPastTheCapAreNamedWhenSlotsFree(t *testing.T) {
	t.Parallel()

	rig, logs := newLoggedRig(t)

	events, keys := manyBroken(0, 25)
	rig.feed(events...)
	rig.feed(logPass(nil, nil, keys...), logPass(nil, nil, keys...))
	require.Equal(t, 20, logs.warnings(t))

	// the first 20 files are gone: the other 5 are named, and no summary follows
	rig.feed(logPass(nil, nil, keys[20:]...))

	assert.Equal(t, 25, logs.warnings(t), "the other five are named")
	assert.Len(t, logs.lines(msgNotUsable), 25, "every file is named once")
	assert.Len(t, logs.lines(msgMore), 1, "no second summary: nothing is left unnamed")

	rig.feed(logPass(nil, nil, keys[20:]...))
	assert.Equal(t, 25, logs.warnings(t), "an unchanged pass names nothing")
}

// 45 bad files: 20 named and a summary of 25; unchanged passes write nothing; two cleared slots name two more.
func TestLogs_AnUnchangedPassNamesNothingNew(t *testing.T) {
	t.Parallel()

	rig, logs := newLoggedRig(t)

	events, keys := manyBroken(0, 45)
	rig.feed(events...)

	for range 3 {
		rig.feed(logPass(nil, nil, keys...))
	}

	assert.Equal(t, 20, logs.warnings(t), "named files")
	require.Len(t, logs.lines(msgMore), 1)
	assert.Contains(t, logs.lines(msgMore)[0], `"more":25`)

	rig.feed(logPass(nil, nil, keys[2:]...))

	assert.Equal(t, 22, logs.warnings(t), "two slots freed, two more files named")
	require.Len(t, logs.lines(msgMore), 2)
	assert.Contains(t, logs.lines(msgMore)[1], `"more":23`)
}
