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
	msgReady     = "flag data: a flag set is ready"
	connOther    = "other"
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

// count is the number of records with the message at the level.
func (l *logRecords) count(t *testing.T, msg, level string) int {
	t.Helper()

	l.mu.Lock()
	defer l.mu.Unlock()

	var total int

	for line := range strings.SplitSeq(strings.TrimSpace(l.buf.String()), "\n") {
		if line == "" {
			continue
		}

		if strings.Contains(line, `"msg":"`+msg+`"`) && strings.Contains(line, `"level":"`+level+`"`) {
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

func TestLogs_BadFlagSetFilesAreToldOnceAReadIsComplete(t *testing.T) {
	t.Parallel()

	open := []flagsource.Scope{otherPlace()}
	missingA := "flags " + connSrc + "/" + fileA + ": the object does not exist"

	repeat := func(count int, events ...flagsource.Event) []flagsource.Event {
		out := make([]flagsource.Event, 0, len(events)*count)
		for range count {
			out = append(out, events...)
		}

		return out
	}

	tests := []struct {
		name      string
		events    []flagsource.Event
		wantWarn  int
		wantReady int
	}{
		{
			name: "the flag file arrives later in the first pull",
			events: []flagsource.Event{
				logMissing(missingA), logPass(open, nil, setOne),
				logGoodSet(), logPass(nil, nil, setOne),
			},
			wantWarn: 0, wantReady: 1,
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
			wantWarn: 2, wantReady: 1,
		},
		{
			name: "the wording of the reason changes and the class stays",
			events: []flagsource.Event{
				logMissing("flags a: timeout"), logPass(nil, nil, setOne),
				logMissing(missingA), logPass(nil, nil, setOne),
				logMissing("flags a: another wording"), logPass(nil, nil, setOne),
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
			wantWarn: 0, wantReady: 1,
		},
		{
			name: "a place that comes back is judged",
			events: []flagsource.Event{
				logGoodSet(), logPass(nil, nil, setOne),
				logMissing(missingA), logPass(nil, []flagsource.Scope{setPlace()}, setOne),
				logPass(nil, nil, setOne),
			},
			wantWarn: 1, wantReady: 1,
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

			assert.Equal(t, tcase.wantWarn, logs.count(t, msgNotUsable, "WARN"), "not usable records")
			assert.Equal(t, tcase.wantReady, logs.count(t, msgReady, "INFO"), "ready records")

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
			StartDeadline: time.Now().Add(bound),
		})

		events := make(chan flagsource.Event, 8)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})

		go func() {
			defer close(done)

			_ = cons.Run(ctx, events)
		}()

		events <- logMissing("flags a: the object does not exist")

		events <- logPass([]flagsource.Scope{otherPlace()}, nil, setOne)

		synctest.Wait()
		assert.Equal(t, 0, logs.count(t, msgNotUsable, "WARN"), "before the deadline")

		time.Sleep(bound)
		synctest.Wait()

		assert.True(t, cons.Status().StartTimedOut)
		assert.Equal(t, 1, logs.count(t, msgNotUsable, "WARN"), "at the deadline")

		// the first pull ends later with the same problem: no second record
		events <- logPass(nil, nil, setOne)

		synctest.Wait()
		assert.Equal(t, 1, logs.count(t, msgNotUsable, "WARN"), "after the first pull")

		cancel()
		<-done
	})
}
