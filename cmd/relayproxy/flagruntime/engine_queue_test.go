package flagruntime_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/controlplane"
)

// Names and events of the tests of the queue of the engine.
const (
	stayName      = "aa-stay"
	sentinelName  = "zz-sentinel"
	tmpName       = "tmp"
	otherName     = "other"
	stayUpdated   = stayName + ":~x"
	tmpAddedX     = tmpName + ":+x"
	tmpRemovedX   = tmpName + ":-x,removed"
	otherAddedX   = otherName + ":+x"
	flagsStayFile = "fs"
	flagsTmpFile  = "tmpflags"
	flagsOthFile  = "otherflags"
)

// content of a flag set of a step.
type flagSetKind int

const (
	kindGone  flagSetKind = iota // the flag set is withdrawn
	kindEmpty                    // the flag set has no flag
	kindX                        // the flag set has the flag x
	kindY                        // the flag set has the flag y
)

// queueStep is one generation fed to an engine whose consumer does not read unless the step says so.
type queueStep struct {
	name       string
	reads      []string
	tmp        flagSetKind
	other      flagSetKind
	wantEvents int
	fill       bool
}

func (k flagSetKind) object() flagruntime.Object {
	switch k {
	case kindX:
		return flagsObj(1, "x")
	case kindY:
		return flagsObj(2, "y")
	case kindGone, kindEmpty:
	}

	return obj(flagruntime.KindFlags, []byte("{}\n"))
}

// describe writes a change as one string: the flag set, then the added (+), updated (~) and deleted (-) flags in
// that order, then "removed".
func describe(change flagruntime.Change) string {
	var parts []string

	for _, key := range sortedKeys(change.Diff.Added) {
		parts = append(parts, "+"+key)
	}

	for _, key := range sortedKeys(change.Diff.Updated) {
		parts = append(parts, "~"+key)
	}

	for _, key := range sortedKeys(change.Diff.Deleted) {
		parts = append(parts, "-"+key)
	}

	if change.Removed {
		parts = append(parts, "removed")
	}

	return change.FlagSet + ":" + strings.Join(parts, ",")
}

// queueRig feeds generations to an engine with a change channel of one: the first change that nobody reads fills the
// channel, and every later change waits in the queue of the engine, where it can be merged or cancelled.
type queueRig struct {
	*rig

	generation uint64
	fillValue  int
	delivered  int
	emitted    int
}

func newQueueRig(t *testing.T) *queueRig {
	t.Helper()

	harness := &queueRig{rig: newRig(t, flagruntime.Hooks{}, flagruntime.WithChangeBuffer(1))}
	harness.start()

	return harness
}

// generationOf builds the content of the next generation: the flag set that keeps the channel full, then "tmp" and
// "other" as the step says, then optionally the sentinel flag set.
func (q *queueRig) generationOf(t *testing.T, step *queueStep, sentinel bool) *flagruntime.Content {
	t.Helper()

	name := step.name
	if name == "" {
		name = tmpName
	}

	sets := []controlplane.FlagSet{fset(stayName, src(flagsStayFile), "key-stay")}
	files := objs{flagsStayFile: flagsObj(q.fillValue, "x")}

	for _, kept := range []struct {
		name, file string
		kind       flagSetKind
	}{{name, flagsTmpFile, step.tmp}, {otherName, flagsOthFile, step.other}} {
		if kept.kind == kindGone {
			continue
		}

		sets = append(sets, fset(kept.name, src(kept.file), "key-"+kept.name))
		files[kept.file] = kept.kind.object()
	}

	if sentinel {
		sets = append(sets, fset(sentinelName, src(flagsStayFile), "key-sentinel"))
	}

	files[setsName] = setsObj(t, sets...)
	q.generation++

	return content(q.generation, files)
}

// awaitEmitted waits until the engine has handed the given number of changes to the channel.
func (q *queueRig) awaitEmitted(total int) {
	q.t.Helper()

	for q.emitted < total {
		q.nextEmitted()

		q.emitted++
	}
}

// run feeds a step and, as the step says, keeps the channel full or reads what waits.
func (q *queueRig) run(t *testing.T, idx int, step *queueStep) {
	t.Helper()

	if step.fill {
		q.fillValue++
	}

	res := q.feed(q.generationOf(t, step, false))

	require.Equal(t, step.wantEvents, res.Events, "events of step %d", idx)

	if step.fill {
		q.awaitEmitted(q.delivered + 1)
	}

	got := make([]string, 0, len(step.reads))
	for range step.reads {
		got = append(got, describe(q.nextChange()))
	}

	q.delivered += len(got)

	q.awaitEmitted(q.delivered)

	require.ElementsMatch(t, step.reads, got, "changes read at step %d", idx)
}

// flush reads what waits, up to the change of the sentinel flag set that was created last.
func (q *queueRig) flush(t *testing.T, last *queueStep) []string {
	t.Helper()

	q.feed(q.generationOf(t, last, true))

	read := []string{}

	for {
		change := q.nextChange()
		if change.FlagSet == sentinelName {
			return read
		}

		read = append(read, describe(change))
	}
}

// prelude makes the consumer know the flag set "aa-stay", then leaves one more change of it in the channel: from
// there on every other change waits in the queue until the test reads.
func (q *queueRig) prelude(t *testing.T) {
	t.Helper()

	q.fillValue = 1

	res := q.feed(q.generationOf(t, &queueStep{}, false))

	require.Equal(t, 1, res.Events)
	assert.Equal(t, stayName+":+x", describe(q.nextChange()))

	q.delivered = 1
	q.run(t, 0, &queueStep{fill: true, wantEvents: 1})
}

// The queue of the engine holds at most one change per flag set, merges the changes of a flag set that wait together
// and drops one that cancels out. The channel of the consumer has room for one change and holds the change of the
// flag set aa-stay, so the changes of the other flag sets wait in the queue; a step that reads empties the
// channel and the queue.
func TestEngineQueuesTheEventsOfTheFlagSets(t *testing.T) {
	t.Parallel()

	both := []string{stayUpdated, tmpAddedX}

	tests := []struct {
		name      string
		steps     []queueStep
		wantFlush []string
	}{
		{
			name:      "two flag sets created in one round: one event each",
			steps:     []queueStep{{tmp: kindX, other: kindX, wantEvents: 2}},
			wantFlush: []string{stayUpdated, tmpAddedX, otherAddedX},
		},
		{
			name:      "a change merged into a waiting one counts once",
			steps:     []queueStep{{tmp: kindX, wantEvents: 1}, {tmp: kindY, wantEvents: 1}},
			wantFlush: []string{stayUpdated, tmpName + ":+y"},
		},
		{
			name:      "created and withdrawn while waiting: it cancels out",
			steps:     []queueStep{{tmp: kindX, wantEvents: 1}, {}},
			wantFlush: []string{stayUpdated},
		},
		{
			name:      "a flag gained and lost while waiting: it cancels out",
			steps:     []queueStep{{tmp: kindEmpty}, {tmp: kindX, wantEvents: 1}, {tmp: kindEmpty}},
			wantFlush: []string{stayUpdated},
		},
		{
			name:      "gained a flag, lost it, withdrawn before any read: no event",
			steps:     []queueStep{{tmp: kindEmpty}, {tmp: kindX, wantEvents: 1}, {tmp: kindEmpty}, {}},
			wantFlush: []string{stayUpdated},
		},
		{
			name:      "one flag set cancels out while the other is merged",
			steps:     []queueStep{{tmp: kindX, other: kindX, wantEvents: 2}, {other: kindY, wantEvents: 1}},
			wantFlush: []string{stayUpdated, otherName + ":+y"},
		},
		{
			name:      "a known flag set that is withdrawn: its removal is one event",
			steps:     []queueStep{{tmp: kindX, wantEvents: 1, reads: both}, {wantEvents: 1}},
			wantFlush: []string{tmpRemovedX},
		},
		{
			name:  "a round that changes nothing queues nothing",
			steps: []queueStep{{tmp: kindX, wantEvents: 1, reads: both}, {tmp: kindX}},
		},
		{
			name: "created and read, then withdrawn: the removal waits",
			steps: []queueStep{
				{tmp: kindX, wantEvents: 1, reads: both}, {tmp: kindX, fill: true, wantEvents: 1}, {wantEvents: 1},
			},
			wantFlush: []string{stayUpdated, tmpRemovedX},
		},
		{
			name: "created and read, flag lost and regained while waiting: one update",
			steps: []queueStep{
				{tmp: kindX, wantEvents: 1, reads: both},
				{tmp: kindX, fill: true, wantEvents: 1},
				{tmp: kindEmpty, wantEvents: 1},
				{tmp: kindX, wantEvents: 1},
			},
			wantFlush: []string{stayUpdated, tmpName + ":~x"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			harness := newQueueRig(t)
			harness.prelude(t)

			for idx := range tt.steps {
				harness.run(t, idx+1, &tt.steps[idx])
			}

			last := tt.steps[len(tt.steps)-1]
			last.reads = nil

			assert.ElementsMatch(t, tt.wantFlush, harness.flush(t, &last))
		})
	}
}

// Flag sets that come and go, with or without a consumer that reads, leave nothing behind: with a consumer that reads
// every event each flag set is announced and removed once, and with one that reads nothing no event of them is left
// when it reads at last.
func TestEngineTrackingStaysBoundedUnderCreateAndWithdrawCycles(t *testing.T) {
	t.Parallel()

	const cycles = 2000

	tests := []struct {
		name      string
		wantFlush []string
		reader    bool
	}{
		{name: "a consumer that reads every event", reader: true},
		{name: "a consumer that reads nothing", wantFlush: []string{stayUpdated}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			harness := newQueueRig(t)
			harness.prelude(t)

			for cycle := range cycles {
				name := fmt.Sprintf("tmp-%d", cycle)
				create := queueStep{name: name, tmp: kindX, wantEvents: 1}
				withdraw := queueStep{name: name, wantEvents: 1}

				switch {
				case !tt.reader:
					withdraw.wantEvents = 0
				case cycle == 0:
					create.reads = []string{stayUpdated, name + ":+x"}
					withdraw.reads = []string{name + ":-x,removed"}
				default:
					create.reads = []string{name + ":+x"}
					withdraw.reads = []string{name + ":-x,removed"}
				}

				harness.run(t, 2*cycle+1, &create)
				harness.run(t, 2*cycle+2, &withdraw)
			}

			assert.ElementsMatch(t, tt.wantFlush, harness.flush(t, &queueStep{}))
		})
	}
}
