package flagruntime

import (
	jsonv2 "encoding/json/v2"
	"fmt"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// schedule is the hand-off of the changes that time makes: a flag whose scheduled step took effect, or whose
// experimentation window opened or closed, since the last tick.
type schedule struct {
	// wake tells the loop of the engine that pending has something; it holds one token, so a burst is one wake-up.
	wake chan struct{}
	// last is the time of the last tick, zero before the first.
	last    time.Time
	pending []dated
	mu      sync.Mutex
}

// dated is the change of one flag set that time made, with the flag set it was computed on: a swap that replaced the
// flag set meanwhile makes it stale, and the swap already told the clients what they need.
type dated struct {
	set    *FlagSet
	change Change
}

// datedKeys is the sorted keys of the flags of the set that depend on the date, computed once: a flag set is immutable.
func (f *FlagSet) datedKeys() []string {
	f.datedOnce.Do(func() {
		for _, key := range f.sortedKeys() {
			if f.Flags[key].DependsOnDate() {
				f.dated = append(f.dated, key)
			}
		}
	})

	return f.dated
}

// ScheduleTick looks, for the time now, at what time changed since the previous tick: a scheduled step that became due
// or an experimentation window that opened or closed. For each flag set where the served flag differs it queues one
// change, in the shape of the change of a swap (an update of the flag, from the flag as it was served at the previous
// tick to the flag as it is served now), so that the streams and the notifiers tell their clients without waiting for
// their next poll. It queues nothing when no flag is served differently, and the first tick only records its time.
// Changes of several ticks that were not handed over yet merge like the changes of several swaps. The work is a read
// of the current runtime; the queue is the engine's, which takes the changes in its own loop. It returns the number of
// flag sets with a change. Call it from one goroutine, with the time of the clock of the relay.
func (e *Engine) ScheduleTick(now time.Time) int {
	e.sched.mu.Lock()
	from := e.sched.last
	e.sched.last = now
	e.sched.mu.Unlock()

	if from.IsZero() || !now.After(from) {
		return 0
	}

	cur := e.holder.Load()

	var found []dated

	for name, set := range cur.FlagSets {
		diff, ok := e.datedDiff(set, from, now)
		if !ok {
			continue
		}

		found = append(found, dated{set: set, change: Change{
			FlagSet: name, Diff: diff, Generation: cur.Generation, Snapshot: cur.Snapshot,
			Config: &ConfigIdentity{ModifiedAt: set.ModifiedAt, ETag: set.ConfigETag()},
		}})
	}

	if len(found) == 0 {
		return 0
	}

	e.sched.mu.Lock()
	e.sched.pending = append(e.sched.pending, found...)
	e.sched.mu.Unlock()

	select {
	case e.sched.wake <- struct{}{}:
	default:
	}

	return len(found)
}

// datedDiff is the update of the flags of the set that are served differently at now than at from.
func (e *Engine) datedDiff(set *FlagSet, from, now time.Time) (notifier.DiffCache, bool) {
	var diff notifier.DiffCache

	for _, key := range set.datedKeys() {
		flag := set.Flags[key]
		if !flag.CrossesBoundary(from, now) {
			continue
		}

		before, after, changed := flag.ChangedBetween(e.svc, from, now)
		if !changed {
			continue
		}

		if diff.Updated == nil {
			diff = notifier.DiffCache{
				Added: map[string]flagdef.Flag{}, Deleted: map[string]flagdef.Flag{},
				Updated: map[string]notifier.DiffUpdated{},
			}
		}

		diff.Updated[key] = notifier.DiffUpdated{
			Before: timedFlag{Flag: before, at: from}, After: timedFlag{Flag: after, at: now},
		}
	}

	return diff, diff.Updated != nil
}

// takeScheduled queues the changes that the ticks left, as the changes of a swap are queued (see enqueue). It runs in
// the loop of the engine. A change computed on a flag set that a swap replaced is dropped.
func (e *Engine) takeScheduled() {
	e.sched.mu.Lock()
	pending := e.sched.pending
	e.sched.pending = nil
	e.sched.mu.Unlock()

	for _, item := range pending {
		name := item.change.FlagSet
		if e.cur.FlagSets[name] != item.set {
			continue
		}

		change := item.change
		change.Generation, change.Snapshot = e.cur.Generation, e.cur.Snapshot

		_, known := e.announced[name]

		queued := e.queue.byName[name]
		if queued == nil {
			e.queue.push(&pendingChange{change: change, fromNothing: !known})
			e.announced[name] = struct{}{}

			continue
		}

		compose(&queued.change, &change)
		e.settle(queued)
	}
}

// timedFlag is a flag as it was served at a date: another value than the flag itself, so that a change between two
// dates is not dropped when changes are composed even when the flag is the same definition (an experimentation window
// that closed). It is the flag when it is encoded.
type timedFlag struct {
	flagdef.Flag

	at time.Time
}

// Internal returns the flag itself, so that a notifier reads it.
func (t timedFlag) Internal() *flagdef.InternalFlag {
	internal, _ := t.Flag.(*flagdef.InternalFlag)

	return internal
}

// MarshalJSON encodes the flag.
func (t timedFlag) MarshalJSON() ([]byte, error) {
	data, err := jsonv2.Marshal(t.Flag, jsonkit.Wire())
	if err != nil {
		return nil, fmt.Errorf("encoding the flag: %w", err)
	}

	return data, nil
}

