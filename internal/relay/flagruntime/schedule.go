package flagruntime

import (
	jsonv2 "encoding/json/v2"
	"fmt"
	"slices"
	"strconv"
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
	// last is the time of the last tick, zero before the first. It never goes back: a clock that moves back and forward
	// again does not announce a step twice.
	last    time.Time
	pending []dated
	mu      sync.Mutex
}

// dated is the change of one flag set that time made, with the flag set it was computed on and the window it covers: a
// swap that replaced the flag set meanwhile makes it stale, and it is computed again on the new flag set for the same
// window, so that a step that fell in the window is announced once.
type dated struct {
	set      *FlagSet
	from, to time.Time
	change   Change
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

// boundDates is the sorted dates at which a flag of the set may be served differently, each once, computed once.
func (f *FlagSet) boundDates() []time.Time {
	f.boundsOnce.Do(func() {
		for _, key := range f.datedKeys() {
			f.Flags[key].Boundaries(func(date time.Time) { f.bounds = append(f.bounds, date) })
		}

		slices.SortFunc(f.bounds, time.Time.Compare)
		f.bounds = slices.CompactFunc(f.bounds, time.Time.Equal)
	})

	return f.bounds
}

// stampBase is the base of the text of a [FlagSet.Stamp].
const stampBase = 36

// servedSince records the time the flag set is first served, once: the dates before it are what the flag set was built
// with, not steps that took effect while it was served, so the stamp does not name them and the id of its events stays
// the ETag until a date passes.
func (f *FlagSet) servedSince(at time.Time) time.Time {
	f.sinceOnce.Do(func() { f.since = at.UnixNano() })

	return time.Unix(0, f.since)
}

// Stamp names the scheduled steps of the flag set that have taken effect since it was first served, at the time: empty
// when none has, else the latest date (a step, the start or the end of an experimentation window) after the first
// serving of the flag set that is not after the time. Every replica that serves the flag set from before the date gives
// the same text. The change streams put it in the id of their events (see [stream.ConfigIdentity.ID]). Two searches in
// the sorted dates.
func (f *FlagSet) Stamp(at time.Time) string {
	since := f.servedSince(at)
	bounds := f.boundDates()

	idx, _ := slices.BinarySearchFunc(bounds, at, func(date, target time.Time) int {
		if date.After(target) {
			return 1
		}

		return -1
	})
	if idx == 0 || !bounds[idx-1].After(since) {
		return ""
	}

	return strconv.FormatInt(bounds[idx-1].UnixNano(), stampBase)
}

// dueIn reports whether a date of the flag set lies in [from, to]: one search in the sorted dates, so a tick with
// nothing due costs one comparison for the flag set, however many flags it has.
func (f *FlagSet) dueIn(from, to time.Time) bool {
	bounds := f.boundDates()

	idx, _ := slices.BinarySearchFunc(bounds, from, func(date, target time.Time) int { return date.Compare(target) })

	return idx < len(bounds) && !bounds[idx].After(to)
}

// ScheduleTick looks, for the time now, at what time changed since the previous tick: a scheduled step that became due
// or an experimentation window that opened or closed. For each flag set where the served flag differs it queues one
// change, in the shape of the change of a swap (an update of the flag, from the flag as it was served at the previous
// tick to the flag as it is served now), so that the streams and the notifiers tell their clients without waiting for
// their next poll. It queues nothing when no flag is served differently, and the first tick only records its time. A
// tick whose time is not after the previous one does nothing and keeps that time: a clock that moves back does not make
// the same step news again when it moves forward. Changes of several ticks that were not handed over yet merge like the
// changes of several swaps, and a flag set that a swap replaced before its change was taken is computed again on the
// new one. The work is a read of the current runtime; the queue is the engine's, which takes the changes in its own
// loop. A flag set with no date in the window costs one search. It returns the number of flag sets with a change.
// Call it from one goroutine, with the time of the clock of the relay.
func (e *Engine) ScheduleTick(now time.Time) int {
	e.sched.mu.Lock()
	from := e.sched.last

	if from.IsZero() || now.After(from) {
		e.sched.last = now
	}

	e.sched.mu.Unlock()

	if from.IsZero() || !now.After(from) {
		return 0
	}

	cur := e.holder.Load()

	var found []dated

	for name, set := range cur.FlagSets {
		if !set.dueIn(from, now) {
			continue
		}

		diff, ok := e.datedDiff(set, from, now)
		if !ok {
			continue
		}

		found = append(found, dated{set: set, from: from, to: now, change: Change{
			FlagSet: name, Diff: diff, Generation: cur.Generation, Snapshot: cur.Snapshot,
			Config: &ConfigIdentity{ModifiedAt: set.ModifiedAt, ETag: set.ConfigETag(), Stamp: set.Stamp(now)},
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

// datedDiff is the update of the flags of the set that are served differently at the end of the window than at its
// start.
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
// the loop of the engine, and at the start of the queuing of a swap, so that a step that fell in the window of a round
// is merged with the change of the swap and not lost. A change computed on a flag set that a swap replaced is computed
// again on the new flag set for the same window; one for a flag set that is gone is dropped.
func (e *Engine) takeScheduled() {
	e.sched.mu.Lock()
	pending := e.sched.pending
	e.sched.pending = nil
	e.sched.mu.Unlock()

	for idx := range pending {
		item := &pending[idx]
		name := item.change.FlagSet

		set, present := e.cur.FlagSets[name]
		if !present {
			continue
		}

		change := item.change
		change.Generation, change.Snapshot = e.cur.Generation, e.cur.Snapshot

		if set != item.set {
			diff, changed := e.datedDiff(set, item.from, item.to)
			if !changed {
				continue
			}

			change.Diff = diff
			change.Config = &ConfigIdentity{
				ModifiedAt: set.ModifiedAt, ETag: set.ConfigETag(), Stamp: set.Stamp(item.to),
			}
		}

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

// markServed records the time the flag sets of the runtime start to be served (see [FlagSet.Stamp]). A flag set that
// was served before keeps its time.
func (r *Runtime) markServed(now time.Time) {
	for _, set := range r.FlagSets {
		set.servedSince(now)
	}

	if r.Public != nil {
		r.Public.servedSince(now)
	}
}
