package flagruntime

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

// stampBase is the base of the text of a [FlagSet.Stamp].
const stampBase = 36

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

// timedFlag is a flag as it was served at a date: another value than the flag itself, so that a change between two
// dates is not dropped when changes are composed even when the flag is the same definition (an experimentation window
// that closed). It is the flag when it is encoded.
type timedFlag struct {
	flagdef.Flag

	at time.Time
	// stored is the flag as the flag set stores it when the flag uses segments, nil when it uses none: a change notice
	// shows a flag that uses segments as the configuration route serves it, the stored flag refused, and not the flag
	// as it is served at the date (a step may set its version, metadata or tracking of events, which that route does not
	// show).
	stored *flagdef.InternalFlag
	// set and key resolve the in-process form lazily when InProcessForm is called (see [reevaluated]).
	set *FlagSet
	key string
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

// Stamp names the scheduled steps of the flag set that have taken effect at the time: empty when no date of the flag
// set has passed, else the latest date (a step, the start or the end of an experimentation window) that is not after
// the time, whenever it passed. It is a function of the content of the flag set and of the time alone, so every
// replica, and a relay after a restart, gives the same text for the same content at the same time. The change streams
// put it in the id of their events (see [stream.ConfigIdentity.ID]). One search in the sorted dates.
func (f *FlagSet) Stamp(at time.Time) string {
	bounds := f.boundDates()

	idx, _ := slices.BinarySearchFunc(bounds, at, func(date, target time.Time) int {
		if date.After(target) {
			return 1
		}

		return -1
	})
	if idx == 0 {
		return ""
	}

	return stampOf(bounds[idx-1])
}

// stampOf is the text of a date: its nanoseconds since the epoch, in base 36. Those do not fit 64 bits for a year
// before 1678 or after 2262 (a flag file may write 0001-01-01 or 9999-12-31), and a wrapped count would give two dates
// 584 years apart the same text: such a date is its seconds and nanoseconds, behind a "~" that a count never has.
func stampOf(date time.Time) string {
	if date.Equal(time.Unix(0, date.UnixNano())) {
		return strconv.FormatInt(date.UnixNano(), stampBase)
	}

	seconds := strconv.FormatInt(date.Unix(), stampBase)

	return "~" + seconds + "." + strconv.FormatInt(int64(date.Nanosecond()), stampBase)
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

	if now.After(from) {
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

	if cur.Public != nil && cur.Public.dueIn(from, now) {
		if diff, ok := e.datedDiff(cur.Public, from, now); ok {
			found = append(found, dated{set: cur.Public, from: from, to: now, change: Change{
				FlagSet: PublicName, Diff: diff, Generation: cur.Generation, Snapshot: cur.Snapshot,
				Config: &ConfigIdentity{
					ModifiedAt: cur.Public.ModifiedAt,
					ETag:       cur.Public.ConfigETag(),
					Stamp:      cur.Public.Stamp(now),
				},
			}})
		}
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

		stored := set.storedRefused(key)

		diff.Updated[key] = notifier.DiffUpdated{
			Before: timedFlag{Flag: before, at: from, stored: stored, set: set, key: key},
			After:  timedFlag{Flag: after, at: now, stored: stored, set: set, key: key},
		}
	}

	return diff, diff.Updated != nil
}

// takeScheduled queues the changes that the ticks left, as the changes of a swap are queued (see enqueue). It runs in
// the loop of the engine, and at the start of the queuing of a swap, so that a step that fell in the window of a round
// is merged with the change of the swap and not lost. A change computed on a flag set that a swap replaced is computed
// again on the new flag set for the same window; one for a flag set that is gone is dropped.
func (e *Engine) takeScheduled(ctx context.Context) {
	e.sched.mu.Lock()
	pending := e.sched.pending
	e.sched.pending = nil
	e.sched.mu.Unlock()

	// each item runs under its own guard: a panic on one (logged by the guard, never its value) drops that item, taken
	// again it would fail again at every wake, and the items after it are queued as usual. The next change of its flag
	// set computes it anew.
	for idx := range pending {
		panicguard.Run(ctx, "queue a scheduled change", func() { e.takeOne(&pending[idx]) })
	}
}

// takeOne queues one change that a tick left (see [Engine.takeScheduled]).
func (e *Engine) takeOne(item *dated) {
	name := item.change.FlagSet

	set, present := e.cur.FlagSetByName(name)
	if !present {
		return
	}

	change := item.change
	change.Generation, change.Snapshot = e.cur.Generation, e.cur.Snapshot

	if set != item.set {
		diff, changed := e.datedDiff(set, item.from, item.to)
		if !changed {
			return
		}

		e.servedBefore(&diff, item.set, item.from)

		change.Diff = diff
		// the newer of the tick and the clock: a swap that is queued with the stamp of now must not be taken back
		change.Config = &ConfigIdentity{
			ModifiedAt: set.ModifiedAt, ETag: set.ConfigETag(), Stamp: set.Stamp(laterOf(item.to, clock.Now())),
		}
	}

	_, known := e.announced[name]

	queued := e.queue.byName[name]
	if queued == nil {
		e.queue.push(&pendingChange{change: change, fromNothing: !known})
		e.announced[name] = struct{}{}

		return
	}

	compose(&queued.change, &change)
	e.settle(queued)
}

// laterOf is the later of two times.
func laterOf(one, other time.Time) time.Time {
	if other.After(one) {
		return other
	}

	return one
}

// servedBefore puts, as the Before of each update of diff, the flag as the flag set that was replaced served it at the
// start of the window, when that set has the flag: a window that a swap fell into is one change that starts from what
// was served before the swap, not from the new definition at the start of the window.
func (e *Engine) servedBefore(diff *notifier.DiffCache, old *FlagSet, from time.Time) {
	for key, update := range diff.Updated {
		previous, present := old.Flags[key]
		if !present {
			continue
		}

		served, err := previous.EffectiveAt(e.svc, from)
		if err != nil {
			continue
		}

		update.Before = timedFlag{
			Flag: served, at: from, stored: old.storedRefused(key), set: old, key: key,
		}
		diff.Updated[key] = update
	}
}

// InProcessForm is the flag in its refused form when the configuration route refuses it (see
// [flagdef.InternalFlag.ServedRefusedFor]); false for a flag that it does not refuse.
func (t timedFlag) InProcessForm() (*flagdef.InternalFlag, bool) {
	if t.stored == nil {
		return nil, false
	}

	form := t.set.inProcessFormOf(t.key)
	if !form.active() {
		return nil, false
	}

	return form.served(t.stored), true
}

// Internal returns the flag itself, so that a notifier reads it.
func (t timedFlag) Internal() *flagdef.InternalFlag {
	if internal, ok := t.Flag.(*flagdef.InternalFlag); ok {
		return internal
	}

	return nil
}

// MarshalJSON encodes the flag.
func (t timedFlag) MarshalJSON() ([]byte, error) {
	data, err := json.Marshal(t.Flag, jsonkit.Wire())
	if err != nil {
		return nil, fmt.Errorf("encoding the flag: %w", err)
	}

	return data, nil
}

// storedRefused returns the flag as the set stores it when the configuration route refuses it (see
// [FlagSet.inProcessRefusal]), nil when it does not.
func (f *FlagSet) storedRefused(key string) *flagdef.InternalFlag {
	if !f.hasInProcessForm(key) {
		return nil
	}

	return f.Flags[key]
}
