// Package usage counts the answers that hold each flag, with memory that depends on the number of flags and never on
// the traffic.
//
// A request adds one to a counter of the flag (or of its whole flag set), with no lock and no allocation. At the end
// of each window the owner of the ledger drains it: every flag that was used since the last drain gives one
// [Record] (count, last use), and its counter starts again from zero. Nothing is kept on disk and nothing is shared
// between relay replicas: each replica drains its own counters, and the sink adds the records up.
package usage

import (
	"cmp"
	"iter"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

// seenWords is the size, in words of 64 bits, of the bit set on the stack that skips a flag a request list names twice:
// it holds flag sets of up to 4096 flags; a larger one makes its own.
const seenWords = 64

// wordBits is the number of bits of a word of the bit set.
const wordBits = 64

type slotKey struct {
	set  string
	flag string
}

// slot is the counter of one flag of one flag set. It is shared by every generation of the flag set that holds the
// flag, so that a count survives a reload; a flag that no generation holds keeps its slot until the count is drained.
type slot struct {
	// since is the start of the oldest window whose count was refused by the exporters and is carried: zero when
	// none. It belongs to the ledger lock.
	since time.Time
	key   slotKey
	// count is the number of answers since the last drain; last is the instant of the latest, in Unix nanoseconds.
	count atomic.Int64
	last  atomic.Int64
	// refs is the number of live sets that hold the slot, idle is set by a drain that found it unused and unheld; both
	// belong to the ledger lock.
	refs int
	idle bool
	// pruned is set while the drain takes the slot out of the table: a request that counts on it after that puts it
	// back (see [Ledger.revive]), so that no count is lost.
	pruned atomic.Bool
}

// Ledger holds the counters of the flags of the relay. A nil ledger counts nothing. It is safe for concurrent use.
type Ledger struct {
	now         func() time.Time
	slots       map[slotKey]*slot
	sets        map[*Set]struct{}
	windowStart time.Time
	// windowMark is the start of the window as elapsed time: how long the window lasted is [clock.Since] of it, never
	// a difference of two dates.
	windowMark clock.Mark
	// enabled is false while no exporter takes usage records: the counts are not made at all.
	enabled  atomic.Bool
	mu       sync.Mutex
	drains   atomic.Int64
	queued   atomic.Int64
	deferred atomic.Int64
}

// Set is the counters of the flags of one flag set generation, resolved when the generation is built. The set is
// immutable: many requests read it at once. A nil set counts nothing.
type Set struct {
	ledger *Ledger
	// index is the position of each flag in list.
	index map[string]int
	name  string
	list  []*slot
	// all counts the answers that held every flag of the set: a drain adds it to the counter of each flag, so that the
	// cost of counting a whole flag set does not depend on its size. allLast is the instant of the latest.
	all     atomic.Int64
	allLast atomic.Int64
	// released is set when the generation is replaced; gone when a drain made the last fold of all.
	released atomic.Bool
	gone     atomic.Bool
}

// Record is the use of one flag in one window.
type Record struct {
	Last  time.Time
	Start time.Time
	// End is the end of the window: the date that the records of one drain share, never before Start.
	End     time.Time
	FlagSet string
	Key     string
	Count   int64
}

// Stats is a snapshot of the ledger.
type Stats struct {
	// Flags is the number of flags the ledger keeps a counter for: the flags of the live flag sets, and the removed
	// ones whose count is not drained yet.
	Flags int
	// Pending is the number of flags that hold a count the next drain will report.
	Pending int
	// Drains is the number of windows that ended: their records were handed over to the exporters.
	Drains int64
	// Queued is the number of records that the exporters took, and Deferred the number that they refused (their
	// counts were carried into the next window).
	Queued   int64
	Deferred int64
	// Enabled is true while an exporter takes usage records.
	Enabled bool
}

// NewLedger returns a ledger, disabled. now is the clock of the dates (nil reads [clock.Now]): the last use of a flag
// and the start of the first window are stamps. It is not read before the counting is turned on, and the first window
// starts then. How long a window lasted is elapsed time (see [Ledger.Drain]).
func NewLedger(now func() time.Time) *Ledger {
	return &Ledger{
		now:   now,
		slots: make(map[slotKey]*slot),
		sets:  make(map[*Set]struct{}),
	}
}

// SetEnabled turns the counting on or off: it is on while an exporter takes usage records. Off, a request costs one
// load of a flag and nothing is counted.
func (l *Ledger) SetEnabled(enable bool) {
	if l == nil {
		return
	}

	if enable && !l.enabled.Load() {
		l.mu.Lock()

		// counts made before the counting was turned off are still pending: they keep the window they belong to
		// (the next drain ends it), so that they are not reported as use in a window that starts now
		if !l.pendingLocked() {
			l.windowStart = l.date()
			l.windowMark = clock.Start()
		}

		l.mu.Unlock()
	}

	l.enabled.Store(enable)
}

// Enabled reports whether the ledger counts.
func (l *Ledger) Enabled() bool { return l != nil && l.enabled.Load() }

// Retain returns the set of the named flags of the flag set called name (size is how many there are). The caller calls
// [Set.Release] when the generation is replaced. The counters of a flag that an earlier generation held are the same.
func (l *Ledger) Retain(name string, size int, keys iter.Seq[string]) *Set {
	if l == nil {
		return nil
	}

	set := &Set{ledger: l, name: name, index: make(map[string]int, max(size, 0)), list: make([]*slot, 0, max(size, 0))}

	l.mu.Lock()
	defer l.mu.Unlock()

	for flag := range keys {
		if _, again := set.index[flag]; again {
			continue
		}

		key := slotKey{set: name, flag: flag}

		held, ok := l.slots[key]
		if !ok {
			held = &slot{key: key}
			l.slots[key] = held
		}

		held.refs++
		held.idle = false
		set.index[flag] = len(set.list)
		set.list = append(set.list, held)
	}

	l.sets[set] = struct{}{}

	return set
}

// Release gives the flags back: a flag that no set holds keeps its count until it is drained, then goes. A second call
// does nothing.
func (s *Set) Release() {
	if s == nil || s.released.Swap(true) {
		return
	}

	ledger := s.ledger

	ledger.mu.Lock()
	defer ledger.mu.Unlock()

	for _, held := range s.list {
		held.refs--
	}

	if ledger.enabled.Load() {
		// the next drain folds what the set counted as a whole
		return
	}

	// nothing new is counted while the ledger is off, but a count made before it went off may wait in all
	ledger.fold(s)
	s.gone.Store(true)
	delete(ledger.sets, s)
	ledger.pruneUnheld(s)
}

// Len is the number of flags of the set.
func (s *Set) Len() int {
	if s == nil {
		return 0
	}

	return len(s.list)
}

// Holds reports whether the set holds the flag.
func (s *Set) Holds(flag string) bool {
	if s == nil {
		return false
	}

	_, ok := s.index[flag]

	return ok
}

// HoldsAll reports whether the set holds exactly the named flags (size of them) and is still live: a generation with
// the same flags takes the set over and retains nothing. The names must be distinct (the keys of a map are): the
// check is that the count matches and that every name is held.
func (s *Set) HoldsAll(size int, names iter.Seq[string]) bool {
	if s == nil || len(s.list) != size || s.released.Load() {
		return false
	}

	for name := range names {
		if _, ok := s.index[name]; !ok {
			return false
		}
	}

	return true
}

// Count counts one answer that held the flag. A flag that the set does not hold is not usage and is not counted. While
// the counting is off it does nothing, and does not look the flag up.
func (s *Set) Count(flag string) {
	if s == nil || !s.ledger.enabled.Load() {
		return
	}

	if pos, ok := s.index[flag]; ok {
		s.hit(s.list[pos], s.ledger.date().UnixNano())
	}
}

// CountList counts one answer that held the listed flags, each once whatever the number of times the list names it;
// the names that are not flags of the set are left out. An empty list is the whole set (see [Set.CountAll]): it is what
// a request that names no flag asks for.
func (s *Set) CountList(flags []string) {
	if s == nil || !s.ledger.enabled.Load() {
		return
	}

	if len(flags) == 0 {
		s.CountAll()

		return
	}

	nowNano := s.ledger.date().UnixNano()

	// one bit for each flag of the set marks the flags of the list that were counted: no allocation for a flag set of up
	// to 4096 flags, whatever the length of the list
	var stack [seenWords]uint64

	seen := stack[:]
	if words := (len(s.list) + wordBits - 1) / wordBits; words > len(seen) {
		seen = make([]uint64, words)
	}

	for _, flag := range flags {
		pos, ok := s.index[flag]
		if !ok {
			continue
		}

		word, bit := pos/wordBits, uint64(1)<<(pos%wordBits)
		if seen[word]&bit != 0 {
			continue
		}

		seen[word] |= bit

		s.hit(s.list[pos], nowNano)
	}
}

// CountAll counts one answer that held every flag of the set: one add, whatever the number of flags.
func (s *Set) CountAll() {
	if s == nil || !s.ledger.enabled.Load() {
		return
	}

	storeMax(&s.allLast, s.ledger.date().UnixNano())
	s.all.Add(1)

	// a drain made the last fold of the set before this add: the count goes to the flags now
	if s.gone.Load() {
		s.ledger.foldLate(s)
	}
}

// hit adds one answer to the counter of a flag. The time is stored before the count: a drain that takes the count
// with no lock against requests then reads a time that is not older than the answers it took.
func (s *Set) hit(held *slot, now int64) {
	storeMax(&held.last, now)
	held.count.Add(1)

	if held.pruned.Load() {
		s.ledger.revive(held)
	}
}

// storeMax raises the value to v: an answer that is slower than a later one does not take the last use back.
func storeMax(value *atomic.Int64, v int64) {
	for {
		old := value.Load()
		if old >= v || value.CompareAndSwap(old, v) {
			return
		}
	}
}

// Event is the usage record for the exporters.
func (r *Record) Event() *exporter.UsageEvent {
	return exporter.NewUsageEvent(&exporter.UsageEventParams{
		FlagSet:     r.FlagSet,
		Key:         r.Key,
		Count:       r.Count,
		LastUsed:    r.Last,
		WindowStart: r.Start,
		WindowEnd:   r.End,
	})
}

func laterOf(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}

	return a
}

func earlierOf(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}

	return a
}

// Drain ends the window at end, a date (the clock of the stamps), and starts the next one there. A step of the system
// clock must not turn the dates of a record around, so the end is never before the start of the window plus the time
// that the window lasted as elapsed time: windowEnd = max(end, windowStart + elapsed). The last use of a flag is a
// stamp too and is held inside the window, between its start and its end.
//
// It returns one record for every flag that was used since the last drain, sorted by flag set and key, and starts
// every counter again from zero (an atomic swap: an answer counted while the drain runs is in this window or in the
// next, never in both and never in none). A record whose export was refused is given back with [Ledger.Defer].
func (l *Ledger) Drain(end time.Time) []Record {
	if l == nil {
		return nil
	}

	end = end.UTC()

	l.mu.Lock()
	defer l.mu.Unlock()

	for set := range l.sets {
		l.fold(set)

		if set.released.Load() {
			// a request that holds the set after this adds to all, then sees gone and folds the rest itself
			set.gone.Store(true)
			l.fold(set)
			delete(l.sets, set)
		}
	}

	start := l.windowStart
	end = laterOf(end, start.Add(clock.Since(l.windowMark)))
	l.windowStart = end
	l.windowMark = clock.Start()

	var out []Record

	for key, held := range l.slots {
		count := held.count.Swap(0)
		if count == 0 {
			l.retire(key, held)

			continue
		}

		held.idle = false

		from := start
		if !held.since.IsZero() && held.since.Before(from) {
			from = held.since
		}

		held.since = time.Time{}

		out = append(out, Record{
			FlagSet: key.set, Key: key.flag, Count: count, Start: from, End: end,
			Last: laterOf(from, earlierOf(end, time.Unix(0, held.last.Load()).UTC())),
		})
	}

	slices.SortFunc(out, func(a, b Record) int {
		return cmp.Or(cmp.Compare(a.FlagSet, b.FlagSet), cmp.Compare(a.Key, b.Key))
	})

	return out
}

// Defer gives the record of a refused export back: its count is carried into the next window, and so is the start of
// its window. The memory is the one of the flag, no matter how many windows are refused.
func (l *Ledger) Defer(rec *Record) {
	if l == nil {
		return
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	key := slotKey{set: rec.FlagSet, flag: rec.Key}

	held, ok := l.slots[key]
	if !ok {
		held = &slot{key: key}
		l.slots[key] = held
	}

	held.count.Add(rec.Count)

	storeMax(&held.last, rec.Last.UnixNano())

	if held.since.IsZero() || rec.Start.Before(held.since) {
		held.since = rec.Start
	}

	l.reviveLocked(held)
	l.deferred.Add(1)
}

// Ended closes a window: taken is the number of its records that the exporters took. It is the last step of a window,
// after the records were handed over and the refused ones given back with [Ledger.Defer].
func (l *Ledger) Ended(taken int) {
	if l == nil {
		return
	}

	l.queued.Add(int64(max(taken, 0)))
	l.drains.Add(1)
}

// Stats returns a snapshot of the ledger.
func (l *Ledger) Stats() Stats {
	if l == nil {
		return Stats{}
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	// the answers of whole sets that are not folded yet are pending too
	for set := range l.sets {
		l.fold(set)
	}

	out := Stats{
		Flags:    len(l.slots),
		Drains:   l.drains.Load(),
		Queued:   l.queued.Load(),
		Deferred: l.deferred.Load(),
		Enabled:  l.enabled.Load(),
	}

	for _, held := range l.slots {
		if held.count.Load() > 0 {
			out.Pending++
		}
	}

	return out
}

// pendingLocked reports whether a count waits for the next drain. The ledger lock is held.
func (l *Ledger) pendingLocked() bool {
	for set := range l.sets {
		l.fold(set)
	}

	for _, held := range l.slots {
		if held.count.Load() > 0 {
			return true
		}
	}

	return false
}

// date is the current date, in UTC.
func (l *Ledger) date() time.Time {
	if l.now == nil {
		return clock.Now()
	}

	return l.now().UTC()
}

// pruneUnheld drops the slots of a released set that nobody holds and that hold no count.
func (l *Ledger) pruneUnheld(s *Set) {
	for _, held := range s.list {
		if held.refs != 0 || held.count.Load() != 0 {
			continue
		}

		// a request that passed the enabled check and has not added yet finds the mark and puts the slot back
		held.pruned.Store(true)

		if held.count.Load() != 0 {
			held.pruned.Store(false)

			continue
		}

		if l.slots[held.key] == held {
			delete(l.slots, held.key)
		}
	}
}

// revive puts a slot back in the table after a drain took it out while a request still counted on it.
func (l *Ledger) revive(held *slot) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.reviveLocked(held)
}

func (l *Ledger) reviveLocked(held *slot) {
	if held.pruned.Load() {
		live, taken := l.slots[held.key]

		switch {
		case !taken:
			l.slots[held.key] = held
			held.pruned.Store(false)
		case live != held:
			// the flag came back with a slot of its own: what the old slot counted goes to the live one (the old one
			// stays marked, so that a request that still holds it is moved the same way)
			live.count.Add(held.count.Swap(0))
			storeMax(&live.last, held.last.Load())
			live.idle = false
		default:
			held.pruned.Store(false)
		}
	}

	held.idle = false
}

// foldLate adds what a set counted as a whole after its last fold to the flags of the set.
func (l *Ledger) foldLate(s *Set) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.fold(s)
}

// fold adds the count of whole answers of the set to every flag of it, and starts that count again. The ledger lock
// is held.
func (l *Ledger) fold(set *Set) {
	whole := set.all.Swap(0)
	if whole == 0 {
		return
	}

	last := set.allLast.Load()

	for _, held := range set.list {
		held.count.Add(whole)

		storeMax(&held.last, last)
		l.reviveLocked(held)
	}
}

// retire drops the slot of a flag that no set holds and that was not used for a whole window. The window of grace
// lets a request that began before the reload finish counting on it.
func (l *Ledger) retire(key slotKey, held *slot) {
	if held.refs > 0 {
		return
	}

	if !held.idle {
		held.idle = true

		return
	}

	held.pruned.Store(true)

	// an answer that was counted after the check above keeps the slot
	if held.count.Load() != 0 {
		held.pruned.Store(false)

		return
	}

	delete(l.slots, key)
}
