package deltaset

import (
	"slices"
	"sync"
	"time"
)

// maxSuppressedPasses caps the back-off of a count that stays wrong after a full read, in passes.
const maxSuppressedPasses = 64

// Reason is why a plan is a full read.
type Reason string

// The reasons.
const (
	ReasonNone      Reason = ""
	ReasonFirst     Reason = "first"
	ReasonMismatch  Reason = "mismatch"
	ReasonBackstop  Reason = "backstop"
	ReasonReconcile Reason = "reconcile"
)

// NoCount is the count to give when the store has none.
const NoCount = -1

// Plan is what the adapter reads in this pass.
type Plan struct {
	// Reason is empty for a delta.
	Reason Reason
	// Since is, for a delta, the update time in UTC milliseconds from which items are read (inclusive): the high water
	// mark less the overlap, never below zero.
	Since int64
	// Full tells to read every item of the file.
	Full bool
}

// Outcome is the answer of [Set.Delta].
type Outcome int

const (
	// Committed means the delta is applied.
	Committed Outcome = iota + 1
	// NeedFull means nothing changed; the next [Set.Plan] is a full read, and the adapter should do it now.
	NeedFull
)

// Stats are the cumulative counters of a set and its state.
type Stats struct {
	// LastFullElapsed is the elapsed mark of the last full read.
	LastFullElapsed time.Duration
	// HighWater is the largest update time seen, in UTC milliseconds.
	HighWater int64
	// FullPasses and DeltaPasses count committed passes.
	FullPasses  int
	DeltaPasses int
	// ItemsApplied counts items that changed the held state, tombstones included in TombstonesApplied.
	ItemsApplied      int
	TombstonesApplied int
	// CountMismatches counts deltas whose count disagreed and that asked for a full read.
	CountMismatches int
	// PersistentMismatches counts full reads whose contents still disagreed with the count of the store.
	PersistentMismatches int
	// SuppressedMismatches counts deltas committed despite a count mismatch during the back-off.
	SuppressedMismatches int
	// ItemsWithoutUpdate counts live items seen without an update time (a writer that forgot it).
	ItemsWithoutUpdate int
	// Unreconciled is true while the count of the store and its contents disagree after a full read.
	Unreconciled bool
}

// Set is the held state of one flag file. It is safe for one pass at a time and for concurrent readers.
type Set struct {
	items        map[string]Item
	cfg          Config
	stats        Stats
	mu           sync.Mutex
	highWater    int64
	persistent   int
	suppress     int
	synced       bool
	forceFull    bool
	lastFull     time.Duration
	liveHeldSize int
}

// New is an empty set. It fails with [ErrInvalidConfig] for a config that [Config.Validate] refuses.
func New(cfg Config) (*Set, error) {
	err := cfg.Validate()
	if err != nil {
		return nil, err
	}

	return &Set{cfg: cfg.WithDefaults(), items: map[string]Item{}}, nil
}

// Plan says what to read now: the first pass, a pass after a mismatch, the backstop and (in tombstone mode) the
// reconcile are full; the others are deltas from the high water mark less the overlap.
func (s *Set) Plan() Plan {
	s.mu.Lock()
	defer s.mu.Unlock()

	since := max(s.highWater-s.cfg.Overlap.Milliseconds(), 0)

	age := max(s.cfg.Elapsed()-s.lastFull, 0)

	switch {
	case !s.synced:
		return Plan{Full: true, Reason: ReasonFirst}
	case s.forceFull:
		return Plan{Full: true, Reason: ReasonMismatch}
	case age >= s.cfg.BackstopEvery:
		return Plan{Full: true, Reason: ReasonBackstop}
	case s.cfg.Mode == TombstoneMode && age >= s.cfg.ReconcileEvery:
		return Plan{Full: true, Reason: ReasonReconcile}
	default:
		return Plan{Since: since}
	}
}

// Full replaces the held items with a full read, which is authoritative for the keys that exist. For a key in both the
// greater version is kept. count is the live count the store gave with the read, or [NoCount]; in count mode a count
// that differs from the live items of the read is a persistent mismatch and starts the back-off.
func (s *Set) Full(items []Item, count int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	fresh, _, _ := merge(nil, items)
	next := make(map[string]Item, len(fresh))
	applied, tombstones := 0, 0

	for key, got := range fresh {
		cur, held := s.items[key]

		switch {
		case held && cur.newer(got):
			next[key] = cur
		default:
			next[key] = got

			if !held || got.newer(cur) {
				applied++

				if got.Deleted {
					tombstones++
				}
			}
		}
	}

	s.see(items)
	s.items = next
	s.stats.ItemsApplied += applied
	s.stats.TombstonesApplied += tombstones
	s.stats.FullPasses++
	s.synced, s.forceFull = true, false
	s.lastFull = s.cfg.Elapsed()
	s.stats.LastFullElapsed = s.lastFull
	s.liveHeldSize = liveCount(next)

	switch {
	case s.cfg.Mode != CountMode || count == NoCount || count == s.liveHeldSize:
		s.persistent, s.suppress, s.stats.Unreconciled = 0, 0, false
	default:
		s.persistent++
		s.suppress = min(1<<(s.persistent-1), maxSuppressedPasses)
		s.stats.PersistentMismatches++
		s.stats.Unreconciled = true
	}
}

// Delta applies the items read since [Plan.Since] to a copy and commits it when, in count mode, the count of the store
// agrees with the held items after the delta. A mismatch leaves the state as it was, asks for a full read and returns
// [NeedFull]; during the back-off after a persistent mismatch the delta commits instead. Before the first full read
// there is nothing to apply a delta to: it answers [NeedFull].
func (s *Set) Delta(items []Item, count int) Outcome {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.synced {
		s.forceFull = true

		return NeedFull
	}

	backoff := s.suppress > 0
	if backoff {
		s.suppress--
	}

	next, applied, tombstones := merge(s.items, items)
	live := liveCount(next)

	if s.cfg.Mode == CountMode {
		if count != live {
			if !backoff {
				s.stats.CountMismatches++
				s.forceFull = true

				return NeedFull
			}

			s.stats.SuppressedMismatches++
		} else {
			s.persistent, s.suppress, s.stats.Unreconciled = 0, 0, false
		}
	}

	s.see(items)
	s.items = next
	s.liveHeldSize = live
	s.stats.ItemsApplied += applied
	s.stats.TombstonesApplied += tombstones
	s.stats.DeltaPasses++

	return Committed
}

// Reset forgets everything: the next plan is the first.
func (s *Set) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.items = map[string]Item{}
	s.highWater, s.persistent, s.suppress, s.liveHeldSize = 0, 0, 0, 0
	s.synced, s.forceFull = false, false
	s.stats.HighWater, s.stats.Unreconciled = 0, false
}

// Live is a copy of the live items, sorted by key: what the adapter assembles the flag file from.
func (s *Set) Live() []Item {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make([]Item, 0, s.liveHeldSize)
	for _, held := range s.items {
		if !held.Deleted {
			out = append(out, held)
		}
	}

	slices.SortFunc(out, func(a, b Item) int {
		switch {
		case a.Key < b.Key:
			return -1
		case a.Key > b.Key:
			return 1
		default:
			return 0
		}
	})

	return out
}

// Modified is the high water mark as a UTC time, zero when unknown.
func (s *Set) Modified() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()

	return modified(s.highWater)
}

// Stats is a copy of the counters.
func (s *Set) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.stats
}

// see raises the high water mark and counts the live items without an update time.
func (s *Set) see(items []Item) {
	for _, seen := range items {
		s.highWater = max(s.highWater, seen.Updated)

		if seen.Updated == 0 && !seen.Deleted {
			s.stats.ItemsWithoutUpdate++
		}
	}

	s.stats.HighWater = s.highWater
}
