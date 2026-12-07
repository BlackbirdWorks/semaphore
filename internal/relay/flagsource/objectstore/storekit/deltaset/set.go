package deltaset

import (
	"slices"
	"strings"
	"sync"
	"time"
)

// maxSpacingShift caps the spacing of full reads at 1<<6 = 64 passes.
const maxSpacingShift = 6

// minFlaps is the number of consecutive full reads with a changed count offset before full reads are spaced out: one
// racy count costs nothing.
const minFlaps = 2

// Set is the held state of one flag file. Its methods are safe for concurrent use; a pass (Plan, the read, Full or
// Delta) is one unit that [Group.Pass] serialises per file.
type Set struct {
	items         map[string]Item
	cfg           Config
	stats         Stats
	mu            sync.Mutex
	mark          int64
	modified      int64
	offset        int
	flaps         int
	spacing       int
	live          int
	plannedAt     time.Duration
	lastFull      time.Duration
	pendingReason Reason
	hasOffset     bool
	synced        bool
	forceFull     bool
	planned       bool
}

// New is an empty set. It fails with [ErrInvalidConfig] for a config that [Config.Validate] refuses.
func New(cfg Config) (*Set, error) {
	err := cfg.Validate()
	if err != nil {
		return nil, err
	}

	return &Set{cfg: cfg.WithDefaults(), items: map[string]Item{}}, nil
}

// Plan says what to read now. A full read is planned for the first pass, after a mismatch, every pass while a held
// live item has no update time, every pass of a [CountMode] set after a read without a count, at the backstop and (in
// [TombstoneMode]) at the reconcile; the other passes are deltas from
// the sync mark less the overlap. A full read the adapter never completes is planned again at the next pass; its
// timer starts when it is planned.
func (s *Set) Plan() Plan {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.cfg.Elapsed()

	reason := s.fullReason(now - s.lastFull)
	if reason == ReasonNone {
		return Plan{Since: max(s.mark-s.cfg.Overlap.Milliseconds(), 0)}
	}

	s.planned, s.plannedAt, s.pendingReason = true, now, reason

	return Plan{Full: true, Reason: reason}
}

// Full replaces the held items by a full read. The read is authoritative for which items exist and what they hold: a
// held item the read lacks goes, a held tombstone the read lacks goes (the store's own expiry removed it), a live item
// replaces a held tombstone, and a lower version than the held one is still what the store has now. The sync mark is
// the largest update time of this read (not counting a future one, see [Read.StoreNow]), so a mark that a bad update
// time raised is recomputed here. In [CountMode] with a count, the offset is the count less the live items of the read
// (zero for a healthy store): later deltas must keep that difference.
func (s *Set) Full(r Read) Result {
	s.mu.Lock()
	defer s.mu.Unlock()

	got := merge(nil, r.Items, bound{})
	differs := 0

	for key, item := range got.next {
		if cur, ok := s.items[key]; !ok || !cur.same(item) {
			differs++
		}
	}

	changed := fullChanged(s.items, got.next)
	top, future := s.scan(r)

	before := s.state()
	s.stats.StoreNowSupplied = r.HasStoreNow
	s.items, s.mark = got.next, top
	s.modified = max(s.modified, top)
	s.synced, s.forceFull = true, false
	s.stats.FullPasses++
	s.stats.ItemsApplied += differs
	s.stats.TombstonesApplied += got.tombstones
	s.lastFull = s.plannedMark()
	s.stats.LastFullElapsed = s.lastFull
	s.stats.LastFullReason = s.pendingReason
	s.planned, s.pendingReason = false, ReasonNone

	s.settle(got.next)
	s.setOffset(r)

	return s.finish(before, Committed, changed, future)
}

// fullChanged tells whether the live content of two held maps differs.
func fullChanged(old, next map[string]Item) bool {
	live := 0

	for key, item := range next {
		if item.Deleted {
			continue
		}

		live++

		if liveChange(old[key], hasKey(old, key), item) {
			return true
		}
	}

	return live != count(old).live
}

func hasKey(items map[string]Item, key string) bool {
	_, ok := items[key]

	return ok
}

// Delta applies the items read since [Plan.Since] and commits them when, in [CountMode], the count of the store less
// the live items after the delta equals the offset of the last full read. A difference leaves the state as it was,
// asks for a full read and returns [NeedFull]; so does a delta before the first full read. A delta without a count in
// count mode is [NeedFull] with the reason [ReasonNoCount], and every later plan is a full read until a read with a
// count arrives. While full reads are spaced out because the offset changes at every full read, a delta commits
// despite a difference. An item older than the held one is refused, a tombstone wins a tie, and a live item with
// other bytes at the same version replaces the held one. A held item whose update time is in the future (past the
// store time plus the overlap, when the store time is supplied) is replaced by any item that is not.
func (s *Set) Delta(r Read) Result {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.synced {
		return s.needFull(false, ReasonFirst)
	}

	before := s.state()

	if s.cfg.Mode == CountMode && !r.HasCount {
		s.stats.PassesWithoutCount++
		s.stats.CountMissing = true

		res := s.needFull(false, ReasonNoCount)
		res.Transitions = s.transitions(before)

		return res
	}

	limit := s.limit(r)
	next, live, applied := s.items, s.live, merged{}

	if len(r.Items) > 0 {
		applied = merge(s.items, r.Items, limit)
		next, live = applied.next, count(applied.next).live
	}

	if s.cfg.Mode == CountMode && !s.countAgrees(r.Count, live) {
		return s.needFull(true, ReasonMismatch)
	}

	top, future := s.scan(r)
	s.stats.StoreNowSupplied = r.HasStoreNow
	s.items, s.mark = next, max(s.mark, top)
	s.modified = max(s.modified, top)
	s.stats.DeltaPasses++
	s.stats.ItemsApplied += applied.applied
	s.stats.TombstonesApplied += applied.tombstones

	if len(r.Items) > 0 {
		s.settle(next)
	}

	return s.finish(before, Committed, applied.liveChanged, future)
}

// Live is a copy of the live items, sorted by key, with copied definitions: what the adapter assembles the flag file
// from.
func (s *Set) Live() []Item {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make([]Item, 0, s.live)

	for _, held := range s.items {
		if !held.Deleted {
			out = append(out, held.clone())
		}
	}

	slices.SortFunc(out, func(a, b Item) int { return strings.Compare(a.Key, b.Key) })

	return out
}

// Modified is the largest update time the set has seen as a UTC time, zero when unknown. It never goes back, and when
// the store time is known it is never past the store time plus the overlap.
func (s *Set) Modified() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.modified <= 0 {
		return time.Time{}
	}

	return time.UnixMilli(s.modified).UTC()
}

// Stats is a copy of the counters.
func (s *Set) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.stats
}

// fullReason is why the next pass is a full read, or [ReasonNone]. An age below zero (a source that went back) counts
// as due, so that a non-monotonic source does not starve the backstop.
func (s *Set) fullReason(age time.Duration) Reason {
	switch {
	case !s.synced:
		return ReasonFirst
	case s.cfg.Mode == CountMode && s.stats.CountMissing:
		return ReasonNoCount
	case s.forceFull:
		return ReasonMismatch
	case s.stats.ItemsWithoutUpdate > 0:
		return ReasonNoUpdateTime
	case age < 0 || age >= s.cfg.BackstopEvery:
		return ReasonBackstop
	case s.cfg.Mode == TombstoneMode && age >= s.cfg.ReconcileEvery:
		return ReasonReconcile
	default:
		return ReasonNone
	}
}

// plannedMark is the elapsed mark at which the full read being committed was planned.
func (s *Set) plannedMark() time.Duration {
	if s.planned {
		return s.plannedAt
	}

	return s.cfg.Elapsed()
}

// setOffset records the count offset of a full read and spaces the full reads out when it keeps changing.
func (s *Set) setOffset(r Read) {
	if s.cfg.Mode != CountMode {
		return
	}

	s.stats.CountMissing = !r.HasCount

	if !r.HasCount {
		s.stats.PassesWithoutCount++

		return
	}

	offset := r.Count - s.live

	switch {
	case s.hasOffset && offset != s.offset:
		s.flaps++
		s.stats.PersistentMismatches++

		s.spacing = 0
		if s.flaps >= minFlaps {
			s.spacing = 1 << min(s.flaps-minFlaps, maxSpacingShift)
		}
	default:
		s.flaps, s.spacing = 0, 0
	}

	s.offset, s.hasOffset = offset, true
	s.stats.CountOffset = offset
	s.stats.Unreconciled = offset != 0
}

// countAgrees tells whether a delta may commit in count mode: the count agrees with the offset, or the full reads are
// spaced out and the mismatch is one of those tolerated.
func (s *Set) countAgrees(counted, live int) bool {
	switch {
	case counted-live == s.offset:
		s.flaps, s.spacing = 0, 0

		return true
	case s.spacing > 0:
		s.spacing--
		s.stats.SuppressedMismatches++

		return true
	default:
		return false
	}
}

func (s *Set) needFull(counted bool, reason Reason) Result {
	if counted {
		s.stats.CountMismatches++
	}

	s.forceFull = true
	s.planned, s.plannedAt, s.pendingReason = true, s.cfg.Elapsed(), reason

	return Result{Outcome: NeedFull}
}

// settle recomputes the gauges from the held items.
func (s *Set) settle(items map[string]Item) {
	t := count(items)
	s.live = t.live
	s.stats.ItemsWithoutUpdate = t.withoutUpdate
	s.stats.HeldTombstones = t.tombstones
}

// scan is the largest update time of a read that may raise the sync mark, and the number of future items. An update
// time past the store time plus the overlap (when the store time is known) does not raise it.
func (s *Set) scan(r Read) (int64, int) {
	var top int64

	future := 0
	limit := s.limit(r)

	for _, seen := range r.Items {
		if limit.future(seen.Updated) {
			future++

			continue
		}

		top = max(top, seen.Updated)
	}

	return top, future
}

// limit is the latest update time of a read that is not in the future.
func (s *Set) limit(r Read) bound {
	return bound{at: r.StoreNow + s.cfg.Overlap.Milliseconds(), known: r.HasStoreNow}
}

// finish fills the gauges that depend on the pass, builds the result and computes the transitions against before.
func (s *Set) finish(before state, outcome Outcome, changed bool, future int) Result {
	s.stats.HighWater = s.mark
	s.stats.FutureItems += future
	s.stats.FutureSeen = future > 0
	s.stats.Spaced = s.flaps >= minFlaps

	return Result{
		Outcome:     outcome,
		Changed:     changed,
		FutureItems: future,
		Transitions: s.transitions(before),
	}
}

// transitions are the changes of the gauges since before.
func (s *Set) transitions(before state) Transitions {
	now := s.state()

	return Transitions{
		EnteredUnreconciled:   !before.unreconciled && now.unreconciled,
		LeftUnreconciled:      before.unreconciled && !now.unreconciled,
		WithoutUpdateAppeared: before.withoutUpdate == 0 && now.withoutUpdate > 0,
		WithoutUpdateCleared:  before.withoutUpdate > 0 && now.withoutUpdate == 0,
		FutureAppeared:        !before.futureSeen && now.futureSeen,
		FutureCleared:         before.futureSeen && !now.futureSeen,
		NoCountEntered:        !before.countMissing && now.countMissing,
		NoCountLeft:           before.countMissing && !now.countMissing,
		SpacingStarted:        !before.spaced && now.spaced,
		SpacingEnded:          before.spaced && !now.spaced,
		StoreNowLost:          before.storeNow && !now.storeNow,
	}
}

// state is the gauges whose changes a pass reports as transitions.
type state struct {
	withoutUpdate int
	unreconciled  bool
	futureSeen    bool
	countMissing  bool
	spaced        bool
	storeNow      bool
}

func (s *Set) state() state {
	return state{
		withoutUpdate: s.stats.ItemsWithoutUpdate, unreconciled: s.stats.Unreconciled, futureSeen: s.stats.FutureSeen,
		countMissing: s.stats.CountMissing, spaced: s.stats.Spaced, storeNow: s.stats.StoreNowSupplied,
	}
}
