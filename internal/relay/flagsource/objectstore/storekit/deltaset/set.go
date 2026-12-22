package deltaset

import (
	"slices"
	"strings"
	"sync"
	"time"
)

// maxSpacingShift caps the spacing of full reads at 1<<6 = 64 passes.
const maxSpacingShift = 6

// lagLogEvery is the least time between two reports of the start of a lag episode.
const lagLogEvery = 10 * time.Minute

// minFlaps is the number of consecutive full reads with a changed count offset before full reads are spaced out. A
// racy count costs one change of the offset and a change back, so it is the adapter that keeps it from being a flap:
// a read that says [Read.Inconsistent] is recorded but never compared with, or taken as, the offset that flaps count.
const minFlaps = 2

// Set is the held state of one flag file. Its methods are safe for concurrent use; a pass (Plan, the read, Full or
// Delta) is one unit that [Group.Pass] serialises per file.
type Set struct {
	items         map[string]Item
	bad           map[string]struct{}
	removed       removedLog
	cfg           Config
	stats         Stats
	mu            sync.Mutex
	mark          int64
	modified      int64
	offset        int
	trusted       int
	flaps         int
	spacing       int
	live          int
	plannedAt     time.Duration
	lastFull      time.Duration
	pendingReason Reason
	lagSince      time.Duration
	lagReportedAt time.Duration
	hasOffset     bool
	lagging       bool
	lagReported   bool
	lagQuiet      bool
	hasTrusted    bool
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

	return &Set{cfg: cfg.WithDefaults(), items: map[string]Item{}, bad: map[string]struct{}{}}, nil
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

// Full applies a full read. A read with [Primary] authority is authoritative for which items exist and what they hold:
// a held item the read lacks goes, a held tombstone the read lacks goes (the store's own expiry removed it), a live
// item replaces a held tombstone, and a lower version than the held one is still what the store has now. The sync mark
// is the largest update time of this read (not counting a future one, see [Read.StoreNow]), so a mark that a bad update
// time raised is recomputed here. In [CountMode] with a count, the offset is the count less the live items of the read
// (zero for a healthy store): later deltas must keep that difference.
//
// A [MayLag] read is the same while it is not older than what the set holds. A [MayLag] read that is older (a lagging
// replica, a failover to a node that is behind) holds an item at an older version than the held one, or lacks a held
// live item whose update time is past the newest update time of the read, so that the item may be one the store has not
// received yet. Such a read removes nothing (no item, no tombstone: a skewed writer clock can give an item an update
// time below the top of a replica that has not got it), never reverts an item and never moves the mark back; it applies
// what is newer than the held items and new keys. [Stats].Lagging is set, [Stats].StaleFullReads counts it and the next
// plan is a full read ([ReasonLagging]) while it lasts. The state the store answers with is taken as it is (a store
// restored from an older backup on purpose, a deleted item that was the newest) at the first full read after
// [Config].StaleGrace has passed since the first such read, see [DefaultStaleGrace]; a [Primary] read ends the episode
// and is taken at once.
func (s *Set) Full(r Read) Result {
	s.mu.Lock()
	defer s.mu.Unlock()

	all := r
	r, unreadable := r.readable()
	got := merge(nil, r.Items, bound{})
	s.keepHeld(got.next, unreadable)
	known := s.bad
	s.bad = unreadableKeys(unreadable)

	top, future := s.scan(all)
	before := s.state()
	next, tombstones, lag := s.resolve(r, got, top)

	if lag {
		s.keepUnreadable(known, all.Items, next)
	}

	differs := 0

	for key, item := range next {
		if cur, ok := s.items[key]; !ok || !cur.same(item) {
			differs++
		}
	}

	changed := fullChanged(s.items, next)

	s.stats.StoreNowSupplied = r.HasStoreNow
	s.items = next

	if lag {
		s.mark = max(s.mark, top)
	} else {
		s.mark = top
	}

	s.modified = max(s.modified, top)
	s.synced, s.forceFull = true, false
	s.stats.FullPasses++
	s.stats.FullRereads += max(r.Attempts-1, 0)
	s.stats.ItemsApplied += differs
	s.stats.TombstonesApplied += tombstones
	s.lastFull = s.plannedMark()
	s.stats.LastFullElapsed = s.lastFull
	s.stats.LastFullReason = s.pendingReason
	s.planned, s.pendingReason = false, ReasonNone

	s.settle(next)

	if !lag {
		s.setOffset(r)
	}

	return s.finish(before, Committed, changed, future, hasFuture(next, s.limit(r)))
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

	all := r
	r, _ = r.readable()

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
	now := s.cfg.Elapsed()

	s.removed.expire(now, s.cfg.StaleGrace)

	items, stale, recreated := s.removed.screen(r.Items, now, s.cfg.StaleGrace)

	if len(items) > 0 {
		applied = merge(s.items, items, limit)
		next, live = applied.next, count(applied.next).live
	}

	if s.cfg.Mode == CountMode && !s.countAgrees(r.Count, live) {
		return s.needFull(true, ReasonMismatch)
	}

	top, future := s.scan(all)
	s.stats.StoreNowSupplied = r.HasStoreNow
	s.items, s.mark = next, max(s.mark, top)
	s.modified = max(s.modified, top)
	s.stats.DeltaPasses++
	s.stats.DeltaUnavailable = false
	s.stats.ItemsApplied += applied.applied
	s.stats.TombstonesApplied += applied.tombstones
	s.trackUnreadable(all.Items)
	s.removed.forget(recreated)
	s.staleDelta(stale, now)

	if len(items) > 0 {
		s.settle(next)
	}

	return s.finish(before, Committed, applied.liveChanged, future, hasFuture(next, limit))
}

// Held is the update time of the item the set holds for the key (live or tombstone), and whether it holds one. An
// adapter that learns the update time of a key before it reads the item can skip reading an item whose update time it
// holds already. A write at the same update time (a revision, or a writer that reuses a version) is not seen then.
func (s *Set) Held(key string) (int64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	held, ok := s.items[key]

	return held.Updated, ok
}

// MarkDeltaUnavailable tells the set that the store cannot answer a delta now (an index it reads deltas from is
// missing or refused): the next plan is a full read, and the adapter should do it now. The result carries the
// transition when the set was not marked before. The mark ends with the next committed delta.
func (s *Set) MarkDeltaUnavailable() Result {
	s.mu.Lock()
	defer s.mu.Unlock()

	before := s.state()
	s.stats.DeltaUnavailable = true

	res := s.needFull(false, ReasonDeltaUnavailable)
	res.Transitions = s.transitions(before)

	return res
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

// MaxUpdated returns the largest update time among live items, ignoring items past upperBound when bounded is true.
func (s *Set) MaxUpdated(upperBound int64, bounded bool) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()

	var top int64

	for _, held := range s.items {
		if !held.Deleted && held.Updated > top && (!bounded || held.Updated <= upperBound) {
			top = held.Updated
		}
	}

	return top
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

	stats := s.stats
	stats.UnreadableItems = len(s.bad)

	return stats
}

// resolve is the state a full read leads to: the read itself, or (a read that is older than the held state, or that
// holds a copy of an item the relay removed) the held state with only what is newer. It remembers what a read taken as
// it is removed.
func (s *Set) resolve(r Read, got merged, top int64) (map[string]Item, int, bool) {
	now := s.cfg.Elapsed()

	s.removed.expire(now, s.cfg.StaleGrace)

	kept, stale, recreated := s.removed.screen(r.Items, now, s.cfg.StaleGrace)
	lag := s.judge(r.Authority, got.next, top, s.limit(r), stale > 0)

	if lag {
		keep := merge(s.items, kept, s.limit(r))
		s.removed.forget(recreated)

		return keep.next, keep.tombstones, true
	}

	s.removed.forget(recreated)
	s.rememberRemoved(r.Authority, stale > 0, got.next, now)

	return got.next, got.tombstones, false
}

// judge tells whether a full read is older than the held state (it is when it holds a removed item at a version the set
// removed, staleCopy), and keeps the episode (a [Primary] read is never
// older and ends it): the first such read opens it,
// a read that is not older closes it, and a read that is older after the grace is taken as the state of the store (it
// closes the episode and is not older for the caller).
func (s *Set) judge(authority Authority, read map[string]Item, top int64, limit bound, staleCopy bool) bool {
	now := s.cfg.Elapsed()

	if authority == Primary {
		s.lagging = false

		return false
	}

	if !staleCopy && !s.behind(read, top, limit) {
		s.lagging = false

		return false
	}

	if s.lagging && now-s.lagSince >= s.cfg.StaleGrace {
		s.lagging = false
		s.stats.StaleAccepted++

		return false
	}

	if !s.lagging {
		s.lagging, s.lagSince = true, now
	}

	s.stats.StaleFullReads++

	return true
}

// behind tells whether a full read is older than the held state: a held item has a higher version than the read has
// for its key (an item without update time has no version to be older), or a held live item with an update time is
// missing from the read although its update time is past the newest update time of the read (a read that has seen
// that late may also have seen the delete, but it may as well lack an item that has not arrived: it is a sign of lag,
// and a read that lags removes nothing). A held tombstone that the read lacks is no sign: the store's own expiry
// removes tombstones.
func (s *Set) behind(read map[string]Item, top int64, limit bound) bool {
	for key, held := range s.items {
		item, ok := read[key]

		switch {
		case ok:
			if item.Updated > 0 && !item.same(held) && !item.replaces(held, limit) {
				return true
			}
		case !held.Deleted && held.Updated > top && !limit.future(held.Updated):
			return true
		}
	}

	return false
}

// unreadableKeys is the set of keys of the unreadable items of a read.
func unreadableKeys(items []Item) map[string]struct{} {
	keys := make(map[string]struct{}, len(items))

	for _, item := range items {
		keys[item.Key] = struct{}{}
	}

	return keys
}

// trackUnreadable updates the keys known to be unreadable by the items a delta read: an unreadable item adds its key,
// an item that reads well (a tombstone too) drops it. A key that left the store without a tombstone leaves at the next
// full read.
func (s *Set) trackUnreadable(items []Item) {
	for _, item := range items {
		if item.Unreadable {
			s.bad[item.Key] = struct{}{}
		} else {
			delete(s.bad, item.Key)
		}
	}
}

// keepUnreadable keeps the unreadable mark of a key that a read that is older does not mention and whose held item
// that read keeps: nothing was learned about it, so the repair is not seen yet.
func (s *Set) keepUnreadable(known map[string]struct{}, read []Item, next map[string]Item) {
	if len(known) == 0 {
		return
	}

	seen := make(map[string]struct{}, len(read))

	for _, item := range read {
		seen[item.Key] = struct{}{}
	}

	for key := range known {
		_, mentioned := seen[key]
		_, held := next[key]

		if !mentioned && held {
			s.bad[key] = struct{}{}
		}
	}
}

// keepHeld puts the held item of each unreadable key into the items of a full read that lack it.
func (s *Set) keepHeld(next map[string]Item, unreadable []Item) {
	for _, bad := range unreadable {
		held, ok := s.items[bad.Key]
		if _, has := next[bad.Key]; ok && !has {
			next[bad.Key] = held.clone()
		}
	}
}

// fullReason is why the next pass is a full read, or [ReasonNone]. An age below zero (a source that went back) counts
// as due, so that a non-monotonic source does not starve the backstop.
func (s *Set) fullReason(age time.Duration) Reason {
	switch {
	case !s.synced:
		return ReasonFirst
	case s.cfg.Mode == CountMode && s.stats.CountMissing:
		return ReasonNoCount
	case s.lagging:
		return ReasonLagging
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

	if r.Inconsistent {
		// the keys and the members of this read disagree: the offset is what the deltas must keep while the
		// disagreement lasts, but it is no change of the store that the flaps count, and the offset of the last
		// consistent read stays the one that the next read is compared with
		s.offset, s.hasOffset = offset, true
		s.stats.CountOffset = offset
		s.stats.Unreconciled = offset != 0

		return
	}

	switch {
	case s.hasTrusted && offset != s.trusted:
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
	s.trusted, s.hasTrusted = offset, true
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
// time past the store time plus the overlap (when the store time is known) does not raise it. It is given the whole
// read, the unreadable items too: such an item moves the mark like a readable one, or the window of the next delta
// would hold it for ever.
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

// hasFuture tells whether a held item has an update time past the bound: an adapter that does not read an item it holds
// again must still see that it holds one.
func hasFuture(items map[string]Item, limit bound) bool {
	if !limit.known {
		return false
	}

	for _, held := range items {
		if limit.future(held.Updated) {
			return true
		}
	}

	return false
}

// limit is the latest update time of a read that is not in the future.
func (s *Set) limit(r Read) bound {
	return bound{at: r.StoreNow + s.cfg.Overlap.Milliseconds(), known: r.HasStoreNow}
}

// finish fills the gauges that depend on the pass, builds the result and computes the transitions against before.
func (s *Set) finish(before state, outcome Outcome, changed bool, future int, held bool) Result {
	s.stats.HighWater = s.mark
	s.stats.FutureItems += future
	s.stats.FutureSeen = held
	s.stats.Spaced = s.flaps >= minFlaps
	s.stats.Lagging = s.lagging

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
	entered, cleared := edges(before.unavailable, now.unavailable)
	unrecEntered, unrecLeft := edges(before.unreconciled, now.unreconciled)
	noUpdateEntered, noUpdateLeft := edges(before.withoutUpdate > 0, now.withoutUpdate > 0)
	futureEntered, futureLeft := edges(before.futureSeen, now.futureSeen)
	noCountEntered, noCountLeft := edges(before.countMissing, now.countMissing)
	spacedEntered, spacedLeft := edges(before.spaced, now.spaced)
	lagEntered, lagLeft := s.lagEdges(before.lagging, now.lagging)

	return Transitions{
		EnteredUnreconciled:   unrecEntered,
		LeftUnreconciled:      unrecLeft,
		WithoutUpdateAppeared: noUpdateEntered,
		WithoutUpdateCleared:  noUpdateLeft,
		FutureAppeared:        futureEntered,
		FutureCleared:         futureLeft,
		NoCountEntered:        noCountEntered,
		NoCountLeft:           noCountLeft,
		SpacingStarted:        spacedEntered,
		SpacingEnded:          spacedLeft,
		LaggingEntered:        lagEntered,
		LaggingLeft:           lagLeft,
		StoreNowLost:          before.storeNow && !now.storeNow,

		DeltaUnavailableEntered: entered,
		DeltaUnavailableCleared: cleared,
	}
}

// lagEdges are the edges of the lag episode that a log line reports. An episode that starts within lagLogEvery of the
// last one reported is not reported, nor is its end: a replica that flaps between caught up and behind costs one line
// pair for each lagLogEvery, not one for each flip.
func (s *Set) lagEdges(before, now bool) (bool, bool) {
	entered, left := edges(before, now)
	at := s.cfg.Elapsed()

	if entered {
		s.lagQuiet = s.lagReported && at-s.lagReportedAt < lagLogEvery
		if !s.lagQuiet {
			s.lagReported, s.lagReportedAt = true, at
		}
	}

	if left && s.lagQuiet {
		left = false
	}

	return entered && !s.lagQuiet, left
}

// edges tells whether a flag went on, or went off, between two states.
func edges(before, now bool) (bool, bool) { return !before && now, before && !now }

// state is the gauges whose changes a pass reports as transitions.
type state struct {
	withoutUpdate int
	unreconciled  bool
	futureSeen    bool
	countMissing  bool
	spaced        bool
	storeNow      bool
	unavailable   bool
	lagging       bool
}

func (s *Set) state() state {
	return state{
		withoutUpdate: s.stats.ItemsWithoutUpdate, unreconciled: s.stats.Unreconciled, futureSeen: s.stats.FutureSeen,
		countMissing: s.stats.CountMissing, spaced: s.stats.Spaced, storeNow: s.stats.StoreNowSupplied,
		unavailable: s.stats.DeltaUnavailable, lagging: s.stats.Lagging,
	}
}

// rememberRemoved keeps what the relay removes by a full read that is taken as the state of the store: each held live
// item the read lacks is remembered with its version, in key order (only in [CountMode]: a tombstone holds that place
// in the other mode). A [Primary] read, or a read taken after the grace, first forgets what was remembered: the truth
// is known.
func (s *Set) rememberRemoved(authority Authority, accepted bool, next map[string]Item, now time.Duration) {
	if authority == Primary || accepted {
		s.removed.reset()
	}

	if s.cfg.Mode != CountMode {
		return
	}

	var gone []Item

	for key, held := range s.items {
		if _, has := next[key]; !has && !held.Deleted && held.Updated > 0 {
			gone = append(gone, held)
		}
	}

	slices.SortFunc(gone, func(a, b Item) int { return strings.Compare(a.Key, b.Key) })

	for _, held := range gone {
		s.removed.note(held, now)
	}
}

// staleDelta counts a delta that carried a copy of a removed item as an older read: the next plan is a full read.
func (s *Set) staleDelta(stale int, now time.Duration) {
	if stale == 0 {
		return
	}

	if !s.lagging {
		s.lagging, s.lagSince = true, now
	}

	s.stats.StaleFullReads++
}
