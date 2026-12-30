package resolver

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

// readsPerTTL is how many times a held set is read within its TTL at the least.
const readsPerTTL = 2

// heldSet is the whole set of a lookup segment that the resolver holds in memory: while a segment has one, every
// lookup of it is answered from the set, with no call to the store, for a member and a non-member alike.
type heldSet struct {
	members *segment.MemberSet
	// at is when the set was read, in UTC.
	at time.Time
	// readAt is when the read of the set started, on the clock of the resolver: the age of the set is counted from it.
	readAt time.Time
}

// holdPeriod is how often a held set is read again: the shorter of NegativeTTL (the lifetime of a cached non-member,
// so that an added member is seen as soon as it would be through the cache) and half of TTL (so that a healthy poll
// always reads the set again well before it is TTL old and stops answering). The poll loop wakes every 100 ms: with a
// TTL under 200 ms the set can expire before the next step, and the lookups go to the store one id at a time, which is
// slower and never wrong.
func (o *SegmentOptions) holdPeriod() time.Duration { return min(o.TTL/readsPerTTL, o.NegativeTTL) }

// answer is what the segment knows of a normalised id without the store: the held set while it is younger than the TTL,
// else the cache.
func (s *segState) answer(key string, now time.Time) (segment.State, bool) {
	if held := s.held.Load(); held != nil {
		if now.Sub(held.readAt) < s.opts.TTL {
			if held.members.Contains(key) {
				return segment.Member, true
			}

			return segment.NotMember, true
		}

		// older than the TTL, whether or not the background read runs or hangs: it is not used and its memory is freed;
		// the next load that succeeds holds the set again (a newer set installed meanwhile stays)
		s.held.CompareAndSwap(held, nil)
	}

	if s.cache == nil {
		return segment.Unknown, false
	}

	return s.cache.Get(key, now)
}

// holds reports whether the segment may hold its set whole.
func (s *segState) holds() bool { return s.opts.Hold && s.cache != nil }

// dropHeld forgets the held set: the lookups of the segment go to the store again. The caller holds the lock of the
// segment.
func (s *segState) dropHeld() {
	s.held.Store(nil)
	s.holdDue = time.Time{}
}

// HeldWait tells, at now, how long until the next segment that holds its set whole is due to be read (zero or less
// when it is due now), and false when no segment holds its set. The caller that drives [Resolver.RefreshHeld] wakes
// then.
func (r *Resolver) HeldWait(now time.Time) (time.Duration, bool) {
	var (
		wait  time.Duration
		found bool
	)

	for _, sst := range *r.states.Load() {
		if !sst.holds() || sst.unsupported.Load() {
			continue
		}

		sst.mu.Lock()
		due := sst.holdDue
		sst.mu.Unlock()

		left := due.Sub(now)
		if due.IsZero() {
			left = 0
		}

		if !found || left < wait {
			wait = left
		}

		found = true
	}

	return wait, found
}

// RefreshHeld is one step of the holder of small sets, driven by the caller off the request path (the resolver has no
// timer) at the time now, which the due times are counted from. For each segment with [SegmentOptions.Hold] that is
// due, in name order, it asks sizer how many members the set has and, when they fit in the cache of the segment
// ([SegmentOptions.MaxEntries]), reads them all with source and holds them. A set that does not fit is not held (a set
// that grew past the capacity is dropped, so its lookups go to the store one id at a time again).
//
// The set is read again every [SegmentOptions.NegativeTTL] or half of [SegmentOptions.TTL], whichever is shorter, and
// after a change of the version. A held set is never partial: a read that fails midway is discarded whole and the step
// reports the error and tries again at the next due time. The set that was held before keeps answering, as cached
// answers do while the store is down, until it is [SegmentOptions.TTL] old; then the lookups go to the store again.
// A held set older than [SegmentOptions.TTL] is not used even when no step runs (a step that is late or hangs): the
// lookups go to the store one id at a time and the set is dropped. The cache of a segment that holds its set is
// emptied: the set and the cache never both hold a copy. While a set is read again, the old and the new set both
// exist in memory for a short time. A member longer than [Options.MaxIDBytes] can never be asked and is not kept.
//
// It is admitted like a lookup: after Shutdown it returns [ErrClosed], and Shutdown waits for a step in flight. The
// errors of all segments are joined and the step goes on after one.
func (r *Resolver) RefreshHeld(
	ctx context.Context, now time.Time, sizer segment.Sizer, source segment.SnapshotSource,
) error {
	leave, err := r.enter()
	if err != nil {
		return err
	}
	defer leave()

	states := *r.states.Load()
	names := make([]string, 0, len(states))

	for name, sst := range states {
		if sst.holds() && !sst.unsupported.Load() {
			names = append(names, name)
		}
	}

	slices.Sort(names)

	var errs []error

	for i, name := range names {
		ctxErr := ctx.Err()
		if ctxErr != nil {
			for _, skipped := range names[i:] {
				errs = append(errs, fmt.Errorf("segment %q: %w", skipped, ctxErr))
			}

			break
		}

		sst := states[name]
		if (*r.states.Load())[name] != sst {
			continue // replaced by a reload: the new object has its own turn
		}

		err = r.refreshHeldOne(ctx, now, sst, sizer, source)
		if err != nil {
			errs = append(errs, fmt.Errorf("segment %q hold: %w", name, err))
		}
	}

	return errors.Join(errs...)
}

// refreshHeldOne reads one segment if it is due.
func (r *Resolver) refreshHeldOne(
	ctx context.Context, now time.Time, sst *segState, sizer segment.Sizer, source segment.SnapshotSource,
) error {
	sst.mu.Lock()
	if sst.unsupported.Load() {
		sst.mu.Unlock()

		return nil
	}

	due, epoch := sst.holdDue, sst.epoch.Load()
	sst.mu.Unlock()

	if !due.IsZero() && now.Before(due) {
		return nil
	}

	// the age of the set is counted on the clock of the resolver, which the lookups read, from the start of the read; the
	// time of the step is the clock of the caller and only schedules the next read
	readAt := r.now()

	members, err := r.readWhole(ctx, sst, sizer, source)

	sst.mu.Lock()
	defer sst.mu.Unlock()

	if sst.unsupported.Load() || sst.epoch.Load() != epoch {
		return err // unsupported format, a version change or Invalidate ran while the set was read
	}

	sst.holdDue = now.Add(sst.opts.holdPeriod())

	if err != nil {
		// the store cannot be read: the set is served as long as a cached member would be (the TTL), as the cache does
		// through an outage, and not after it
		if held := sst.held.Load(); held != nil && r.now().Sub(held.readAt) >= sst.opts.TTL {
			sst.held.Store(nil)
		}

		return err
	}

	if members == nil {
		sst.held.Store(nil) // the store says the set is not to be held now

		return nil
	}

	// the flights of the lookups that were asked one at a time are detached, so that their late answers do not refill
	// the cache that the set replaces
	sst.epoch.Add(1)
	sst.flights = make(map[string]*flight)
	sst.cache.Clear()
	sst.notLoadedUntil = time.Time{}
	sst.held.Store(&heldSet{members: members, at: clock.Now(), readAt: readAt})

	return nil
}

// readWhole returns the set when it exists (or its absence is to be held as an empty set) and fits in the cache of the
// segment, and nil when the segment is not to be held now.
func (r *Resolver) readWhole(
	ctx context.Context, sst *segState, sizer segment.Sizer, source segment.SnapshotSource,
) (*segment.MemberSet, error) {
	var out *segment.MemberSet

	err := r.guard(ctx, func() error {
		size, err := sizer.Size(ctx, sst.name)
		if err != nil {
			return wrapStore(err)
		}

		if size > sst.opts.MaxEntries {
			return nil
		}

		if size == 0 {
			out = emptyIfNotMember(sst)

			return nil
		}

		return segment.ReadScan(ctx, func() error { return r.readMembers(ctx, sst, source, size, &out) })
	})
	if err != nil {
		return nil, err
	}

	return out, nil
}

// readMembers reads the members of the segment once into a new set, which it puts in out when it is whole and fits.
func (r *Resolver) readMembers(
	ctx context.Context, sst *segState, source segment.SnapshotSource, size int, out **segment.MemberSet,
) error {
	builder := segment.NewMemberSetBuilder(size)

	for id, readErr := range source.Members(ctx, sst.name) {
		switch {
		case errors.Is(readErr, segment.ErrSegmentMissing):
			*out = emptyIfNotMember(sst) // deleted between the count and the read

			return nil
		case readErr != nil:
			return wrapStore(readErr)
		}

		if len(id) > r.maxID {
			continue // it can never be asked: a longer id is answered Oversized before any lookup
		}

		builder.Add(id)

		if builder.Len() > sst.opts.MaxEntries {
			return nil // it grew past the capacity while it was read
		}
	}

	*out = builder.Build()

	return nil
}

// emptyIfNotMember is the set to hold for a segment that does not exist: empty when a missing segment means no member,
// nothing when it means Unknown (the lookups ask the store, which says so).
func emptyIfNotMember(sst *segState) *segment.MemberSet {
	if sst.opts.Missing.Effective() == segment.MissingNotMember {
		return segment.NewMemberSet(nil)
	}

	return nil
}
