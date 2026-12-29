package resolver

import (
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

// SegmentStatus is the state of one segment of the resolver.
type SegmentStatus struct {
	// HeldAt is when the held set was read, in UTC; the zero time when none is held.
	HeldAt time.Time
	// Version is the segment version that cached answers must match, empty when none was learned.
	Version string
	// MaxEntries and Shards are the settings of the cache that the segment runs with.
	MaxEntries int
	Shards     int
	// Failures is the number of consecutive failed calls counted by a closed breaker.
	Failures int
	// BreakerFailures and BreakerCooldown are the settings of the breaker that the segment runs with, both zero when
	// it has none.
	BreakerFailures int
	BreakerCooldown time.Duration
	// Entries is the number of cached answers.
	Entries int
	// HeldMembers is the number of members of the held set, zero when none is held.
	HeldMembers int
	// TTL and NegativeTTL are the settings of the cache that the segment runs with.
	TTL         time.Duration
	NegativeTTL time.Duration
	// Joined is the number of lookups that joined the call of another caller since the start.
	Joined uint64
	// NotLoaded is the number of lookups not asked because the segment was recently found not loaded.
	NotLoaded uint64
	// Breaker is the state of the breaker, BreakerClosed when there is none.
	Breaker BreakerState
	// CacheOff is true for a segment that has no cache: its Entries stay zero and every lookup goes to the store.
	CacheOff bool
	// Held is true while the segment holds its whole set in memory and answers every lookup from it, with no call to
	// the store. Entries is zero then.
	Held bool
	// UnsupportedFormat is true while the segment's metadata specifies a format that the relay does not support.
	UnsupportedFormat bool
}

// Status is a snapshot of the resolver.
type Status struct {
	// Segments is the state of each segment that was configured or looked up.
	Segments map[string]SegmentStatus
	// Running is the number of shared calls to the store that have not returned.
	Running int
	// Overdue is the number of those that are running after their context ended: a store that ignores its context.
	Overdue int
	// Closed is true after Shutdown.
	Closed bool
}

// Status returns a snapshot of the breakers and the caches.
func (r *Resolver) Status() Status {
	states := *r.states.Load()
	status := Status{
		Segments: make(map[string]SegmentStatus, len(states)),
		Running:  r.wg.Running(),
		Overdue:  int(r.overdue.Load()),
	}

	r.admit.RLock()
	status.Closed = r.closed
	r.admit.RUnlock()

	for name, sst := range states {
		seg := SegmentStatus{
			Joined: sst.joined.Load(), NotLoaded: sst.notLoadedSkips.Load(),
			UnsupportedFormat: sst.unsupported.Load(),
		}

		if sst.brk != nil {
			seg.Breaker, seg.Failures = sst.brk.Snapshot()
			seg.BreakerFailures, seg.BreakerCooldown = sst.opts.BreakerFailures, sst.opts.BreakerCooldown
		}

		seg.CacheOff = sst.cache == nil
		seg.TTL, seg.NegativeTTL = sst.opts.TTL, sst.opts.NegativeTTL
		seg.MaxEntries, seg.Shards = sst.opts.MaxEntries, sst.opts.Shards

		if held := sst.held.Load(); held != nil && r.now().Sub(held.readAt) < sst.opts.TTL {
			seg.Held, seg.HeldMembers, seg.HeldAt = true, held.members.Len(), held.at
		}

		if sst.cache != nil {
			seg.Entries = sst.cache.Len()
			seg.Version = sst.cache.Current()
		}

		status.Segments[name] = seg
	}

	return status
}

// Health implements [segment.HealthReporter]: the health of the store when it reports one, and whether the resolver is
// closed.
func (r *Resolver) Health() segment.Health {
	health := segment.Health{Ready: true}

	if reporter := r.store().Capabilities().Health; reporter != nil {
		health = reporter.Health()
	}

	r.admit.RLock()
	defer r.admit.RUnlock()

	health.Closed = health.Closed || r.closed

	return health
}
