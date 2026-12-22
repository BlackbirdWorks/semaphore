package segmentobs

import (
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
)

const (
	// DefaultMaxSegments is the cap of distinct segment names of the per-segment series.
	DefaultMaxSegments = 100
	// OtherSegment is the value of the segment label for the names beyond the cap.
	OtherSegment = "other"
)

// Options configures the observers.
type Options struct {
	// PerSegment turns on the series labelled by segment name.
	PerSegment bool
	// MaxSegments caps the distinct segment names of the per-segment series. Zero means [DefaultMaxSegments].
	MaxSegments int
}

// Observers is the source of the observers of the resolvers: one for each connection. It is also the Prometheus
// collector of what they count.
type Observers struct {
	// accelerators reads the state of the DAX clients by connection name; nil until the connections exist.
	accelerators atomic.Pointer[func() map[string]segment.AcceleratorStatus]
	// reconnects reads the counts of the background reconnects by connection name; nil until the connections exist.
	reconnects atomic.Pointer[func() map[string]segment.Reconnects]
	named      *named
	// desc is built once: a scrape and a registration read it, never write it.
	desc  descs
	conns map[string]*ConnObserver
	mu    sync.Mutex
}

// ConnObserver counts the calls of the resolvers of one connection. The embedded counters count with atomics only,
// so a call takes no lock and allocates nothing; the segments are added to the per-segment series when they are on.
type ConnObserver struct {
	*resolver.Counters

	named *named
}

// reading is what one connection counted.
type reading struct {
	name  string
	stats resolver.Stats
	dist  resolver.Distribution
}

// New returns observers with the options.
func New(opts Options) *Observers {
	obs := &Observers{conns: map[string]*ConnObserver{}, desc: newDescs()}

	if opts.PerSegment {
		limit := opts.MaxSegments
		if limit <= 0 {
			limit = DefaultMaxSegments
		}

		obs.named = newNamed(limit)
	}

	return obs
}

// ObserveSegment implements [resolver.Observer].
func (c *ConnObserver) ObserveSegment(obs resolver.SegmentObservation) {
	c.Counters.ObserveSegment(obs)
	c.named.observe(&obs)
}

// For returns the observer of the resolvers of a connection. The same connection gets the same observer. It is meant
// for the build of a binding, never for the evaluation path.
func (o *Observers) For(connection string) *ConnObserver {
	o.mu.Lock()
	defer o.mu.Unlock()

	conn := o.conns[connection]
	if conn == nil {
		conn = &ConnObserver{Counters: &resolver.Counters{}, named: o.named}
		o.conns[connection] = conn
	}

	return conn
}

// SetAccelerators gives the observers the source of the state of the accelerators (DAX clients), by connection name:
// only the connections that have one are in the map. The series of the DAX requests, failures and window reads use it
// when they are collected.
func (o *Observers) SetAccelerators(read func() map[string]segment.AcceleratorStatus) {
	o.accelerators.Store(&read)
}

// SetReconnects gives the observers the source of the counts of the background reconnects, by connection name: only the
// connections that reopen a lost connection themselves are in the map. The series of the reconnects use it when they
// are collected.
func (o *Observers) SetReconnects(read func() map[string]segment.Reconnects) {
	o.reconnects.Store(&read)
}

// SetLive tells which segment names are live (defined by the segments objects that are served): only these, up to the
// cap and in sorted order, have a series by segment name; a name that is gone loses its series. It is called when a
// generation is applied. It does nothing when the per-segment series are off.
func (o *Observers) SetLive(names []string) { o.named.setLive(names) }

// Stats sums what the resolvers of every connection did since the start.
func (o *Observers) Stats() resolver.Stats {
	var out resolver.Stats

	for _, conn := range o.snapshot() {
		total := &conn.stats
		out.Calls += total.Calls
		out.Lookups += total.Lookups
		out.Hits += total.Hits
		out.Misses += total.Misses
		out.Coalesced += total.Coalesced
		out.ShortCircuited += total.ShortCircuited
		out.NotLoaded += total.NotLoaded
		out.Oversized += total.Oversized
		out.Invalid += total.Invalid
		out.Absent += total.Absent
		out.Unknown += total.Unknown
		out.Failed += total.Failed
		out.StoreCalls += total.StoreCalls
		out.StoreFailed += total.StoreFailed
		out.Duration += total.Duration
		out.BreakerOpened += total.BreakerOpened
		out.BreakerHalfOpened += total.BreakerHalfOpened
		out.BreakerClosed += total.BreakerClosed
	}

	return out
}

// snapshot reads the counters of each connection, sorted by name.
func (o *Observers) snapshot() []*reading {
	o.mu.Lock()
	defer o.mu.Unlock()

	out := make([]*reading, 0, len(o.conns))
	for name, conn := range o.conns {
		out = append(out, &reading{name: name, stats: conn.Snapshot(), dist: conn.Distribution()})
	}

	slices.SortFunc(out, func(a, b *reading) int { return strings.Compare(a.name, b.name) })

	return out
}
