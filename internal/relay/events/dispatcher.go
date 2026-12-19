package events

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

// Defaults of the dispatcher.
const (
	// DefaultQueueSize is the capacity of the shared event channel.
	DefaultQueueSize = 65536
	// DefaultBatchSize is the largest batch a worker or an exporter hands over at once.
	DefaultBatchSize = 256

	// maxKeptBatch is how many batch sizes of room a worker keeps after a large request.
	maxKeptBatch = 4
	// DefaultHandoffSize is the capacity of the hand-off of each exporter, in events.
	DefaultHandoffSize = 16384
	// DefaultDrainTimeout is the deadline of the drain of a replaced or removed exporter.
	DefaultDrainTimeout = 10 * time.Second
)

// Event is what the evaluation path hands to the dispatcher: a feature event (*exporter.FeatureEvent), a tracking
// event (*exporter.TrackingEvent) or a usage record (*exporter.UsageEvent). The event belongs to the dispatcher from
// the call of [Dispatcher.Collect]: the caller must not change it afterwards, the exporters read it concurrently. An
// exporter gets the events of its own type only (see [EventTypeFeature], [EventTypeTracking] and [EventTypeUsage]).
type Event = exporter.ExportableEvent

// EventManager is the engine manager of the events of one exporter.
type EventManager = exporter.Manager[Event]

// NewManagerFunc builds the manager of the exporter name. The default is [exporter.NewManager] with that single
// exporter, so M exporters are M managers whatever the number of flag sets.
type NewManagerFunc func(name string, cfg exporter.Config, logger *slog.Logger) EventManager

// DrainContextFunc makes the context that bounds one drain, from the context of the reload.
type DrainContextFunc func(parent context.Context) (context.Context, context.CancelFunc)

// DispatcherConfig configures a [Dispatcher]. Zero values take the defaults.
type DispatcherConfig struct {
	Logger     *slog.Logger
	NewManager NewManagerFunc
	// DrainContext makes the context that bounds the drain of what a reload replaces or removes. The default is
	// the drain timeout, counted from the call; the context of the reload does not cancel it. The function is called
	// with the lifecycle lock held (the deadline starts with the closing of what left): it must return at once and
	// must not call back into the dispatcher (Apply, Reload, Shutdown would wait for the lock it holds).
	DrainContext DrainContextFunc
	// After is the timer of the block deadline and of the retry waits, Now the clock of the time budget of a retry
	// and Rand the source of the jitter of the waits (a value in [0, 1)). The defaults are [time.After],
	// [clock.Mono] (elapsed time) and [rand.Float64]; a test injects them.
	After        func(time.Duration) <-chan time.Time
	Now          func() time.Time
	Rand         func() float64
	Builder      Builder
	QueueSize    int
	BatchSize    int
	HandoffSize  int
	DrainTimeout time.Duration
}

func (c *DispatcherConfig) defaults() {
	c.Logger = nilguard.LoggerOrDiscard(c.Logger)

	if c.NewManager == nil {
		c.NewManager = func(_ string, cfg exporter.Config, logger *slog.Logger) EventManager {
			return exporter.NewManager[Event]([]exporter.Config{cfg}, 0, logger)
		}
	}

	if c.After == nil {
		c.After = time.After
	}

	if c.Now == nil {
		c.Now = clock.Mono
	}

	if c.Rand == nil {
		c.Rand = rand.Float64
	}

	if c.QueueSize <= 0 {
		c.QueueSize = DefaultQueueSize
	}

	if c.BatchSize <= 0 {
		c.BatchSize = DefaultBatchSize
	}

	if c.HandoffSize <= 0 {
		c.HandoffSize = DefaultHandoffSize
	}

	if c.DrainTimeout <= 0 {
		c.DrainTimeout = DefaultDrainTimeout
	}
}

// Dispatcher owns the one bounded event channel, the one worker that hands every event to every exporter, and the
// exporters. It is safe for concurrent use.
//
// The goroutines of a dispatcher are its worker and one goroutine per exporter: their number does not depend
// on the number of flag sets. The worker reads a batch from the channel and offers it, without blocking, to the
// hand-off of every exporter of the current set under a read lock; a reload swaps the set under the write lock,
// so a batch goes entirely to the old set or entirely to the new one.
//
// There is one worker on purpose: it is what keeps the order. Every exporter gets the events in the order
// [Dispatcher.Collect] accepted them (per exporter FIFO); with two readers on the one channel the batches of the
// readers race and an exporter would see the events of one user out of order. The worker only moves pointers: a
// second one measured no gain.
type Dispatcher struct {
	// queue is the one event channel; its bound is counted in events, see queued.
	queue chan queuedEvents
	state atomic.Pointer[dispatchState]
	// names is the table of the exporter names ever used; its entries keep the counters across reloads. It is
	// replaced (copy on write) under lifecycle, read without a lock.
	names atomic.Pointer[map[string]*nameEntry]
	done  chan struct{}
	stop  chan struct{}
	// started is closed by Start.
	started chan struct{}
	// unwatch removes the shutdown that the end of the context of Start would run.
	unwatch func() bool
	cfg     DispatcherConfig
	report  ShutdownReport
	workers sync.WaitGroup

	accepted       atomic.Uint64
	dropFull       atomic.Uint64
	dropShutdown   atomic.Uint64
	dropNoExporter atomic.Uint64
	dropDrain      atomic.Uint64
	dropNotPublic  atomic.Uint64
	dropPanic      atomic.Uint64
	dropOversized  atomic.Uint64
	// inflight counts the collectors between their check of closed and the end of their send.
	inflight atomic.Int64
	// queued is the number of events the queue holds or has been given room for: the bound of the queue counts events.
	queued atomic.Int64
	// mu guards the delivery of a batch (read) against the swap of the set (write).
	mu sync.RWMutex
	// lifecycle serialises Start, the swap of Apply and Shutdown. It is never held while waiting for a drain.
	lifecycle sync.Mutex
	closed    atomic.Bool
	aborted   atomic.Bool
	// activeFeature and activeTracking are the numbers of exporters of each event type in the set: with none for the
	// type of an event, Collect returns at once and the event takes no place in the queue.
	activeFeature  atomic.Int64
	activeTracking atomic.Int64
	activeUsage    atomic.Int64
	isDone         bool
}

// dispatchState is an immutable set of exporters. The retired ones left the set and are closing or closed.
type dispatchState struct {
	active  []*managed
	retired []*managed
}

// NewDispatcher returns a dispatcher with no exporter. It takes events as soon as it has one, and delivers them
// once [Dispatcher.Start] ran.
func NewDispatcher(config *DispatcherConfig) *Dispatcher {
	cfg := *config
	cfg.defaults()

	disp := &Dispatcher{
		cfg:     cfg,
		queue:   make(chan queuedEvents, cfg.QueueSize),
		stop:    make(chan struct{}),
		started: make(chan struct{}),
		done:    make(chan struct{}),
	}
	disp.state.Store(&dispatchState{})
	disp.names.Store(&map[string]*nameEntry{})

	return disp
}

// Collect hands the event to the exporters. It never blocks, takes no lock and does not allocate. It returns
// true when the event was queued, and false when it was not: there is no exporter (nothing is counted), the
// channel is full, the dispatcher is shut down or a field of the event is over its bound, see [exporter.WithinBounds]
// (each of these is counted as a drop). The event must not be changed
// after the call.
func (d *Dispatcher) Collect(event Event) bool {
	return d.admit(event, exporter.WithinBounds)
}

// CollectClient is [Dispatcher.Collect] for an event every field of which a client chose (the events of the data
// collector): the variation, the version, the source and the value of a feature event are bounded too, see
// [exporter.WithinClientBounds].
func (d *Dispatcher) CollectClient(event Event) bool {
	return d.admit(event, exporter.WithinClientBounds)
}

// CollectClientBatch is [Dispatcher.CollectClient] for the events of one request: one hand-off to the worker for all of
// them, in place of one per event. The bound and the counters count events: an event that no exporter takes is not
// counted, one over its bounds counts as oversized, and when the queue has room for only some of the events the others
// count as dropped with the reason queue_full, from the end of the batch. It sets every event that was not queued to
// nil, and returns the number that was. The caller must not change the slice after the call.
func (d *Dispatcher) CollectClientBatch(batch []Event) int {
	eligible := 0

	for i, event := range batch {
		switch {
		case event == nil, d.exportersFor(event).Load() == 0:
			batch[i] = nil
		case !exporter.WithinClientBounds(event):
			d.dropOversized.Add(1)

			batch[i] = nil
		default:
			eligible++
		}
	}

	if eligible == 0 {
		return 0
	}

	d.inflight.Add(1)
	defer d.inflight.Add(-1)

	if d.closed.Load() {
		d.dropShutdown.Add(uint64(eligible))
		clear(batch)

		return 0
	}

	take := d.reserve(eligible)

	if refused := eligible - take; refused > 0 {
		d.dropFull.Add(uint64(refused))

		for i := len(batch) - 1; i >= 0 && refused > 0; i-- {
			if batch[i] != nil {
				batch[i] = nil
				refused--
			}
		}
	}

	if take <= 0 {
		return 0
	}

	d.queue <- queuedEvents{many: batch, count: take}

	d.accepted.Add(uint64(take))

	return take
}

// DropNotPublic counts events that were refused before the queue: they came from a caller without an API key and their
// flag is not a public one.
func (d *Dispatcher) DropNotPublic(count int) {
	if count > 0 {
		d.dropNotPublic.Add(uint64(count))
	}
}

// Start starts the worker. The end of the context shuts the dispatcher down like [Dispatcher.Shutdown] with the
// drain timeout of the configuration as its deadline.
func (d *Dispatcher) Start(ctx context.Context) error {
	d.lifecycle.Lock()
	defer d.lifecycle.Unlock()

	if d.closed.Load() {
		return ErrClosed
	}

	select {
	case <-d.started:
		return ErrAlreadyStarted
	default:
	}

	close(d.started)

	d.workers.Go(func() { d.worker(ctx) })

	// no goroutine waits for the end of the context: the function runs once, when it ends
	d.unwatch = context.AfterFunc(ctx, func() {
		drain, cancel := context.WithTimeout(context.WithoutCancel(ctx), d.longestDrain())
		defer cancel()

		_, _ = d.Shutdown(drain)
	})

	return nil
}

// WaitDrains waits until every exporter that left the set has finished closing, including the ones whose drain
// was cut, and the ones a shutdown is closing. The exporters that are still in the set are not waited for. It
// returns what each of them did, judged once it finished by the rule that fills [ReloadSet.Cut] and the shutdown
// report: an exporter whose drain deadline passed with events left is cut. Exporters that left earlier and are
// not pruned yet are listed too. It returns no results and the error of ctx when that comes first.
func (d *Dispatcher) WaitDrains(ctx context.Context) ([]DrainResult, error) {
	retired := d.state.Load().retired
	out := make([]DrainResult, 0, len(retired))

	for _, inst := range retired {
		select {
		case <-inst.finished:
		case <-ctx.Done():
			return nil, fmt.Errorf("wait for retired exporters: %w", ctx.Err())
		}

		res := DrainResult{Name: inst.def.Name, Kind: inst.def.Kind}
		settle(inst, &res)
		out = append(out, res)
	}

	return out, nil
}

// Status returns a snapshot of the queue and of the exporters, without blocking on anything slower than a
// counter. The exporters are listed by name, with their cumulative counters.
func (d *Dispatcher) Status() Status {
	snap := d.state.Load()
	names := *d.names.Load()
	out := Status{
		Queue: QueueStatus{
			Capacity: cap(d.queue),
			Length:   int(d.queued.Load()),
			Accepted: d.accepted.Load(),
			Dropped: Drops{
				QueueFull:  d.dropFull.Load(),
				Shutdown:   d.dropShutdown.Load(),
				NoExporter: d.dropNoExporter.Load(),
				Drain:      d.dropDrain.Load(),
				NotPublic:  d.dropNotPublic.Load(),
				Panic:      d.dropPanic.Load(),
				Oversized:  d.dropOversized.Load(),
			},
		},
		Exporters: make([]ExporterStatus, 0, len(names)),
	}

	all := slices.Concat(snap.active, snap.retired)

	for _, name := range slices.Sorted(maps.Keys(names)) {
		out.Exporters = append(out.Exporters, names[name].status(all))
	}

	return out
}

// deliverNow offers the event to the exporters of the current set at once, in place of the queue, so that it reaches
// the set that is there now and not the one a reload publishes while it waits in the queue. It reports whether an
// exporter takes events of its type.
func (d *Dispatcher) deliverNow(event Event) bool {
	if d.exportersFor(event).Load() == 0 {
		return false
	}

	d.deliver([]Event{event}, false)

	return true
}

// exportersFor is the count of the exporters that take the event.
func (d *Dispatcher) exportersFor(event Event) *atomic.Int64 {
	switch kindOf(event) {
	case kindTracking:
		return &d.activeTracking
	case kindUsage:
		return &d.activeUsage
	case kindFeature:
		return &d.activeFeature
	}

	return &d.activeFeature
}

// readLocked reads the counters that the fold of a finished manager changes, under the lock of the name, which a
// deferred unlock releases also when a manager panics when it is asked for its drops.
func (e *nameEntry) readLocked(running []*managed) lockedRead {
	stats := &e.stats

	stats.mu.Lock()
	defer stats.mu.Unlock()

	var out lockedRead

	var instanceDrops uint64

	for _, inst := range running {
		if inst.name == e && !inst.finalized.Load() {
			instHeld, instDrops := inst.queueHeld()
			out.held += instHeld
			out.heldBytes += uint64(max(inst.mgr.QueuedBytes(), 0))
			instanceDrops += instDrops
		}
	}

	out.overflow = stats.mgrDropped + stats.handoff.Load() + instanceDrops
	out.exported, out.drain = stats.exported.Load(), stats.drain.Load()

	return out
}

// lockedRead is what [nameEntry.readLocked] reads.
type lockedRead struct{ held, heldBytes, overflow, exported, drain uint64 }

// status returns the cumulative state of the name; running are the instances that may still hold events.
//
// Every counter that only grows is read before the counter of the events handed, which is read last, and the part of
// Queued that sits in the queue of the managers is derived from counters read before it too. A producer that hands
// events while this runs can therefore make Queued read a little high, never low, and Waiting (Queued minus what the
// queues hold) absorbs it: in any snapshot Handed = Exported + Dropped + Queued, Waiting <= Queued and the queue part
// (Queued - Waiting) is no more than the managers hold, which their limit bounds.
func (e *nameEntry) status(running []*managed) ExporterStatus {
	stats := &e.stats

	read := e.readLocked(running)
	held, overflow, exported, drain := read.held, read.overflow, read.exported, read.drain

	blocked, exhausted, skipped := stats.blocked.Load(), stats.exhausted.Load(), stats.skipped.Load()
	// last: everything that leaves Queued was read before
	handed := stats.handed.Load()

	status := ExporterStatus{
		Name:      e.name,
		LastError: stats.last.get(),
		Dropped: Drops{
			Overflow: overflow, Drain: drain, BlockTimeout: blocked, RetryExhausted: exhausted, Skipped: skipped,
		},
		QueuedBytes:   read.heldBytes,
		Handed:        handed,
		Exported:      exported,
		FlushFailures: stats.failures.Load(),
		Flushes:       stats.flushes.Load(),
		FlushSeconds:  float64(stats.flushNanos.Load()) / 1e9, //nolint:mnd // nanoseconds per second
	}

	if gone := exported + overflow + drain + blocked + exhausted + skipped; handed > gone {
		queued := handed - gone
		status.Queued = queued
		status.Waiting = queued - min(held, queued)
	}

	if latest := e.latest.Load(); latest != nil {
		status.Kind = latest.def.Kind
		status.OverflowPolicy = latest.pipe.policy()
		status.State = stateName(latest.state.Load())

		if latest.def.ReadOnly != nil {
			status.ReadOnly = latest.def.ReadOnly()
		}

		status.UsageLost = e.usageLost()
	}

	return status
}

func (d *Dispatcher) worker(ctx context.Context) {
	batch := make([]Event, 0, d.cfg.BatchSize)

	for {
		select {
		case entry := <-d.queue:
			batch = d.appendEntry(batch[:0], entry)
		case <-d.stop:
			for {
				batch = d.fill(batch[:0])
				if len(batch) == 0 {
					return
				}

				d.deliverGuarded(ctx, batch)
				// the batch lives as long as the worker: it must not hold the events of the last delivery
				clear(batch)
			}
		}

		batch = d.fill(batch)
		d.deliverGuarded(ctx, batch)
		clear(batch)

		// the entry of a large request grew the batch: the worker does not keep that room
		if cap(batch) > maxKeptBatch*d.cfg.BatchSize {
			batch = make([]Event, 0, d.cfg.BatchSize)
		}
	}
}

// deliverGuarded is deliver for a worker, in chunks of at most the batch size: the exporters see the same size of offer
// whether the events came one by one or as the batches of requests. When the batch is larger than one chunk (the
// events of a collector request), the worker waits for room in the hand-off of each exporter before each chunk, see
// [managed.awaitRoom], so that a burst does not fill the hand-off faster than the manager drains it. A panic is logged
// and the chunk is lost, the worker takes the next one (the relay keeps exporting; the exporters that did not panic got
// their share before it).
func (d *Dispatcher) deliverGuarded(ctx context.Context, batch []Event) {
	pace := len(batch) > d.cfg.BatchSize

	for chunk := range slices.Chunk(batch, d.cfg.BatchSize) {
		if panicguard.Call(ctx, "event dispatcher deliver", func() { d.deliver(chunk, pace) }) != nil {
			// the events that were not offered are lost: they count as dropped, with the reason panic
			d.dropPanic.Add(uint64(len(chunk)))
		}
	}
}

// fill appends the events that are already waiting, up to the batch size.
func (d *Dispatcher) fill(batch []Event) []Event {
	for len(batch) < d.cfg.BatchSize {
		select {
		case entry := <-d.queue:
			batch = d.appendEntry(batch, entry)
		default:
			return batch
		}
	}

	return batch
}

// deliver offers the batch to every exporter of the current set, without waiting for any of them (but with pace, for
// the room of its hand-off, see [managed.awaitRoom]). A batch taken
// while the set is empty (a reload to no exporter), and an event of a type that no exporter of the set takes, are
// counted as dropped, with the reason no_exporter. An exporter with the block policy that has no room parks its events
// in a waiting room of its own: no worker waits for it.
func (d *Dispatcher) deliver(batch []Event, pace bool) {
	if d.aborted.Load() {
		d.dropDrain.Add(uint64(len(batch)))

		return
	}

	d.mu.RLock()
	defer d.mu.RUnlock()

	active := d.state.Load().active
	if len(active) == 0 {
		d.dropNoExporter.Add(uint64(len(batch)))

		return
	}

	var taken [kindCount]bool

	for _, inst := range active {
		taken[inst.eventType] = true

		if pace {
			inst.awaitRoom(len(batch))
		}

		inst.offer(batch)
	}

	d.countUntaken(batch, &taken)
}

// countUntaken counts the events of the batch whose type no exporter of the current set takes (a reload that removed
// the last exporter of the type while the event waited in the queue) as dropped, with the reason no_exporter: every
// accepted event is exported or counted.
func (d *Dispatcher) countUntaken(batch []Event, taken *[kindCount]bool) {
	if !slices.Contains(taken[:], false) {
		return
	}

	for _, event := range batch {
		if !taken[kindOf(event)] {
			d.dropNoExporter.Add(1)
		}
	}
}

// usageLost is the usage that the instances of the name lost for good: the final counts of the finished ones, and the
// live count of each one that is not finished, one that drains after a replacement included. The unfinished ones are
// kept by the name itself, from launch to finalize, so that no snapshot of the set can miss one. An instance is
// counted once: it is folded in the name and leaves the unfinished ones in one step under the lock that this reads
// under, so it is either in the sum of the finished or live, never in both and never in neither. The value never goes
// down.
func (e *nameEntry) usageLost() int64 {
	stats := &e.stats

	stats.mu.Lock()
	defer stats.mu.Unlock()

	lost := stats.usageLost

	for inst := range stats.unfinished {
		lost += inst.liveUsageLost()
	}

	return lost
}

// queuedEvents is one entry of the queue: one event, or the events of one batch (see [Dispatcher.CollectClientBatch])
// of which the nil ones were refused. count is the number of events the entry holds, the number the queue bound counts.
type queuedEvents struct {
	one   Event
	many  []Event
	count int
}

// reserve takes room for up to want events under the bound of the queue, which counts events, not entries, and returns
// how many it took.
func (d *Dispatcher) reserve(want int) int {
	limit := int64(d.cfg.QueueSize)

	for {
		held := d.queued.Load()

		take := min(int64(want), limit-held)
		if take <= 0 {
			return 0
		}

		if d.queued.CompareAndSwap(held, held+take) {
			return int(take)
		}
	}
}

// admit queues the event when the check of its bounds passes.
func (d *Dispatcher) admit(event Event, within func(exporter.ExportableEvent) bool) bool {
	if d.exportersFor(event).Load() == 0 {
		return false
	}

	if !within(event) {
		d.dropOversized.Add(1)

		return false
	}

	d.inflight.Add(1)

	if d.closed.Load() {
		d.inflight.Add(-1)
		d.dropShutdown.Add(1)

		return false
	}

	if d.reserve(1) == 0 {
		d.inflight.Add(-1)
		d.dropFull.Add(1)

		return false
	}

	d.queue <- queuedEvents{one: event, count: 1}

	d.inflight.Add(-1)
	d.accepted.Add(1)

	return true
}

// appendEntry appends the events of the entry to the batch and gives back the room it held.
func (d *Dispatcher) appendEntry(batch []Event, entry queuedEvents) []Event {
	d.queued.Add(-int64(entry.count))

	if entry.many == nil {
		return append(batch, entry.one)
	}

	for _, event := range entry.many {
		if event != nil {
			batch = append(batch, event)
		}
	}

	return batch
}
