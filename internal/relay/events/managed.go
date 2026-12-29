package events

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

const (
	stateRunning int32 = iota
	stateDraining
	stateStopped
	stateCut
)

// parkedBatches is the number of batches that wait for room in the hand-off of an exporter with the block policy.
const parkedBatches = 64

// defaultMaxFlushBackoff is the longest pause between the flushes of a failing exporter when the retry has no
// maximum backoff.
const defaultMaxFlushBackoff = 30 * time.Second

const (
	kindFeature eventKind = iota
	kindTracking
	kindUsage
)

// kindCount is the number of kinds of events.
const kindCount = int(kindUsage) + 1

// managed is a running instance of an exporter: its definition, its engine manager, its own bounded hand-off
// and the goroutine that moves the events from the hand-off to the manager.
//
// A worker of the dispatcher never waits on a manager: it offers the events to the hand-off of each instance
// without blocking, and an instance whose hand-off is full drops (and counts) its own events. The manager may
// wait (the engine manager waits for room in its store) in the goroutine of its instance only.
type managed struct {
	mgr EventManager
	// finished is closed when the instance finished closing.
	finished chan struct{}
	name     *nameEntry
	// after is the timer of the block deadline and now the clock that stamps it, injected.
	after func(time.Duration) (<-chan time.Time, func())
	now   func() time.Time
	// retired is closed when the instance leaves the set: the goroutine that waits for room stops waiting. retire
	// closes it.
	retired <-chan struct{}
	retire  context.CancelFunc
	// stopRetries ends the retries of the exporter (its halt channel); the drain deadline calls it.
	stopRetries context.CancelFunc
	// parked is the waiting room of the block policy: the events that found no room in the hand-off wait there,
	// in the goroutine of the instance, so that no worker waits for a slow exporter. queued counts the batches
	// in it (and the one being placed), blockers is the goroutine.
	parked   chan parkedBatch
	instance *instanceStats
	logger   *slog.Logger
	// in is the hand-off: bounded, closed when the instance leaves the set.
	in chan Event
	// flushAsked asks the goroutine of the hand-off to have the manager flush what the hand-off holds now.
	flushAsked chan struct{}
	queue      func([]Event)
	consumed   chan struct{}
	// deadlines are the block deadlines of the events of the batch the hand-off goroutine is queueing, one for each
	// event (block policy only); the manager reads and shortens them in the same goroutine.
	deadlines []time.Time
	def       ExporterDef
	pipe      Pipeline
	blockers  sync.WaitGroup
	queued    atomic.Int64
	// mgrFinal is the number of events the manager dropped, once it stopped.
	mgrFinal atomic.Uint64
	// undelivered is the number of events the instance could not deliver, known once it finished.
	undelivered atomic.Uint64
	// drain is the deadline of the drain of the instance.
	drain time.Duration
	batch int
	// timedOut is the number of events of that batch the manager gave up at the deadline; only the hand-off
	// goroutine reads and writes it (the manager calls back from QueueEvents, in that goroutine).
	timedOut  uint64
	closeOnce sync.Once
	state     atomic.Int32
	// finalized says that the counters of the instance were folded in those of its name.
	finalized atomic.Bool
	// abandoned says that the drain deadline of the instance passed before its last flush was done, so that the
	// flush was cancelled: set before the instance finishes, by the goroutine that finishes it.
	abandoned atomic.Bool
	// flushOwed says that a flush was asked while events waited in the waiting room: one more is due when it is
	// empty, see [managed.askFlush].
	flushOwed atomic.Bool
	// eventType is the one type of events the exporter takes.
	eventType eventKind
	// blocking says that the policy is block: the events of the hand-off carry their deadline.
	blocking bool
}

// nameEntry is the exporter name: the counters that survive the reloads, and its latest instance.
type nameEntry struct {
	latest atomic.Pointer[managed]
	name   string
	stats  nameStats
}

// stamped is an event of the hand-off of a block policy instance with the time its block deadline ends: the manager
// gets the event itself, the hand-off goroutine takes the stamp off.
type stamped struct {
	Event

	until time.Time
}

// limits are the sizes and the clock of the dispatcher that an instance takes.
type limits struct {
	after func(time.Duration) (<-chan time.Time, func())
	now   func() time.Time
	// stopRetries ends the retries of the exporter; it may be nil.
	stopRetries    context.CancelFunc
	handoff, batch int
	drain          time.Duration
}

// eventKind is the type of events of an exporter or of an event, as a number: the feature type is the zero value.
type eventKind uint8

// parkedBatch is a batch in the waiting room, with the time its block deadline ends.
type parkedBatch struct {
	deadline time.Time
	events   []Event
}

// waitLink hands the wait of a manager to its instance, which is built after the manager.
type waitLink struct{ inst atomic.Pointer[managed] }

func stateName(state int32) string {
	switch state {
	case stateRunning:
		return StateRunning
	case stateDraining:
		return StateDraining
	case stateStopped:
		return StateStopped
	default:
		return StateCut
	}
}

// newManaged returns an instance and starts the goroutine of its hand-off; it takes the clock and the drain
// deadline of the dispatcher.
func newManaged(
	ctx context.Context, def *ExporterDef, mgr EventManager, entry *nameEntry, sizes limits,
) *managed {
	life, retire := context.WithCancel(context.Background())

	inst := &managed{
		retired:     life.Done(),
		retire:      retire,
		stopRetries: sizes.stopRetries,
		after:       sizes.after,
		now:         sizes.now,
		pipe:        def.Pipeline,
		drain:       cmp.Or(def.Pipeline.DrainTimeout, sizes.drain),
		def:         *def,
		mgr:         mgr,
		name:        entry,
		instance:    def.wrapper().instance,
		in:          make(chan Event, sizes.handoff),
		consumed:    make(chan struct{}),
		flushAsked:  make(chan struct{}, 1),
		finished:    make(chan struct{}),
		batch:       sizes.batch,
		logger:      logctx.From(ctx),
		eventType:   kindOfType(def.EventType),
		blocking:    def.Pipeline.policy() == bootstrap.OverflowBlock,
	}

	inst.queue = mgr.QueueEvents

	go inst.run(context.WithoutCancel(ctx))

	if def.Pipeline.policy() == bootstrap.OverflowBlock {
		inst.parked = make(chan parkedBatch, parkedBatches)

		inst.blockers.Go(inst.park)
	}

	return inst
}

// run moves the events of the hand-off to the manager, in batches, until the hand-off is closed and empty.
func (m *managed) run(ctx context.Context) {
	defer close(m.consumed)

	batch := make([]Event, 0, m.batch)

	for {
		select {
		case event, open := <-m.in:
			if !open {
				return
			}

			batch = m.fill(append(batch[:0], event))
			m.pass(ctx, batch)
		case <-m.flushAsked:
			m.passAndFlush(ctx, batch)
		}
	}
}

// pass hands one batch to the manager and counts it.
func (m *managed) pass(ctx context.Context, batch []Event) {
	if m.blocking {
		m.deadlines = unstamp(batch, m.deadlines[:0])
		m.timedOut = 0
	}

	// counted once the manager returned: the events are in its store or counted as dropped by it (or, for the block
	// policy, as a block timeout)
	if m.queueGuarded(ctx, batch) {
		m.instance.taken.Add(uint64(len(batch)) - m.timedOut)
	}

	// the batch lives as long as the hand-off: it must not hold the events that it passed on
	clear(batch)
}

// passAndFlush passes on what the hand-off holds now and then asks the manager to flush.
func (m *managed) passAndFlush(ctx context.Context, batch []Event) {
	for left := len(m.in); left > 0; left -= len(batch) {
		batch = m.fill(batch[:0])
		if len(batch) == 0 {
			break
		}

		m.pass(ctx, batch)
	}

	panicguard.Run(logctx.With(ctx, m.logger), "event exporter flush request", m.mgr.FlushSoon)
}

// askFlush asks for a flush of the manager after what was offered before the call. It never blocks. What waits in the
// waiting room of the block policy is flushed once more when the room is empty.
func (m *managed) askFlush() {
	// noted before the room is read: a room that empties after this sees it
	m.flushOwed.Store(true)

	if m.queued.Load() == 0 {
		m.flushOwed.Store(false) // nothing waits: the request below covers all of it
	}

	m.signalFlush()
}

// signalFlush wakes the goroutine of the hand-off for a flush.
func (m *managed) signalFlush() {
	select {
	case m.flushAsked <- struct{}{}:
	default: // a request is pending, and it is served after what the hand-off holds now
	}
}

// queueGuarded hands the batch to the manager and says whether the manager took it. A panic of the manager is logged
// with the logger of the instance and the batch is lost: it is counted as dropped at the hand-off (the overflow drops
// of the exporter), not as taken, so that it never stays in the queued and pending counts. The hand-off keeps running
// and the next batch goes through.
func (m *managed) queueGuarded(ctx context.Context, batch []Event) bool {
	if panicguard.Call(ctx, "event exporter hand-off", func() { m.queue(batch) }) == nil {
		return true
	}

	lost := uint64(len(batch)) - m.timedOut

	m.instance.handoff.Add(lost)
	m.name.stats.handoff.Add(lost)

	return false
}

// tryHandOff puts the event in the hand-off without waiting, with its deadline when the policy is block; any other
// policy hands the event over as it is. It says whether the hand-off had room.
func (m *managed) tryHandOff(event Event, until time.Time) bool {
	if m.blocking {
		select {
		case m.in <- &stamped{Event: event, until: until}:
			return true
		default:
			return false
		}
	}

	select {
	case m.in <- event:
		return true
	default:
		return false
	}
}

// unstamp takes the stamps off the batch, in place, and appends the deadline of each event to deadlines: the one it
// was offered with (a zero time for an event that carries none, which is then already late).
func unstamp(batch []Event, deadlines []time.Time) []time.Time {
	for i, event := range batch {
		var until time.Time

		if st, ok := event.(*stamped); ok {
			batch[i], until = st.Event, st.until
		}

		deadlines = append(deadlines, until)
	}

	return deadlines
}

// beginWait is the start of the wait of the manager for room in its store (see [exporter.HandoffWait]): the deadline of
// each event of the batch, counted from when that event was offered (the one budget of the queue and the store), the
// clock and the end of the instance.
func (m *managed) beginWait() exporter.HandoffBudget {
	return exporter.HandoffBudget{Deadlines: m.deadlines, Now: m.now, After: m.afterOrNow, Abort: m.retired}
}

// afterOrNow is the timer of the instance, or a channel that delivers at once for a wait that is over.
func (m *managed) afterOrNow(wait time.Duration) (<-chan time.Time, func()) {
	if wait <= 0 {
		over := make(chan time.Time)
		close(over)

		return over, func() {}
	}

	return m.after(wait)
}

// waitDropped counts the events the manager gave up at their block deadline, as block timeouts like the ones of the
// hand-off queue.
func (m *managed) waitDropped(count uint64) {
	m.timedOut += count
	m.instance.blocked.Add(count)
	m.name.stats.blocked.Add(count)
}

// fill appends the events that are already waiting, up to the batch size.
func (m *managed) fill(batch []Event) []Event {
	for len(batch) < m.batch {
		select {
		case event, open := <-m.in:
			if !open {
				return batch
			}

			batch = append(batch, event)
		default:
			return batch
		}
	}

	return batch
}

// dropOverflow counts an event lost because the hand-off was full.
func (m *managed) dropOverflow() {
	m.instance.handoff.Add(1)
	m.name.stats.handoff.Add(1)
}

// wants says whether the exporter takes the event: a tracking exporter takes the tracking events, a usage exporter
// the usage records, any other exporter the feature events.
func (m *managed) wants(event Event) bool {
	return kindOf(event) == m.eventType
}

// kindOfType is the kind of the eventType of an entry: the feature kind when it names none.
func kindOfType(eventType string) eventKind {
	switch eventType {
	case EventTypeTracking:
		return kindTracking
	case EventTypeUsage:
		return kindUsage
	default:
		return kindFeature
	}
}

// kindOf is the kind of an event.
func kindOf(event Event) eventKind {
	switch event.(type) {
	case *exporter.TrackingEvent:
		return kindTracking
	case *exporter.UsageEvent:
		return kindUsage
	default:
		return kindFeature
	}
}

// countWanted is the number of events of the batch the exporter takes.
func (m *managed) countWanted(events []Event) uint64 {
	count := uint64(0)

	for _, event := range events {
		if m.wants(event) {
			count++
		}
	}

	return count
}

// offer hands the events to the instance without blocking, as the overflow policy says: dropNewest drops what does
// not fit, dropOldest makes room by dropping the oldest queued event, block parks what does not fit in the waiting
// room of the instance (and drops it, counted as a block timeout, when the waiting room is full too). Every drop is
// counted against the instance. The caller is a worker of the dispatcher: it never waits.
func (m *managed) offer(events []Event) {
	count := m.countWanted(events)
	if count == 0 {
		return
	}

	// the block deadline of a batch that is parked runs from here: stamped before the batch counts as handed
	var parkedAt time.Time
	if m.pipe.policy() == bootstrap.OverflowBlock {
		parkedAt = m.now()
	}

	m.instance.handed.Add(count)
	m.name.stats.handed.Add(count)

	policy := m.pipe.policy()

	// the batches behind a parked one wait behind it, to keep the order of the events
	if policy == bootstrap.OverflowBlock && m.queued.Load() > 0 {
		m.parkBatch(events, parkedAt)

		return
	}

	for i, event := range events {
		if !m.wants(event) {
			continue
		}

		if m.tryHandOff(event, parkedAt.Add(m.pipe.BlockTimeout)) {
			continue
		}

		switch policy {
		case bootstrap.OverflowBlock:
			m.parkBatch(events[i:], parkedAt)

			return
		case bootstrap.OverflowDropOldest:
			m.replaceOldest(event)
		default:
			m.dropOverflow()
		}
	}
}

// parkBatch puts a copy of the events in the waiting room, stamped with its deadline (the block timeout from the
// time it was offered), or drops them when it is full.
func (m *managed) parkBatch(events []Event, parkedAt time.Time) {
	// the batch holds at least the event that found no room, which the exporter wants
	events = slices.DeleteFunc(slices.Clone(events), func(event Event) bool { return !m.wants(event) })

	m.queued.Add(1)

	select {
	case m.parked <- parkedBatch{events: events, deadline: parkedAt.Add(m.pipe.BlockTimeout)}:
	default:
		// the room may have emptied since the add above: this can be the last of what waited
		m.unpark()
		m.instance.blocked.Add(uint64(len(events)))
		m.name.stats.blocked.Add(uint64(len(events)))
	}
}

// replaceOldest queues the event in place of the oldest one when the hand-off is full.
func (m *managed) replaceOldest(event Event) {
	select {
	case <-m.in:
		m.dropOverflow()
	default:
	}

	select {
	case m.in <- event:
	default:
		m.dropOverflow()
	}
}

// park is the goroutine of the waiting room: it places the parked batches in the hand-off one after the other, each
// within the block deadline. It ends when the instance leaves the set.
func (m *managed) park() {
	for {
		// the end of the instance wins over a batch that is waiting: nothing is placed after it
		select {
		case <-m.retired:
			return
		default:
		}

		select {
		case batch := <-m.parked:
			m.place(batch.events, batch.deadline)

			m.unpark()
		case <-m.retired:
			return
		}
	}
}

// unpark takes a batch out of the count of the waiting room. Whoever brings it to zero asks for the flush owed.
func (m *managed) unpark() {
	// a flush that was asked for while events waited covered only those in the hand-off
	if m.queued.Add(-1) == 0 && m.flushOwed.CompareAndSwap(true, false) {
		m.signalFlush()
	}
}

// place waits for room in the hand-off for the events of a batch, until the block deadline of the batch (stamped when
// it was parked): what
// does not fit by then is dropped and counted as a block timeout. The end of the instance ends the wait; the
// events it still holds are counted by the drain.
func (m *managed) place(events []Event, until time.Time) {
	// what is left of the block timeout of the batch, which started when it was parked
	remaining := until.Sub(m.now())
	expired := remaining <= 0

	var deadline <-chan time.Time

	if !expired {
		var stop func()

		deadline, stop = m.after(remaining)
		defer stop()
	}

	for _, event := range events {
		select {
		case <-m.retired:
			return
		default:
		}

		stampedEvent := &stamped{Event: event, until: until}

		if m.tryHandOff(event, until) {
			continue
		}

		if !expired {
			select {
			case m.in <- stampedEvent:
				continue
			case <-deadline:
				expired = true
			case <-m.retired:
				return
			}
		}

		m.instance.blocked.Add(1)
		m.name.stats.blocked.Add(1)
	}
}

// managerDropped is the number of events the manager dropped because its store was full.
func (m *managed) managerDropped() uint64 {
	if m.finalized.Load() {
		return m.mgrFinal.Load()
	}

	return uint64(max(m.mgr.DroppedEvents(), 0))
}

// queueHeld returns what the queue of the manager holds, and the events the manager dropped: the events it took, less
// those exported or dropped. The counter of the taken events is read first and the others after it, and they only
// grow, so the number never reads above what the queue held at some moment (which its limit bounds); it may read low
// while events move, never negative.
func (m *managed) queueHeld() (uint64, uint64) {
	taken := m.instance.taken.Load()
	exported := m.instance.exported.Load()
	exhausted := m.instance.exhausted.Load() + m.instance.skipped.Load()
	dropped := m.managerDropped()

	if gone := exported + exhausted + dropped; taken > gone {
		return taken - gone, dropped
	}

	return 0, dropped
}

// pending is what was handed to the instance and is neither exported nor dropped.
func (m *managed) pending() uint64 {
	gone := m.instance.exported.Load() + m.instance.handoff.Load() + m.managerDropped() +
		m.instance.blocked.Load() + m.instance.exhausted.Load() + m.instance.skipped.Load()
	handed := m.instance.handed.Load()

	if handed < gone {
		return 0
	}

	return handed - gone
}

// startClose closes the hand-off, lets the goroutine of the hand-off deliver what it holds, stops the manager
// (which flushes it) and folds the counters of the instance in those of its name. It runs once, in the
// background: the caller waits for [managed.finished] as long as it wants to.
func (m *managed) startClose(ctx context.Context) {
	m.closeOnce.Do(func() {
		m.state.CompareAndSwap(stateRunning, stateDraining)

		// the drain deadline of the exporter, from now, inside the deadline of ctx: it ends the retries
		drain, cancel := context.WithTimeout(ctx, m.drain)
		stop := context.AfterFunc(drain, m.stopRetries)

		// a deadline that has passed already halts the exporter before anything of the close runs
		if drain.Err() != nil {
			m.stopRetries()
		}

		m.retire()

		go func() {
			defer cancel()
			defer stop()
			defer m.stopRetries()
			defer close(m.finished)

			// the waiting room is over: nothing sends to the hand-off any more
			m.blockers.Wait()
			close(m.in)
			<-m.consumed

			// a panic of a step (an exporter that panics in its flush or its close) ends that step with a record, not the
			// process: the steps after it still run and the channel of the instance is still closed
			guarded := logctx.With(ctx, m.logger)

			panicguard.Run(guarded, "close the exporter instance: stop", func() { m.stopManager(drain) })
			panicguard.Run(guarded, "close the exporter instance: release", func() {
				m.release(context.WithoutCancel(ctx))
			})
			panicguard.Run(guarded, "close the exporter instance: finalize", m.finalize)
		}()
	})
}

// stopManager stops the manager within the drain deadline of the instance: the last flush runs with what is left of
// it, and when it ends first the exporter calls in progress are cancelled and the events that were not sent are
// logged with their count (the events themselves never, nor the error of the exporter). The instance then waits, in
// its own goroutine and not for the shutdown, for the calls that it cancelled to return: an exporter that honours its
// context returns at once, and one that does not keeps the instance closing (state cut) until its call returns, so
// that [managed.finalize] counts what became of the events of that call, as it does for a drain that was cut.
func (m *managed) stopManager(drain context.Context) {
	err := m.mgr.Stop(drain)
	if err == nil {
		return
	}

	pending := int64(0)

	stopErr, ok := errors.AsType[*exporter.StopError](err)
	if ok {
		pending = stopErr.Pending
	}

	m.logger.LogAttrs(context.WithoutCancel(drain), slog.LevelWarn,
		"the exporter was abandoned at the end of its drain window: its pending events are not confirmed delivered",
		slog.String("exporter", m.def.Name), slog.Int64("pending", pending),
		// the message of the error is not logged: an exporter error can carry the URL of its destination
		slog.Bool("deadlinePassed", drain.Err() != nil))

	if drain.Err() == nil {
		return // the last flush failed, the deadline did not pass: nothing was cancelled
	}

	m.abandoned.Store(true)

	// the calls were cancelled: this waits for them to return and flushes nothing more
	//nolint:errcheck // best-effort stop after drain deadline passed
	_ = m.mgr.Stop(context.WithoutCancel(drain))
}

// liveUsageLost is the usage lost for good by an instance that is not finalized yet. The caller holds the lock of the
// name and the instance is among its unfinished ones.
func (m *managed) liveUsageLost() int64 {
	if m.def.UsageLost == nil {
		return 0
	}

	return max(m.def.UsageLost(), 0)
}

// finalize folds the instance in its name: the drops of the manager, and the events that were handed and are
// neither exported nor dropped, which can no longer be delivered, are counted as drain drops. It runs when the
// manager has stopped, however late that is, so a manager that finished after its drain was cut reconciles.
func (m *managed) finalize() {
	stats := &m.name.stats

	// the manager is asked outside the lock of the name: a panic of it must not leave the lock held (every status read
	// and every later instance of the name would wait for ever); its drops are then counted as none
	var dropped uint64

	panicguard.Run(logctx.With(context.Background(), m.logger), "close the exporter instance: dropped count",
		func() { dropped = uint64(max(m.mgr.DroppedEvents(), 0)) })

	// the instance of a replaced exporter keeps counting until it ends: its final count is kept in the name
	var lost int64

	if m.def.UsageLost != nil {
		panicguard.Run(logctx.With(context.Background(), m.logger), "close the exporter instance: usage lost",
			func() { lost = max(m.def.UsageLost(), 0) })
	}

	stats.mu.Lock()
	defer stats.mu.Unlock()

	stats.usageLost += lost
	delete(stats.unfinished, m)

	m.mgrFinal.Store(dropped)

	stats.mgrDropped += dropped

	m.finalized.Store(true)

	left := m.pending()
	if left > 0 {
		stats.drain.Add(left)
	}

	m.undelivered.Store(left)

	m.state.Store(stateStopped)
}

// haltDone is closed when the drain deadline of the exporter passed (or the exporter finished closing).
func (m *managed) haltDone() <-chan struct{} { return m.def.wrapper().halt }

// isFinished says whether the instance finished closing.
func (m *managed) isFinished() bool {
	select {
	case <-m.finished:
		return true
	default:
		return false
	}
}

// release closes the exporter when it holds resources (a producer, a client): the manager flushed it, nothing
// uses it any more. A failure is logged by class only: its message could carry a secret.
func (m *managed) release(ctx context.Context) {
	if m.def.Closer == nil {
		return
	}

	err := m.def.Closer.Close()
	if err != nil {
		m.logger.LogAttrs(ctx, slog.LevelWarn, "closing the exporter failed",
			slog.String("exporter", m.def.Name), slog.String("class", string(classify(err))))
	}
}

func (l *waitLink) begin() exporter.HandoffBudget {
	if inst := l.inst.Load(); inst != nil {
		return inst.beginWait()
	}

	// no instance yet: nothing was offered; a budget without deadlines makes the manager not wait
	return exporter.HandoffBudget{}
}

func (l *waitLink) dropped(count uint64) {
	if inst := l.inst.Load(); inst != nil {
		inst.waitDropped(count)
	}
}
