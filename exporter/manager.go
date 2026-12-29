package exporter

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

// DefaultExporterCleanQueueInterval is the interval at which the exporter queues are cleaned.
const DefaultExporterCleanQueueInterval = 1 * time.Minute

// DefaultQueuedEventsFactor is the default hard limit of events kept in memory by a manager,
// expressed as a multiple of the largest MaxEventInMemory of its exporters, with a floor of
// DefaultMinQueuedEvents so that a small MaxEventInMemory does not make a healthy but slowish
// exporter (a flush that takes some milliseconds) lose events in a burst.
// See Config.MaxQueuedEvents.
const DefaultQueuedEventsFactor = 4

// DefaultMinQueuedEvents is the floor of the default limit of queued events.
const DefaultMinQueuedEvents = 50000

// DefaultMaxBytes is the size of pending events that triggers a flush when [Config.MaxBytes] is zero (8 MiB).
const DefaultMaxBytes int64 = 8 << 20

// QueuedBytesFactor is the hard limit of the size of the events a manager keeps, as a multiple of the largest
// MaxBytes of its exporters: the events pending for a flush, plus the batch that is being exported. Events past it are
// dropped and counted, like the ones past the limit of the count, an event larger than the limit by itself too. It is
// off when any exporter of the manager has a negative MaxBytes. See [Config.MaxBytes].
const QueuedBytesFactor = 2

// dropLogInterval is the minimum delay between two warnings about dropped events.
const dropLogInterval = 10 * time.Second

// flushWaitBudget is the longest a handoff waits for the flush of a consumer to make room in the
// store before it drops what does not fit.
const flushWaitBudget = 200 * time.Millisecond

// flushRetryBackoff is the delay before the event-count trigger retries a failed flush: without
// it, a failing exporter would be called (with all the pending events) on every added event.
// The periodic flush (FlushInterval) is not affected.
const flushRetryBackoff = 1 * time.Second

// flushBackoffFactor is the growth of the pause with each failed flush in a row.
const flushBackoffFactor = 2

var _ Manager[ExportableEvent] = (*exportManager[ExportableEvent])(nil)

// Manager collects evaluation events and sends them to the exporters.
type Manager[T ExportableEvent] interface {
	AddEvent(event T)
	// QueueEvents adds the events without waiting for the exporters (see exportManager.QueueEvents). A manager that has
	// no such way adds them one by one: see [AddEach].
	QueueEvents(events []T)
	// DroppedEvents is the number of events the manager had to drop because its queue was full (see
	// Config.MaxQueuedEvents). A manager that drops none embeds [NoDrops].
	DroppedEvents() int64
	// QueuedBytes is the size of the events the queue holds and no exporter has taken (see [EventSize]; it is what the
	// byte budget counts). A manager that does not measure its events embeds [NoDrops].
	QueuedBytes() int64
	// FlushSoon asks for a flush of what is queued, without waiting for it and without waiting for the flush interval:
	// an exporter that is not bulk, or that pauses after a failed flush, is left alone. The relay calls it when a usage
	// window ended. A manager that queues nothing embeds [NoDrops].
	FlushSoon()
	Start()
	// Stop stops taking flushes, waits for the flushes in progress and flushes what is queued one last time, all
	// within ctx, then releases everything the manager started. When ctx ends first it cancels the flushes in
	// progress (the context of their Export call), abandons the events it could not send and returns a
	// [*StopError] that says how many. Stop may be called several times, and before Start. After a cut a later Stop
	// flushes nothing, whatever its context: the flushes were aborted for good. An exporter that ignores its context
	// keeps its call, and its goroutine, until the call returns; the owner of the manager (a reload of the relay)
	// stays closing until then.
	Stop(ctx context.Context) error
}

// StopError is the error of [Manager.Stop] when it could not flush everything: the context ended first, or the
// last flush failed.
type StopError struct {
	// Err is why: the context error when the deadline passed, the error of the exporter otherwise.
	Err error
	// Pending is the number of events that stay unsent: for each exporter of the manager, the events it has not
	// taken yet when Stop gave up.
	Pending int64
}

// NoDrops is the default of the methods DroppedEvents, QueuedBytes and FlushSoon of [Manager] for a manager that never
// drops an event, does not measure its events and queues none. Embed it.
type NoDrops struct{}

type exportManager[T ExportableEvent] struct {
	// dropSignal wakes up reportDrops, which writes the warning outside of the callers.
	dropSignal chan struct{}
	stopCh     chan struct{}
	eventStore *memoryEventStore[T]
	flushEnded chan struct{}
	logger     *slog.Logger
	// handoff is the wait of the block policy; nil keeps the flush wait budget.
	handoff *HandoffWait
	// flushes joins the goroutines of the background flushes, and workers the others (the loops of the consumers
	// and the drop reporter): Stop waits for both within its context.
	flushes ctxwait.Group
	workers ctxwait.Group
	// slots holds, per consumer, its exporter and its flush state: it is indexed, never copied (the slots hold
	// atomics).
	slots  []consumerSlot[T]
	stopMu sync.RWMutex
	// flushEnded is closed (and replaced) each time a background flush round ends, see waitForRoom.
	flushEndedMu sync.Mutex
	stopped      bool
	// flushWaitBudget is the longest a handoff waits for a flush to make room.
	flushWaitBudget time.Duration
}

// consumerSlot is what the manager keeps for one consumer: its exporter and the state of its flushes. A slot holds
// atomics: it is reached by its index in the manager, never copied.
type consumerSlot[T ExportableEvent] struct {
	exporter *DataExporter[T]
	consumer *consumer
	clock    func() time.Time
	// clockBase is the first reading of the clock: the pause is kept as the time elapsed since it, which Go measures
	// with the monotonic clock when the reading has one, so a step of the wall clock does not shorten or stretch the
	// pause.
	clockBase time.Time
	// flushThreshold is the number of pending events that triggers a flush: the MaxEventInMemory of the consumer,
	// capped by its queue limit (a threshold above the limit could never be reached).
	flushThreshold int64
	// maxBytes is the size of pending events that triggers a flush (0: no limit); the store keeps the sizes.
	maxBytes int64
	// nextFlushAfter (nanoseconds since clockBase) is the time before which the "pending events reached
	// MaxEventInMemory" trigger does not retry a flush that has just failed.
	nextFlushAfter atomic.Int64
	// flushFailures counts the failed flushes in a row; maxFlushBackoff and clock are the settings of the pause.
	flushFailures   atomic.Int64
	maxFlushBackoff time.Duration
	// flushRunning is set while a background flush (QueueEvent) of the consumer runs, one goroutine at most.
	flushRunning atomic.Bool
	flushAgain   atomic.Bool
	// flushStalled is set when a handoff gave up waiting for the running flush of the consumer, until that flush
	// ends: the next handoffs do not wait for it again.
	flushStalled atomic.Bool
}

// ManagerOption changes a setting of the manager that has a default.
type ManagerOption func(*managerSettings)

type managerSettings struct {
	flushWaitBudget time.Duration
}

// stoppable holds the stop function of the one timer of a wait that is armed.
type stoppable struct {
	stop func()
}

// Error says what was abandoned, with the count and never the events.
func (e *StopError) Error() string {
	return fmt.Sprintf("exporter stop abandoned %d pending event(s): %v", e.Pending, e.Err)
}

// Unwrap returns the cause.
func (e *StopError) Unwrap() error { return e.Err }

// AddEach adds the events to the manager one by one: the QueueEvents of a manager that has no faster way.
func AddEach[T ExportableEvent](m interface{ AddEvent(event T) }, events []T) {
	for _, event := range events {
		m.AddEvent(event)
	}
}

// QueuedBytes returns 0.
func (NoDrops) QueuedBytes() int64 { return 0 }

// DroppedEvents returns 0.
func (NoDrops) DroppedEvents() int64 { return 0 }

// FlushSoon does nothing.
func (NoDrops) FlushSoon() {}

// WithFlushWaitBudget sets the longest a handoff (QueueEvents) waits for a running flush to make room in the store
// before it drops what does not fit; the default is 200 ms. A test that needs every event kept, whatever the load of
// the machine, sets a long one: the wait ends as soon as the flush does.
func WithFlushWaitBudget(budget time.Duration) ManagerOption {
	return func(settings *managerSettings) { settings.flushWaitBudget = budget }
}

// NewManager returns a manager that sends evaluation events to the exporters.
func NewManager[T ExportableEvent](exporters []Config,
	exporterCleanQueueInterval time.Duration, logger *slog.Logger, opts ...ManagerOption,
) Manager[T] {
	if exporterCleanQueueInterval == 0 {
		// default value for the exporterCleanQueueDuration is 1 minute
		exporterCleanQueueInterval = DefaultExporterCleanQueueInterval
	}

	mgr := &exportManager[T]{
		logger:     nilguard.LoggerOrDiscard(logger),
		flushEnded: make(chan struct{}),
		stopCh:     make(chan struct{}),
		dropSignal: make(chan struct{}, 1),
	}

	var maxQueued int64

	// a copy: the caller's configuration keeps its zero, which is the default
	exporters = slices.Clone(exporters)
	limits := make([]int64, len(exporters))

	for idx := range exporters {
		exporter := &exporters[idx]
		if exporter.MaxBytes == 0 {
			exporter.MaxBytes = DefaultMaxBytes
		}

		if exporter.MaxBytes < 0 {
			mgr.logger.Warn("the queue byte cap is off: the exporter has a negative MaxBytes",
				slog.Int("exporter", idx), slog.String("exporterType", fmt.Sprintf("%T", exporter.Exporter)))
		}

		limit := exporter.MaxQueuedEvents
		if limit == 0 {
			maxEvents := exporter.MaxEventInMemory
			if maxEvents == 0 {
				maxEvents = defaultMaxEventInMemory
			}

			limit = max(maxEvents*DefaultQueuedEventsFactor, DefaultMinQueuedEvents)
		}
		// the store is shared: it must be able to hold what its most demanding consumer asks for.
		limits[idx] = limit
		maxQueued = max(maxQueued, limit)
	}

	evStore := newMemoryEventStore[T](
		exporterCleanQueueInterval, maxQueued, queuedBytesLimit(exporters), mgr.onDrop,
	)

	mgr.slots = make([]consumerSlot[T], len(exporters))
	for index, exporter := range exporters {
		consumerID := strconv.Itoa(index)
		slot := &mgr.slots[index]
		slot.exporter = NewDataExporter(exporter, consumerID, evStore, logger)
		slot.flushThreshold = min(slot.exporter.GetMaxEventInMemory(), limits[index])
		slot.maxBytes = max(exporter.MaxBytes, 0)

		slot.consumer = evStore.registerConsumer(consumerID)
		// the store is sized for the most demanding consumer: the others keep their own limit.
		evStore.SetConsumerLimit(consumerID, limits[index])
	}

	mgr.eventStore = evStore

	for i := range mgr.slots {
		if mgr.slots[i].maxBytes > 0 {
			evStore.SetSizer(func(event T) int { return EventSize(event) })

			break
		}
	}

	mgr.initSettings(exporters, opts)

	mgr.workers.Go(mgr.reportDrops)

	return mgr
}

// SetHandoffWait makes QueueEvents wait for room in the store until the deadline of each event ([HandoffWait]),
// instead of the short flush wait budget, and drop nothing before. It is called once, before Start; a manager of
// several exporters waits for all of them.
func (m *exportManager[T]) SetHandoffWait(wait *HandoffWait) {
	m.handoff = wait

	for index := range m.slots {
		m.slots[index].exporter.onFlushed = func() { m.signalFlushEnded(index) }
	}
}

// queuedBytesLimit is the hard limit of the size of what the shared store keeps: the largest of the limits of the
// exporters, or none when an exporter turned its byte limit off (a negative MaxBytes): the store holds what that
// exporter asks for, whatever a sibling has set. The MaxBytes of the exporters are set already.
func queuedBytesLimit(exporters []Config) int64 {
	var limit int64

	for i := range exporters {
		if exporters[i].MaxBytes < 0 {
			return 0
		}

		limit = max(limit, exporters[i].MaxBytes*QueuedBytesFactor)
	}

	return limit
}

// initSettings sets up the options of the manager and the pause after a failed flush of each consumer.
func (m *exportManager[T]) initSettings(exporters []Config, opts []ManagerOption) {
	settings := managerSettings{flushWaitBudget: flushWaitBudget}
	for _, opt := range opts {
		opt(&settings)
	}

	m.flushWaitBudget = settings.flushWaitBudget

	for idx := range exporters {
		slot := &m.slots[idx]
		slot.maxFlushBackoff = exporters[idx].MaxFlushBackoff

		slot.clock = clock.Mono
		if exporters[idx].Now != nil {
			slot.clock = exporters[idx].Now
		}

		slot.clockBase = slot.clock()
	}
}

// onDrop is called by the store, in the goroutine that adds the events (an evaluation for
// AddEvent): it only wakes up reportDrops, it never logs nor waits.
func (m *exportManager[T]) onDrop(_ int64) {
	select {
	case m.dropSignal <- struct{}{}:
	default: // a warning is already pending
	}
}

// reportDrops logs (at most once every dropLogInterval) that events are being dropped. It runs in
// its own goroutine so that a slow or blocked log sink never delays the callers.
func (m *exportManager[T]) reportDrops() {
	stopCtx, cancel := ctxwait.WithStop(context.Background(), m.stopCh)
	defer cancel()

	for {
		select {
		case <-m.dropSignal:
		case <-stopCtx.Done():
			return
		}

		m.logger.LogAttrs(
			context.Background(),
			slog.LevelError,
			"the exporter is not keeping up, events are dropped",
			slog.Int64("totalDroppedEvents", m.DroppedEvents()),
		)

		if ctxwait.Sleep(stopCtx, dropLogInterval) != nil {
			return
		}
	}
}

// QueuedBytes returns the size of the events the queue holds: the budget the byte limit is measured on, an event held
// for several exporters counted once.
func (m *exportManager[T]) QueuedBytes() int64 {
	return m.eventStore.HeldBytes()
}

// DroppedEvents returns the number of events dropped because the queue was full.
func (m *exportManager[T]) DroppedEvents() int64 {
	return m.eventStore.DroppedEvents()
}

// QueueEvents is AddEvent for several events and for the callers that must not wait for the
// exporters: when the events make a consumer reach its flush threshold, the flush is done by a
// goroutine of the manager (at most one per consumer, it also flushes what arrives while it
// runs) instead of by the caller. Events are still added to the store synchronously (with one
// lock acquisition for all of them), so they are bounded by Config.MaxQueuedEvents like with
// AddEvent.
func (m *exportManager[T]) QueueEvents(events []T) {
	if len(events) == 0 {
		return
	}

	m.addEvents(events, true)
}

func (m *exportManager[T]) AddEvent(event T) {
	store := m.eventStore
	store.Add(event)
	m.triggerFlushes(store, false)
}

func (m *exportManager[T]) addEvents(events []T, async bool) {
	store := m.eventStore
	if async {
		if m.handoff != nil {
			m.addEventsUntilBudget(store, events)

			return
		}

		m.addEventsWaiting(store, events)

		return
	}

	m.addAll(store, events)
	m.triggerFlushes(store, async)
}

func (*exportManager[T]) addAll(store *memoryEventStore[T], events []T) {
	store.AddAll(events)
}

// addEventsWaiting adds a handoff (of one event or more) that may be larger than the room of the store: what fits
// is added, the flush the consumers reach is started, and if the consumer that holds the most events is flushing
// the handoff waits (at most the flush wait budget, and never for a consumer that is known to be
// stuck) for the room it will make, instead of dropping events an idle exporter could have taken.
// Only what still does not fit is added with the drop policy of the store.
func (m *exportManager[T]) addEventsWaiting(
	store *memoryEventStore[T], events []T,
) {
	// the wait budget is measured on the monotonic clock of the program
	started := clock.Start()

	rest := events
	for len(rest) > 0 {
		added := store.AddWhileRoom(rest)
		rest = rest[added:]

		m.triggerFlushes(store, true)

		if len(rest) == 0 || added > 0 {
			continue
		}

		if !m.waitForRoom(store, started) {
			// the flush we would have waited for may have ended since the last attempt.
			if added = store.AddWhileRoom(rest); added == 0 {
				break
			}

			rest = rest[added:]

			m.triggerFlushes(store, true)
		}
	}

	if len(rest) > 0 {
		m.addAll(store, rest)
		m.triggerFlushes(store, true)
	}
}

// addEventsUntilBudget is addEventsWaiting for a hand-off with a budget of its own for each event (see
// [HandoffWait]): what does not fit waits for room, woken by the end of any flush, until the deadline of each
// event, the stop of the owner or the stop of the manager. The events are admitted in the order they were offered;
// an event whose own deadline passed without room is counted by the owner and the others keep waiting, each until
// its own deadline. When the owner or the manager stops, what is left is offered to the store with its drop policy.
//
// The slice of the events is reordered in place (the events that are given up are taken out of it).
func (m *exportManager[T]) addEventsUntilBudget(store *memoryEventStore[T], events []T) {
	budget := m.handoff.Begin()
	if len(budget.Deadlines) != len(events) {
		// no deadlines to keep: nothing is waited for beyond the flush wait budget
		m.addEventsWaiting(store, events)

		return
	}

	rest, deadlines := events, budget.Deadlines

	var (
		timer <-chan time.Time
		armed time.Time
		held  stoppable
	)

	// the one timer that is armed is stopped on every way out of the wait
	defer held.release()

	for len(rest) > 0 {
		// taken before the attempt: a flush that ends after the attempt wakes the wait below
		m.flushEndedMu.Lock()
		ended := m.flushEnded
		m.flushEndedMu.Unlock()

		added := store.AddWhileRoom(rest)
		rest, deadlines = rest[added:], deadlines[added:]

		m.triggerFlushes(store, true)

		if len(rest) == 0 {
			return
		}

		if added > 0 {
			continue
		}

		// no room even now: what has used its budget is given up, the rest keeps waiting
		rest, deadlines = m.giveUpExpired(rest, deadlines, budget.Now())
		if len(rest) == 0 {
			return
		}

		// one timer for the next deadline, kept while that deadline stays the same
		if next := slices.MinFunc(deadlines, time.Time.Compare); timer == nil || !next.Equal(armed) {
			armed = next
			timer = held.replace(budget.After(max(next.Sub(budget.Now()), 0)))
		}

		select {
		case <-ended:
		case <-timer:
			timer = nil
		case <-budget.Abort:
			m.addAll(store, rest)
			m.triggerFlushes(store, true)

			return
		case <-m.stopCh:
			m.addAll(store, rest)
			m.triggerFlushes(store, true)

			return
		}
	}
}

// replace stops the timer that is held, holds the stop function of the new one and returns its channel.
func (s *stoppable) replace(fired <-chan time.Time, stop func()) <-chan time.Time {
	s.release()
	s.stop = stop

	return fired
}

// release stops the timer that is held, if any.
func (s *stoppable) release() {
	if s.stop != nil {
		s.stop()
		s.stop = nil
	}
}

// giveUpExpired takes the events whose deadline has passed out of rest (and their deadlines out of deadlines), keeps
// the order of the others and tells the owner how many it gave up.
func (m *exportManager[T]) giveUpExpired(rest []T, deadlines []time.Time, now time.Time) ([]T, []time.Time) {
	kept := 0

	for i := range rest {
		if deadlines[i].After(now) {
			rest[kept], deadlines[kept] = rest[i], deadlines[i]
			kept++
		}
	}

	if given := len(rest) - kept; given > 0 {
		clear(rest[kept:])
		m.handoff.Dropped(uint64(given))
	}

	return rest[:kept], deadlines[:kept]
}

// waitForRoom waits for the end of the running flush of the consumer with the most pending events.
// It returns false when there is nothing worth waiting for (no flush running, the consumer is
// backing off or stalled, the manager is stopping) or when the wait budget is used.
func (m *exportManager[T]) waitForRoom(store *memoryEventStore[T], started clock.Mark) bool {
	m.flushEndedMu.Lock()
	ended := m.flushEnded
	m.flushEndedMu.Unlock()

	waitFor := m.consumersToWaitFor(store)
	if len(waitFor) == 0 {
		return false
	}

	markStalled := func() {
		for _, i := range waitFor {
			m.slots[i].flushStalled.Store(true)
		}
	}

	remaining := m.flushWaitBudget - clock.Since(started)
	if remaining <= 0 {
		markStalled()

		return false
	}

	timer := time.NewTimer(remaining)
	defer timer.Stop()

	select {
	case <-ended:
		return true
	case <-timer.C:
		markStalled()

		return false
	case <-m.stopCh:
		return false
	}
}

// consumersToWaitFor returns the indexes of the consumers that hold the most pending events and are flushing
// without being stalled or backing off: the room is made by them.
func (m *exportManager[T]) consumersToWaitFor(store *memoryEventStore[T]) []int {
	counts := make([]int64, len(m.slots))
	most := int64(-1)

	for i := range m.slots {
		count, err := store.GetPendingEventCount(m.slots[i].exporter.GetConsumerID())
		if err != nil {
			count = -1
		}

		counts[i] = count
		most = max(most, count)
	}

	var waitFor []int

	for i, count := range counts {
		if count == most && most >= 0 && m.slots[i].flushRunning.Load() && !m.slots[i].flushStalled.Load() &&
			!m.paused(i) {
			waitFor = append(waitFor, i)
		}
	}

	return waitFor
}

// signalFlushEnded wakes up the handoffs waiting in waitForRoom.
func (m *exportManager[T]) signalFlushEnded(i int) {
	m.slots[i].flushStalled.Store(false)
	m.flushEndedMu.Lock()
	close(m.flushEnded)
	m.flushEnded = make(chan struct{})
	m.flushEndedMu.Unlock()
}

// triggerFlushes flushes the consumers that have reached their flush condition.
func (m *exportManager[T]) triggerFlushes(store *memoryEventStore[T], async bool) {
	for i := range m.slots {
		consumer := m.slots[i].exporter
		if !consumer.IsBulk() {
			m.flush(i, async, false)

			continue
		}

		if m.paused(i) {
			continue
		}

		count, pendingBytes := store.consumerPending(m.slots[i].consumer)
		if count >= m.slots[i].flushThreshold || (m.slots[i].maxBytes > 0 && pendingBytes >= m.slots[i].maxBytes) {
			m.flush(i, async, true)
		}
	}
}

// flush flushes the consumer, now or (async) in the background goroutine of the consumer.
func (m *exportManager[T]) flush(i int, async, checkProgress bool) {
	if !async {
		// a manager that was stopped calls no exporter any more, on this path like on the background one: what an
		// AddEvent adds after Stop stays in the store, like what QueueEvents adds
		m.stopMu.RLock()
		stopped := m.stopped
		m.stopMu.RUnlock()

		if !stopped {
			m.flushNow(i, checkProgress)
		}

		return
	}

	m.stopMu.RLock()
	defer m.stopMu.RUnlock()

	if m.stopped {
		return
	}

	m.slots[i].flushAgain.Store(true)

	if !m.slots[i].flushRunning.CompareAndSwap(false, true) {
		return // the running goroutine will see flushAgain
	}

	m.flushes.Go(func() {
		for {
			for m.slots[i].flushAgain.Swap(false) {
				// a flush requested while the previous one was running was requested before that
				// one failed: it must not bypass the backoff that failure has just set.
				if checkProgress && m.paused(i) {
					continue
				}

				m.flushNow(i, checkProgress)
				m.signalFlushEnded(i)
			}

			m.slots[i].flushRunning.Store(false)
			m.signalFlushEnded(i)

			if !m.slots[i].flushAgain.Load() || !m.slots[i].flushRunning.CompareAndSwap(false, true) {
				return
			}
		}
	})
}

// FlushSoon flushes each bulk consumer in its background goroutine, see [Manager].
func (m *exportManager[T]) FlushSoon() {
	for i := range m.slots {
		if m.slots[i].exporter.IsBulk() && !m.paused(i) {
			m.flush(i, true, true)
		}
	}
}

// flushNow flushes the consumer in the calling goroutine. When checkProgress is true (flush
// triggered by the event count) and the flush fails, the next flush triggered by the event count is
// delayed by flushRetryBackoff; a successful flush lifts the delay.
func (m *exportManager[T]) flushNow(i int, checkProgress bool) {
	consumer := m.slots[i].exporter

	// no caller waits for the flush (the hook of an evaluation, a background goroutine): the abort of Stop ends it
	// a panic that escapes the flush (the exporter is guarded already, the event store is not) is a failed flush
	var err error

	perr := panicguard.Call(logctx.With(context.Background(), m.logger), "exporter flush", func() {
		err = consumer.FlushQueue(context.Background())
	})
	if perr != nil {
		err = perr
	}

	if err != nil {
		if checkProgress {
			m.slots[i].nextFlushAfter.Store(m.pauseUntil(i))
		}

		return
	}

	m.slots[i].nextFlushAfter.Store(0)
	m.slots[i].flushFailures.Store(0)
}

// paused says whether the pause after a failed flush of the consumer is still running.
func (m *exportManager[T]) paused(i int) bool {
	until := m.slots[i].nextFlushAfter.Load()

	return until != 0 && m.sinceBase(i) < until
}

// sinceBase is the time (nanoseconds) the clock of the consumer has run since its first reading.
func (m *exportManager[T]) sinceBase(i int) int64 {
	return int64(m.slots[i].clock().Sub(m.slots[i].clockBase))
}

// pauseUntil is the time (nanoseconds since the first reading of the clock) the event-count trigger stays paused
// until after a failed flush: it saturates instead of overflowing with a huge pause.
func (m *exportManager[T]) pauseUntil(i int) int64 {
	pause := m.flushPause(i)
	nowNano := m.sinceBase(i)

	if int64(pause) > math.MaxInt64-nowNano {
		return math.MaxInt64
	}

	return nowNano + int64(pause)
}

// flushPause is the pause after a failed flush of the consumer: one second, doubled with each failed flush in a row
// up to the MaxFlushBackoff of the consumer.
func (m *exportManager[T]) flushPause(i int) time.Duration {
	failures := m.slots[i].flushFailures.Add(1)
	limit := m.slots[i].maxFlushBackoff

	pause := flushRetryBackoff
	for ; failures > 1 && pause < limit; failures-- {
		// capped before the multiplication, so a huge limit cannot overflow
		if pause >= limit/flushBackoffFactor {
			pause = limit

			break
		}

		pause *= flushBackoffFactor
	}

	return pause
}

func (m *exportManager[T]) Start() {
	for i := range m.slots {
		m.workers.Go(m.slots[i].exporter.Start)
	}
}

// Stop refuses new background flushes, waits for the ones in progress, flushes the consumers one last time and
// stops everything the manager started, within ctx (see [Manager.Stop]).
func (m *exportManager[T]) Stop(ctx context.Context) error {
	// wait for the background flushes (and refuse new ones) before the final flush of the consumers
	m.stopMu.Lock()
	already := m.stopped
	m.stopped = true
	m.stopMu.Unlock()

	if !already {
		close(m.stopCh)
	}

	var errs []error

	err := m.flushes.Wait(ctx)
	if err != nil {
		errs = append(errs, fmt.Errorf("the background flushes did not end: %w", err))
	}

	// a consumer whose stop runs with a context that ended cancels its flushes: the ones above too
	for i := range m.slots {
		err = m.slots[i].exporter.Stop(ctx)
		if err != nil {
			errs = append(errs, err)
		}
	}
	// The consumers have flushed everything they had, nobody will read from the store anymore,
	// so we stop its periodic cleaning goroutine to avoid leaking it (and the events it retains)
	// for the lifetime of the process.
	m.eventStore.Stop()

	err = m.workers.Wait(ctx)
	if err != nil {
		errs = append(errs, fmt.Errorf("the goroutines of the manager did not end: %w", err))
	}

	if len(errs) == 0 {
		return nil
	}

	return &StopError{Pending: m.pending(), Err: errors.Join(errs...)}
}

// pending is the number of events the consumers have not taken.
func (m *exportManager[T]) pending() int64 {
	var total int64

	for i := range m.slots {
		count, err := m.eventStore.GetPendingEventCount(m.slots[i].exporter.GetConsumerID())
		if err == nil {
			total += count
		}
	}

	return total
}
