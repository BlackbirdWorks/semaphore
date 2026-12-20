package exporter

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
)

// componentExporter is the component of the lines the exporter manager logs, see [logctx.Component].
const componentExporter = "exporter"

const (
	defaultFlushInterval    = 60 * time.Second
	defaultMaxEventInMemory = int64(100000)
)

// MinFlushDeadline is the shortest deadline of a flush: a send that needs a few seconds (a large batch to a slow
// endpoint) must not be cut for ever by a short flush interval.
const MinFlushDeadline = 30 * time.Second

// errFlushDeadline is the cause of a flush context that its own deadline ended. It wraps [context.DeadlineExceeded], so
// [errors.Is] still finds that, and differs from the cause of a context of the caller.
var errFlushDeadline = fmt.Errorf("flush deadline: %w", context.DeadlineExceeded)

// Config is the configuration of an exporter.
type Config struct {
	Exporter Exporter
	// Now is the clock of the pause after a failed flush (see MaxFlushBackoff); nil is [time.Now]. A test injects it.
	Now              func() time.Time
	FlushInterval    time.Duration
	MaxEventInMemory int64
	// MaxQueuedEvents is the hard limit of events kept in memory while they wait to be exported.
	// When it is reached (exporter slow or failing) new events are dropped and counted.
	// Default: max(DefaultQueuedEventsFactor x MaxEventInMemory, DefaultMinQueuedEvents).
	MaxQueuedEvents int64
	// MaxBytes, when above zero, makes the manager flush as soon as the events it holds for the exporter reach
	// that size (see EventSize), whatever their count and the flush interval, and hands them over in batches of at
	// most that size (an event larger than it goes alone). It also sets the hard limit of the size of what the
	// manager keeps for the exporter: [QueuedBytesFactor] times MaxBytes, past which events are dropped and counted.
	// Zero is [DefaultMaxBytes]; a negative value turns both off.
	//
	// The event store of the manager (NewManager) gets a sizer when any exporter has a byte limit, and the batches
	// come from its ProcessPendingBatches, a method of BatchProcessor, which every EventStore has. A store of your
	// own that sets no sizer sees every event as zero bytes, so it hands the events over in one batch.
	MaxBytes int64
	// MaxFlushBackoff is the longest pause between the flushes that the event count triggers while the exporter keeps
	// failing: the pause starts at one second, doubles with each failed flush up to this value, and the first
	// success resets it. Zero, or a value up to one second, keeps the fixed pause of one second (the default
	// outside the relay proxy).
	MaxFlushBackoff time.Duration
	// RetryMaxElapsed is the longest the retry of one flush may take (retry.maxElapsed of the relay); zero for none. A
	// flush is never cut before it: see [Config.FlushDeadline].
	RetryMaxElapsed time.Duration
}

// HandoffWait is the wait of a hand-off (QueueEvents) that finds the store full, for an owner that promises not to
// drop an event before its own deadline: the block overflow policy of the relay. It is public only because the relay
// lives in another package: the owner gives it to the engine manager (the one implementation) through its
// SetHandoffWait method, which is not part of [Manager]; no other code builds one, and [Config] does not take it.
type HandoffWait struct {
	// Begin is called once for each QueueEvents, in the goroutine of the caller.
	Begin func() HandoffBudget
	// Dropped is called with the number of events whose own deadline passed before the store had room: they are
	// not added to the store and the manager does not count them as its own drops.
	Dropped func(count uint64)
}

// HandoffBudget is what one QueueEvents may wait for.
type HandoffBudget struct {
	// Now is the clock the deadlines are measured on, and After the timer on that clock: it returns the channel
	// that delivers when the wait is over and the function that stops the timer. The manager stops every timer it
	// arms, when the deadline it waits for moves and when the wait ends.
	Now   func() time.Time
	After func(time.Duration) (<-chan time.Time, func())
	// Abort is closed when the owner stops: the wait ends at once and what is left is offered to the store with
	// its drop policy.
	Abort <-chan struct{}
	// Deadlines holds the time the budget of each event of the call ends, in the order of the events. The manager
	// may shorten and reorder it, as it drops events: the owner treats it as scratch space of the call. A budget
	// whose Deadlines do not match the events one for one makes the manager not wait (what does not fit is
	// offered to the store with its drop policy at once).
	Deadlines []time.Time
}

// DataExporter receives the events of type T from the shared event store and flushes them to one exporter, every
// flush interval and when the exporter holds enough events.
type DataExporter[T ExportableEvent] struct {
	eventStore EventStore[T]
	logger     *slog.Logger
	// onFlushed, when set, is called after every flush: the manager wakes the hand-offs that wait for room.
	onFlushed  func()
	daemonChan chan struct{}
	consumerID string
	// flights are the flushes in progress: Stop cancels them when its context ends.
	flights flights
	// worker joins the goroutine that runs Start, so that Stop does not return while a periodic flush is
	// in flight. stopped (under mu) keeps a Start that runs after Stop from beginning a flush.
	worker ctxwait.Group
	// last joins the goroutine of the last flush of Stop.
	last     ctxwait.Group
	exporter Config
	// stopOnce guarantees that we stop the daemon only once: Close() can be called several times
	// on a Semaphore client, and closing an already closed channel panics.
	stopOnce sync.Once
	mu       sync.Mutex
	// running is true while Start runs: Stop logs that it waits for it.
	running atomic.Bool
	// timingOut is true after a flush that the deadline ended, until a flush that ends clean: the state that the log
	// follows.
	timingOut atomic.Bool
	stopped   bool
}

// FlushDeadline is how long one flush may take before its call of the exporter is cancelled and the events stay queued
// for the next flush: the largest of the flush interval, [MinFlushDeadline] and the retry budget (RetryMaxElapsed).
func (c Config) FlushDeadline() time.Duration {
	return max(c.FlushInterval, MinFlushDeadline, c.RetryMaxElapsed)
}

// NewDataExporter create a new DataExporter with the given exporter and his consumer information to consume the data
// from the shared event store.
func NewDataExporter[T ExportableEvent](exporter Config, consumerID string,
	eventStore EventStore[T], logger *slog.Logger) *DataExporter[T] {
	if exporter.FlushInterval == 0 {
		exporter.FlushInterval = defaultFlushInterval
	}

	if exporter.MaxEventInMemory == 0 {
		exporter.MaxEventInMemory = defaultMaxEventInMemory
	}

	return &DataExporter[T]{
		daemonChan: make(chan struct{}),
		consumerID: consumerID,
		eventStore: eventStore,
		logger:     logctx.Component(nilguard.LoggerOrDiscard(logger), componentExporter),
		exporter:   exporter,
	}
}

// Start is launching the ticker to periodically flush the data
// If we have a live exporter we don't start the daemon.
func (d *DataExporter[T]) Start() {
	// we don't start the daemon if we are not in bulk mode
	if !d.IsBulk() {
		return
	}

	d.mu.Lock()

	if d.stopped {
		d.mu.Unlock()

		return
	}

	d.worker.Add()
	d.running.Store(true)
	d.mu.Unlock()

	// the ticker belongs to the loop: a consumer that is never started holds none
	// Fixed-period flush loop on the ticker of pkgs/poller (no jitter, no backoff, first flush after one interval);
	// it ends when Stop closes daemonChan (the wake of the loop), and a panicking flush is logged and the loop goes on.
	ticks, stopTicks := poller.NewTicker(d.exporter.FlushInterval)
	defer stopTicks()

	defer func() {
		d.running.Store(false)
		d.worker.Done()
	}()

	cfg := &poller.Config{Ticks: ticks, Wake: d.daemonChan, Wait: nil, Rand: nil, Backoff: poller.Backoff{
		Rand:   nil,
		Base:   0,
		Factor: 0,
		Max:    0,
		Floor:  0,
	}, Interval: 0, Spread: 0, MinWait: 0, StartSpread: 0, Immediate: false}

	// the loop is background work of the exporter: its context carries the component logger, so a panic record of
	// the poller keeps the component attribute
	loopCtx := logctx.With(context.Background(), d.logger)

	_ = poller.Run(loopCtx, cfg, func(ctx context.Context) error {
		// a tick that was buffered before Stop must not start a flush after it
		select {
		case <-d.daemonChan:
			return poller.ErrStop
		default:
		}

		// the periodic flush has no caller: the abort of Stop cancels it through the flights
		d.Flush(ctx)

		return nil
	})
}

// Stop stops the ticker, waits for the periodic worker (and the flush it has in flight) to end, then flushes the
// data one last time, all within ctx. When it returns nil nothing started by the consumer runs any more: no call of
// the exporter can follow it, so the exporter can be closed. When ctx ends first Stop cancels the flushes in progress
// (the context of their Export call; an exporter that ignores it keeps its goroutine until the call returns), flushes
// nothing more and returns the error. It is safe to call it several times.
func (d *DataExporter[T]) Stop(ctx context.Context) error {
	// we don't start the daemon if we are not in bulk mode
	if !d.IsBulk() {
		return d.flushLast(ctx)
	}

	d.stopOnce.Do(func() {
		d.mu.Lock()
		d.stopped = true
		d.mu.Unlock()

		close(d.daemonChan)
	})

	if d.running.Load() {
		d.logger.DebugContext(ctx, "waiting for the periodic flush to end")
	}

	err := d.worker.Wait(ctx)
	if err != nil {
		return d.abandon(ctx, fmt.Errorf("the periodic flush did not end: %w", err))
	}

	return d.flushLast(ctx)
}

// flushLast is the last flush of Stop; a context that has ended sends nothing.
func (d *DataExporter[T]) flushLast(ctx context.Context) error {
	if ctx.Err() != nil {
		return d.abandon(ctx, fmt.Errorf("the last flush did not run: %w", context.Cause(ctx)))
	}

	// the flush waits for the consumer of the store, which a flush that hangs in the exporter holds (an evaluation
	// that flushed itself, see AddEvent): it runs apart, so that Stop gives up at the end of ctx. The goroutine is
	// the group's, it ends when the consumer is free and the flush, now aborted, returns.
	var err error

	// the context of Stop is the bound of this flush
	d.last.Go(func() { err = d.runFlush(ctx, false) })

	waitErr := d.last.Wait(ctx)
	if waitErr != nil {
		return d.abandon(ctx, fmt.Errorf("the last flush did not end: %w", waitErr))
	}

	if err != nil {
		return d.abandon(ctx, err)
	}

	return nil
}

// abandon cancels the flushes in progress when ctx ended, and returns err.
func (d *DataExporter[T]) abandon(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		d.flights.abort(context.Cause(ctx))
	}

	return err
}

// Flush is sending the data to the exporter.
func (d *DataExporter[T]) Flush(ctx context.Context) {
	_ = d.FlushQueue(ctx)
}

// FlushQueue is Flush, it also returns the error of the flush (the manager uses it to back off).
//
// The flush ends at its deadline ([Config.FlushDeadline]: the largest of the flush interval, 30 seconds and the retry
// budget): the call of the exporter is cancelled and the events stay queued for the next flush.
func (d *DataExporter[T]) FlushQueue(ctx context.Context) error { return d.runFlush(ctx, true) }

// runFlush is FlushQueue; with bounded false it adds no deadline of its own (the last flush of Stop, which the
// context of Stop bounds).
func (d *DataExporter[T]) runFlush(ctx context.Context, bounded bool) error {
	store := d.eventStore

	// the flush is a flight: the abort of Stop cancels it, and with it the context that the exporter gets
	ctx, end := d.flights.begin(ctx)
	defer end()

	if d.onFlushed != nil {
		defer d.onFlushed()
	}

	// a flush that begins after the abort of Stop calls no exporter: its context is already cancelled
	if ctx.Err() != nil {
		return fmt.Errorf("the flush was abandoned: %w", context.Cause(ctx))
	}

	// no flush runs longer than its deadline: a call that hangs is cancelled, and the events stay queued for the next
	// flush under the rules of the store and of the retry
	flight := ctx

	if bounded {
		var cancelDeadline context.CancelFunc

		ctx, cancelDeadline = context.WithTimeoutCause(flight, d.exporter.FlushDeadline(), errFlushDeadline)
		defer cancelDeadline()
	}

	send := func(storeCtx context.Context, events []T) error {
		// after the end of the flush (its deadline, or the abort of Stop) nothing more is handed to the exporter, whatever
		// the batch before it answered: the batches not sent stay queued, in order
		if ctx.Err() != nil {
			return fmt.Errorf("the flush ended before the batch was sent: %w", context.Cause(ctx))
		}

		// storeCtx is derived from ctx: it has its values and its end, and the number of the flush
		return d.sendEvents(storeCtx, events)
	}

	var err error

	if d.exporter.MaxBytes > 0 {
		err = store.ProcessPendingBatches(ctx, d.consumerID, d.exporter.MaxBytes, send)
	} else {
		err = store.ProcessPendingEvents(ctx, d.consumerID, send)
	}

	if err != nil {
		if d.deadlineEnded(ctx) {
			d.noteDeadline(ctx)

			err = fmt.Errorf(
				"the flush ran past its deadline of %s: %w: %w",
				d.exporter.FlushDeadline(),
				context.DeadlineExceeded,
				err,
			)
		}

		if d != nil && d.logger != nil {
			d.logger.ErrorContext(ctx, "error while exporting the pending events", slogkit.Err(err))
		}

		return fmt.Errorf("process pending events: %w", err)
	}

	// a flush that reached its deadline is no recovery, even when the exporter answered success for the batch that was
	// cut: the batch is consumed (the store keeps what the exporter returned), but the flush was too slow
	if ctx.Err() == nil && d.timingOut.CompareAndSwap(true, false) {
		d.logger.InfoContext(ctx, "flushes of the exporter end within their deadline again")
	}

	// release the events everybody has consumed instead of waiting for the periodic cleaning
	store.CleanQueue()

	return nil
}

// deadlineEnded says whether the flush ended because its own deadline passed first, not because its parent (the abort
// of Stop, or the context of the caller) ended: the cause of a context is the first that ended it, so a caller that
// ends later, while the exporter cleans up, does not hide the timeout.
func (*DataExporter[T]) deadlineEnded(ctx context.Context) bool {
	return errors.Is(context.Cause(ctx), errFlushDeadline)
}

// noteDeadline logs, once for each run of flushes that time out, that they do.
func (d *DataExporter[T]) noteDeadline(ctx context.Context) {
	if d.timingOut.CompareAndSwap(false, true) {
		d.logger.WarnContext(ctx, "flush attempts of the exporter time out: the events stay queued for the next flush",
			slog.Duration("deadline", d.exporter.FlushDeadline()))
	}
}

// IsBulk return false if we should directly send the data as soon as it is produce.
func (d *DataExporter[T]) IsBulk() bool {
	return d.exporter.Exporter.IsBulk()
}

// GetConsumerID return the consumer ID used in the event store.
func (d *DataExporter[T]) GetConsumerID() string {
	return d.consumerID
}

// GetMaxEventInMemory return the maximum number of event you keep in the cache before calling Flush().
func (d *DataExporter[T]) GetMaxEventInMemory() int64 {
	return d.exporter.MaxEventInMemory
}

// sendEvents is sending the events to the exporter.
func (d *DataExporter[T]) sendEvents(ctx context.Context, events []T) error {
	if len(events) == 0 {
		return nil
	}

	exportableEvents := exportableOf(events)

	// a panic of the exporter is an error of the export, which the event store treats as any other failed export (the
	// events are kept or dropped as it defines, the flush backs off), so the periodic flush and the count trigger go on.
	// The exporter logs through the logger of its own process, which carries its type.
	exportCtx := logctx.With(ctx, d.logger)

	var err error

	perr := panicguard.Call(exportCtx, "exporter export", func() {
		err = d.exporter.Exporter.Export(exportCtx, exportableEvents)
	})
	if perr != nil {
		err = perr
	}

	if err != nil {
		return fmt.Errorf("error while exporting data: %w", err)
	}

	return nil
}

// exportableOf is the events as the exporter takes them. A batch that already is a slice of [ExportableEvent] (every
// manager of the relay) is handed over as it is: the [EventStore] port makes the slice of each call for that call
// and shares it with nobody, so nothing else holds it. Any other batch is copied. The slice belongs to the exporter
// after the call: it may keep it and reorder it, so the caller builds a fresh one for every call and every retry and
// does not read it again.
func exportableOf[T ExportableEvent](events []T) []ExportableEvent {
	if same, ok := any(events).([]ExportableEvent); ok {
		return same
	}

	out := make([]ExportableEvent, len(events))
	for i, event := range events {
		out[i] = ExportableEvent(event)
	}

	return out
}
