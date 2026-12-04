package exporter

import (
	"context"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
)

var (
	errTryingToSendUnknown       = errors.New("trying to send unknown object to the exporter (deprecated)")
	errTryingToSendUnknownObject = errors.New("trying to send unknown object to the exporter")
	errThisIsNotA                = errors.New("this is not a valid exporter")
)

const (
	defaultFlushInterval    = 60 * time.Second
	defaultMaxEventInMemory = int64(100000)
)

// DataExporter is an exporter that receives the evaluation events of type T.
type DataExporter[T ExportableEvent] interface {
	// Start is launching the ticker to periodically flush the data
	Start()
	// Stop stops the ticker, waits for the periodic flush and flushes the data one last time, all within ctx. When
	// ctx ends first it cancels the flushes in progress (the context of their Export call), abandons what it did
	// not send and returns an error that wraps the cause of ctx.
	Stop(ctx context.Context) error
	// Flush is sending the data to the exporter
	Flush(ctx context.Context)
	// IsBulk return false if we should directly send the data as soon as it is produce
	IsBulk() bool
	// GetConsumerID return the consumer ID used in the event store
	GetConsumerID() string
	// GetMaxEventInMemory return the maximum number of event you keep in the cache before calling Flush()
	GetMaxEventInMemory() int64
	// FlushQueue is Flush that returns the error of the flush (the manager uses it to back off). The context of the
	// Export call ends with ctx and with the abort of [DataExporter.Stop].
	FlushQueue(ctx context.Context) error
}

var _ DataExporter[*FeatureEvent] = (*dataExporterImpl[*FeatureEvent])(nil)

// Config is the configuration of an exporter.
type Config struct {
	Exporter CommonExporter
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
	// most that size (an event larger than it goes alone). Zero: no byte limit.
	//
	// MaxBytes only works with the event store of the manager (NewManager): it needs the batch reading and the size
	// of the events (ProcessPendingBatches, SetSizer), which the concrete store has and the EventStore interface does
	// not. A store of your own that does not implement them ignores MaxBytes and hands the events over in one batch.
	MaxBytes int64
	// MaxFlushBackoff is the longest pause between the flushes that the event count triggers while the exporter keeps
	// failing: the pause starts at one second, doubles with each failed flush up to this value, and the first
	// success resets it. Zero, or a value up to one second, keeps the fixed pause of one second (the default
	// outside the relay proxy).
	MaxFlushBackoff time.Duration
}

type dataExporterImpl[T ExportableEvent] struct {
	eventStore EventStore[T]
	logger     *slog.Logger
	daemonChan chan struct{}
	ticker     *time.Ticker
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
	stopped bool
}

// NewDataExporter create a new DataExporter with the given exporter and his consumer information to consume the data
// from the shared event store.
func NewDataExporter[T ExportableEvent](exporter Config, consumerID string,
	eventStore EventStore[T], logger *slog.Logger) DataExporter[T] {
	if exporter.FlushInterval == 0 {
		exporter.FlushInterval = defaultFlushInterval
	}

	if exporter.MaxEventInMemory == 0 {
		exporter.MaxEventInMemory = defaultMaxEventInMemory
	}

	return &dataExporterImpl[T]{
		consumerID: consumerID,
		eventStore: eventStore,
		logger:     nilguard.LoggerOrDiscard(logger),
		exporter:   exporter,
		daemonChan: make(chan struct{}),
		ticker:     time.NewTicker(exporter.FlushInterval),
	}
}

// Start is launching the ticker to periodically flush the data
// If we have a live exporter we don't start the daemon.
func (d *dataExporterImpl[T]) Start() {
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

	defer func() {
		d.running.Store(false)
		d.worker.Done()
	}()

	for {
		select {
		case <-d.ticker.C:
			// a tick that was buffered before Stop must not start a flush after it
			select {
			case <-d.daemonChan:
				return
			default:
			}

			// the periodic flush has no caller: the abort of Stop cancels it through the flights
			d.Flush(context.Background())
		case <-d.daemonChan:
			// stop the daemon
			return
		}
	}
}

// Stop stops the ticker, waits for the periodic worker (and the flush it has in flight) to end, then flushes the
// data one last time, all within ctx. When it returns nil nothing started by the consumer runs any more: no call of
// the exporter can follow it, so the exporter can be closed. When ctx ends first Stop cancels the flushes in progress
// (the context of their Export call; an exporter that ignores it keeps its goroutine until the call returns), flushes
// nothing more and returns the error. It is safe to call it several times.
func (d *dataExporterImpl[T]) Stop(ctx context.Context) error {
	// we don't start the daemon if we are not in bulk mode
	if !d.IsBulk() {
		return d.flushLast(ctx)
	}

	d.stopOnce.Do(func() {
		d.mu.Lock()
		d.stopped = true
		d.mu.Unlock()

		d.ticker.Stop()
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
func (d *dataExporterImpl[T]) flushLast(ctx context.Context) error {
	if ctx.Err() != nil {
		return d.abandon(ctx, fmt.Errorf("the last flush did not run: %w", context.Cause(ctx)))
	}

	// the flush waits for the consumer of the store, which a flush that hangs in the exporter holds (an evaluation
	// that flushed itself, see AddEvent): it runs apart, so that Stop gives up at the end of ctx. The goroutine is
	// the group's, it ends when the consumer is free and the flush, now aborted, returns.
	var err error

	d.last.Go(func() { err = d.FlushQueue(ctx) })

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
func (d *dataExporterImpl[T]) abandon(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		d.flights.abort(context.Cause(ctx))
	}

	return err
}

// Flush is sending the data to the exporter.
func (d *dataExporterImpl[T]) Flush(ctx context.Context) {
	_ = d.FlushQueue(ctx)
}

// FlushQueue is Flush, it also returns the error of the flush (the manager uses it to back off).
func (d *dataExporterImpl[T]) FlushQueue(ctx context.Context) error {
	store := d.eventStore

	// the flush is a flight: the abort of Stop cancels it, and with it the context that the exporter gets
	ctx, end := d.flights.begin(ctx)
	defer end()

	// a flush that begins after the abort of Stop calls no exporter: its context is already cancelled
	if ctx.Err() != nil {
		return fmt.Errorf("the flush was abandoned: %w", context.Cause(ctx))
	}

	send := func(storeCtx context.Context, events []T) error {
		// the values of the store (the number of the flush) with the end of ctx
		sendCtx, cancel := context.WithCancelCause(storeCtx)
		defer cancel(nil)

		stop := context.AfterFunc(ctx, func() { cancel(context.Cause(ctx)) })
		defer stop()

		return d.sendEvents(sendCtx, events)
	}

	var err error

	if d.exporter.MaxBytes > 0 {
		err = store.ProcessPendingBatches(d.consumerID, d.exporter.MaxBytes, send)
	} else {
		err = store.ProcessPendingEvents(d.consumerID, send)
	}

	if err != nil {
		if d != nil && d.logger != nil {
			d.logger.ErrorContext(ctx, "error while exporting the pending events", slog.String("error", err.Error()))
		}

		return fmt.Errorf("process pending events: %w", err)
	}
	// release the events everybody has consumed instead of waiting for the periodic cleaning
	store.CleanQueue()

	return nil
}

// IsBulk return false if we should directly send the data as soon as it is produce.
func (d *dataExporterImpl[T]) IsBulk() bool {
	return d.exporter.Exporter.IsBulk()
}

// GetConsumerID return the consumer ID used in the event store.
func (d *dataExporterImpl[T]) GetConsumerID() string {
	return d.consumerID
}

// GetMaxEventInMemory return the maximum number of event you keep in the cache before calling Flush().
func (d *dataExporterImpl[T]) GetMaxEventInMemory() int64 {
	return d.exporter.MaxEventInMemory
}

// sendEvents is sending the events to the exporter.
func (d *dataExporterImpl[T]) sendEvents(ctx context.Context, events []T) error {
	if len(events) == 0 {
		return nil
	}

	switch exp := d.exporter.Exporter.(type) {
	case DeprecatedExporterV1:
		return d.sendEventsV1(ctx, exp, events)
	case DeprecatedExporterV2:
		return d.sendEventsV2(ctx, exp, events)
	case Exporter:
		exportableEvents := make([]ExportableEvent, len(events))
		for i, event := range events {
			exportableEvents[i] = ExportableEvent(event)
		}

		err := exp.Export(ctx, d.logger, exportableEvents)
		if err != nil {
			return fmt.Errorf("error while exporting data: %w", err)
		}

		return nil
	default:
		return errThisIsNotA
	}
}

// sendEventsV1 sends the events to an exporter using the legacy logger.
func (d *dataExporterImpl[T]) sendEventsV1(ctx context.Context, exp DeprecatedExporterV1, events []T) error {
	var legacyLogger *log.Logger
	if d.logger != nil {
		legacyLogger = slog.NewLogLogger(d.logger.Handler(), slog.LevelError)
	}

	featureEvents, ok := any(events).([]*FeatureEvent)
	if !ok {
		return errTryingToSendUnknown
	}

	// use dc exporter as a DeprecatedExporterV1
	err := exp.Export(ctx, legacyLogger, featureEvents)
	d.logger.WarnContext(ctx, "You are using an exporter with the old logger."+
		"Please update your custom exporter to comply to the new Exporter interface.")

	if err != nil {
		return fmt.Errorf("error while exporting data (deprecated): %w", err)
	}

	return nil
}

// sendEventsV2 sends the events to an exporter of the deprecated v2 interface.
func (d *dataExporterImpl[T]) sendEventsV2(ctx context.Context, exp DeprecatedExporterV2, events []T) error {
	featureEvents, ok := any(events).([]*FeatureEvent)
	if !ok {
		return errTryingToSendUnknownObject
	}

	err := exp.Export(ctx, d.logger, featureEvents)
	if err != nil {
		return fmt.Errorf("error while exporting data: %w", err)
	}

	return nil
}
