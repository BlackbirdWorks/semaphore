package relaycore

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// lateReleaseBound bounds the cleanup that follows the loops of a shutdown that passed its deadline.
const lateReleaseBound = 5 * time.Second

// segmentVersionTick is the resolution of the watcher of the version keys of the segments: a key is read when its
// own interval is due (100ms is the shortest interval of a definition).
const segmentVersionTick = 100 * time.Millisecond

// Run starts the loops (the reader, the source, the engine, the notification worker and the cache directory
// writer) and blocks until ctx is done or [Core.Shutdown] is called. It returns nil after the loops ended and the
// cache directory wrote what it held. It does not stop the exporters and notifiers: [Core.Shutdown] drains them,
// and must always be called. Run can be called once, and not after Shutdown.
func (c *Core) Run(ctx context.Context) error {
	c.mu.Lock()

	switch c.phase {
	case phaseRunning:
		c.mu.Unlock()

		return ErrAlreadyRunning
	case phaseClosed:
		c.mu.Unlock()

		return ErrClosed
	case phaseNew:
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	c.cancel = cancel
	c.phase = phaseRunning

	started := context.WithoutCancel(runCtx)
	c.roundCtx.Store(&started)
	c.mu.Unlock()

	defer close(c.runDone)

	// the cache directory brings back the last generation before the first pass
	c.restore(ctx)

	// before anything can dial or flush: a first failure is already left to the check
	if !c.noChecks {
		connectcheck.Start(c.connChecks)
	}

	// the exporters and notifiers outlive the loops: only Shutdown ends them, with its own deadline
	err := c.events.Start(context.WithoutCancel(ctx), c.engine.Changes())
	if err != nil {
		return fmt.Errorf("start the events: %w", err)
	}

	var loops sync.WaitGroup

	if !c.noChecks {
		loops.Go(func() { c.runConnectionChecks(runCtx) })
	}

	loops.Go(func() { c.engine.Run(runCtx) })
	loops.Go(func() { c.runSchedule(runCtx) })
	loops.Go(func() {
		dataErr := c.data.Run(runCtx, c.feed)
		if dataErr != nil {
			c.log.LogAttrs(runCtx, slog.LevelError, "the flag data source stopped", slog.Any("error", dataErr))
		}
	})
	loops.Go(func() { c.segs.Run(runCtx) })
	loops.Go(func() {
		views := func() []*segmentruntime.View { return c.holder.Load().SegmentViews() }

		var onSnapshot func()
		if c.inProcess {
			onSnapshot = c.engine.SnapshotChanged
		}

		segmentruntime.RunVersions(runCtx, views, &segmentruntime.Poll{
			Wait: c.segWait, Tick: segmentVersionTick, Jitter: c.segJitter, Logger: c.log,
			Settling: c.segs.Settling, OnSnapshot: onSnapshot,
		})
	})
	loops.Go(func() {
		srcErr := c.src.Run(runCtx, c.feed)
		if srcErr != nil {
			c.log.LogAttrs(runCtx, slog.LevelError, "the change source stopped", slog.Any("error", srcErr))
		}
	})

	c.runWatches(runCtx, &loops)

	if c.accel != nil {
		// it only asks the reader to poll: it ends with the run and is joined by it
		loops.Go(func() {
			accelErr := c.accel.Run(runCtx)
			if accelErr != nil {
				c.log.LogAttrs(runCtx, slog.LevelError, "the event accelerator stopped", slog.Any("error", accelErr))
			}
		})
	}

	// the writer of the cache directory outlives the change source: it writes the last generation before it returns
	stateStop := c.runStateWriter(ctx)

	<-runCtx.Done()
	loops.Wait()
	stateStop()

	return c.startFailure()
}

// runConnectionChecks checks each connection once and logs the result. It runs beside the other loops and nothing waits
// for it: a failed check is a warning, and a panic is caught and logged.
func (c *Core) runConnectionChecks(ctx context.Context) {
	ctx = logctx.With(ctx, logctx.Component(c.log, "connectioncheck"))

	record := func(res *connectcheck.Result) {
		if c.checkMetric != nil {
			c.checkMetric.Record(res)
		}

		if c.startGate == nil {
			return
		}

		err := c.startGate.Record(res)
		if err != nil {
			c.failStart(ctx, err)
		}
	}

	panicguard.Run(ctx, "connection checks", func() { connectcheck.Run(ctx, c.connChecks, record) })
}

// runStateWriter starts the writer of the cache directory, if there is one, and returns the function that stops it
// and waits for its last write.
func (c *Core) runStateWriter(ctx context.Context) func() {
	if c.state == nil {
		return func() {}
	}

	writerCtx, stop := context.WithCancel(context.WithoutCancel(ctx))

	var writer sync.WaitGroup

	writer.Go(func() { c.state.Run(writerCtx) })

	return func() {
		stop()
		writer.Wait()
	}
}

// Reload applies a new bootstrap file in place. Only the admin keys apply live; every
// other change is kept out and named in the PendingRestart of the status (the connections, the flag sources, the
// exporters, the notifiers, the listeners). The reload is asynchronous and latest-wins: the engine takes the file in
// its next round, and the outcome is in the status. cfg must be a loaded and validated file, and belongs to the core
// afterwards.
func (c *Core) Reload(cfg *bootstrap.Config) error {
	if cfg == nil {
		return ErrNilConfig
	}

	if !cfg.HasFlagSources() {
		return &BuildError{Path: "flagSets", Err: ErrNoFlagSets}
	}

	c.mu.Lock()
	closed := c.phase == phaseClosed
	c.mu.Unlock()

	if closed {
		return ErrClosed
	}

	err := c.reloadSources(cfg)
	if err != nil {
		return err
	}

	c.engine.Reload(cfg)

	return nil
}

// Shutdown stops the core in order: it stops the reader, the source and the engine (nothing new enters the
// runtime), waits for the cache directory to write what it holds, drains the exporters and notifiers until the
// deadline of ctx, and releases the connections. It is safe to call without Run, and more than once: a later
// call waits for the first and returns its result. When ctx ends first, Shutdown returns an error that wraps
// [ErrNotDrained] and the context error, and what did not stop keeps stopping in the background: a goroutine of
// the core then releases the cache directory and the collector once the loops ended. A later call waits for that
// cleanup within its own context.
func (c *Core) Shutdown(ctx context.Context) error {
	if !c.shutdownStarted.CompareAndSwap(false, true) {
		return c.awaitFirst(ctx)
	}

	defer close(c.finished)

	c.shutdownErr = c.stopAll(ctx)

	return c.shutdownErr
}

// awaitFirst is what a later Shutdown does: it waits, within its own context, for the first call and for the
// cleanup that follows the loops, and returns the result of the first call.
func (c *Core) awaitFirst(ctx context.Context) error {
	for _, done := range []<-chan struct{}{c.finished, c.released} {
		select {
		case <-done:
		case <-ctx.Done():
			return fmt.Errorf("%w: %w", ErrNotDrained, context.Cause(ctx))
		}
	}

	return c.shutdownErr
}

func (c *Core) stopAll(ctx context.Context) error {
	c.mu.Lock()
	wasRunning := c.phase == phaseRunning
	c.phase = phaseClosed
	cancel := c.cancel
	c.mu.Unlock()

	var errs []error

	loopsDone := true

	if wasRunning {
		cancel()

		select {
		case <-c.runDone:
		case <-ctx.Done():
			loopsDone = false

			errs = append(errs, fmt.Errorf("%w: the loops: %w", ErrNotDrained, context.Cause(ctx)))
		}
	}

	_, err := c.events.Shutdown(ctx)
	if err != nil {
		errs = append(errs, fmt.Errorf("drain the events: %w", err))
	}

	// the cache directory and the service belong to the loops: they are closed only after the loops ended
	if loopsDone {
		c.release(ctx)

		return errors.Join(errs...)
	}

	// the loops are still stopping: the cleanup runs once, when they have, in a goroutine of the core. Run closes
	// runDone, and it was called, since the loops are not done.
	go func() {
		<-c.runDone

		// the deadline of the shutdown has passed: the cleanup has a bound of its own
		late, endLate := context.WithTimeout(context.WithoutCancel(ctx), lateReleaseBound)
		defer endLate()

		c.release(late)
	}()

	return errors.Join(errs...)
}

// release frees what the core holds besides the loops: the collector, the cache directory, the idle connections
// and the flag service. It runs after the loops ended (or when New failed before they could start).
func (c *Core) release(ctx context.Context) {
	c.releaseOnce.Do(func() {
		defer close(c.released)

		c.releaseAll(ctx)
	})
}

// unregisterMetrics removes the collectors of the core from the registry.
func (c *Core) unregisterMetrics() {
	if c.collector != nil && c.registry != nil {
		c.registry.Unregister(c.collector)
	}

	if c.segObsRegistered {
		c.registry.Unregister(c.segObs)
	}

	if c.flagMetrics != nil {
		c.registry.Unregister(c.flagMetrics)
	}

	if c.accelMetrics != nil {
		c.registry.Unregister(c.accelMetrics)
	}

	if c.checkMetric != nil {
		c.registry.Unregister(c.checkMetric)
	}

	if c.s3Metrics != nil {
		c.registry.Unregister(c.s3Metrics)
	}
}

func (c *Core) releaseAll(ctx context.Context) {
	c.unregisterMetrics()

	if c.events != nil {
		_, err := c.events.Shutdown(ctx)
		if err != nil {
			c.log.LogAttrs(ctx, slog.LevelWarn, "the event dispatcher did not shut down cleanly", slogkit.Err(err))
		}
	}

	if c.state != nil {
		err := c.state.Close()
		if err != nil {
			c.log.LogAttrs(ctx, slog.LevelError, "close the cache directory", slog.Any("error", err))
		}
	}

	c.closeStores(ctx)

	//nolint:errcheck // empty spec map cannot fail validation; only closes existing clients
	_ = c.factory.Replace(map[string]connection.Spec{})

	if c.svc != nil {
		c.svc.Close()
	}

	// it waits for the dialer calls that ignore their context, so only the wait for the DAX builds comes after it
	if c.segs != nil {
		err := c.segs.Shutdown(ctx)
		if err != nil {
			c.log.LogAttrs(ctx, slog.LevelError, "close the segment stores", slog.Any("error", err))
		}
	}

	// the very last step: a DAX client build that hangs can only use what is left of the bound, never the time of
	// the steps above (a client that arrives later is closed by the factory itself)
	waitErr := c.factory.Wait(ctx)
	if waitErr != nil {
		c.log.LogAttrs(ctx, slog.LevelError, "wait for the DAX client builds", slog.Any("error", waitErr))
	}
}

// closeStores releases the connections and the clients of the object stores.
func (c *Core) closeStores(ctx context.Context) {
	objectstore.ReleaseStores(ctx, c.stores, func(err error) {
		c.log.LogAttrs(ctx, slog.LevelError, "close an object store", slog.Any("error", err))
	})
}

// runWatches starts the watch of every ConfigMap and mongodb connection that has one: a change of the ConfigMap or
// of a collection asks the places that read from that connection for a pass at once, and no other place (the pass
// reads the object, so the watch carries no state and the polling stays the safety net). The watches end with ctx, and
// [sync.WaitGroup.Wait] of the caller joins them.
func (c *Core) runWatches(ctx context.Context, loops *sync.WaitGroup) {
	ctx = logctx.With(ctx, logctx.Component(c.log, tracing.ComponentFlagSource))

	for _, name := range slices.Sorted(maps.Keys(c.watched)) {
		store := c.watched[name]

		loops.Go(func() { store.Watch(ctx, func() { c.poll.NudgeConnection(name) }) })
	}

	for _, name := range slices.Sorted(maps.Keys(c.mongoWatched)) {
		store := c.mongoWatched[name]

		loops.Go(func() { store.Watch(ctx, func() { c.poll.NudgeConnection(name) }) })
	}
}
