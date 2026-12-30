package events

import (
	"cmp"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/service/usage"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
)

// RuntimeConfig configures a [Runtime]. Zero values take the defaults of the dispatcher and the notifications.
type RuntimeConfig struct {
	// Logger receives the logs; nil discards them.
	Logger *slog.Logger
	// Broadcast is the hook called with every change, see [NotificationsConfig.Broadcast].
	Broadcast func(flagruntime.Change)
	// NewManager builds the manager of one exporter, see [DispatcherConfig.NewManager].
	NewManager NewManagerFunc
	// After, Wait and Rand are the timer of the block deadline, the pause of the retries and the source of their
	// jitter, see [DispatcherConfig.After].
	After func(time.Duration) (<-chan time.Time, func())
	Wait  poller.Waiter
	Now   func() time.Time
	Rand  func() float64
	// Usage is the ledger of the per-flag usage counters. The runtime turns it on while an exporter takes usage
	// records, ends a window at every flush interval of those exporters and hands one record for each used flag to
	// them. Nil: no usage records.
	Usage *usage.Ledger
	// UsageTicks ends a usage window at each value received, instead of the flush interval of the exporters: the
	// clock of the windows for a test. Nil keeps the interval.
	UsageTicks <-chan time.Time
	// ExporterDrainContext and NotifierDrainContext replace the drain deadline of each side, see
	// [DispatcherConfig.DrainContext].
	ExporterDrainContext DrainContextFunc
	NotifierDrainContext DrainContextFunc
	// IdentityKey is an optional per-process key for HMAC-SHA256 entry identities. When nil, SHA-256 is used.
	IdentityKey *[sha256.Size]byte
	// Builder builds the exporters and notifiers.
	Builder Builder
	// Hostname is the name of the machine that the notifiers put in their messages and metadata.
	Hostname string
	// QueueSize and BatchSize size the event channel and the batches of its one reader.
	QueueSize int
	BatchSize int
	// NotifierQueueSize is the queue of changes of each notifier.
	NotifierQueueSize int
	// DrainTimeout is the deadline of the drain of what a reload replaces or removes, for an exporter that sets none.
	DrainTimeout time.Duration
}

// Runtime is the dispatcher and the notification worker under one lifecycle.
type Runtime struct {
	Dispatcher    *Dispatcher
	Notifications *Notifications
	usage         *UsageEmitter
	// logger is the logger of the background work of the readers.
	logger *slog.Logger
	// readers are the readers of the usage stores of the exporters now running.
	readers atomic.Pointer[usageReaders]
	// identityKey is the optional per-process HMAC key applied on every reload.
	identityKey *[sha256.Size]byte
	builder     Builder
	// hostname is the name of the machine, given to the notifiers that every reload builds.
	hostname string
	// checks are the startup checks of the exporters of the first reload, set before the runtime runs.
	checks []connectcheck.Target
	// reloadMu serialises the reloads, and guards checks and shut.
	reloadMu sync.Mutex
	// shut is set, under reloadMu, when the shutdown starts: no reload after it turns the ledger on or opens a reader.
	shut bool
}

// ReloadReport says what a reload did with the exporters and the notifiers.
type ReloadReport struct {
	Exporters ReloadSet
	Notifiers ReloadSet
}

// swapped is what the swap of both sides gives: the report so far and what left, to wait for.
type swapped struct {
	report           ReloadReport
	leavingExporters []*managed
	leavingNotifiers []*notifierRun
	leavingReaders   []*lazyReader
}

// NewRuntime returns a runtime with no exporter and no notifier.
func NewRuntime(cfg *RuntimeConfig) *Runtime {
	runtime := &Runtime{
		builder: cfg.Builder, hostname: cfg.Hostname, identityKey: cfg.IdentityKey,
		logger: nilguard.LoggerOrDiscard(cfg.Logger),
		Dispatcher: NewDispatcher(&DispatcherConfig{
			Logger: cfg.Logger, NewManager: cfg.NewManager, Builder: cfg.Builder, QueueSize: cfg.QueueSize,
			BatchSize: cfg.BatchSize, DrainTimeout: cfg.DrainTimeout, After: cfg.After, Wait: cfg.Wait,
			Now: cfg.Now, Rand: cfg.Rand, DrainContext: cfg.ExporterDrainContext,
		}),
		Notifications: NewNotifications(&NotificationsConfig{
			Logger: cfg.Logger, Broadcast: cfg.Broadcast, Builder: cfg.Builder, QueueSize: cfg.NotifierQueueSize,
			DrainTimeout: cfg.DrainTimeout, DrainContext: cfg.NotifierDrainContext,
		}),
	}

	if cfg.Usage != nil {
		runtime.usage = NewUsageEmitter(&UsageEmitterConfig{
			Ledger: cfg.Usage, Collect: runtime.Dispatcher.Collect, Queued: runtime.Dispatcher.FlushUsage,
			Now: cfg.Now, Ticks: cfg.UsageTicks, Logger: cfg.Logger,
		})
	}

	return runtime
}

// Start starts the dispatcher and the consumer of the changes channel (nil for none). The end of ctx shuts both
// down, each with the drain timeout of the configuration.
func (r *Runtime) Start(ctx context.Context, changes <-chan flagruntime.Change) error {
	err := r.Dispatcher.Start(ctx)
	if err != nil {
		return err
	}

	if r.usage != nil {
		r.usage.Start(ctx)
	}

	return r.Notifications.Start(ctx, changes)
}

// Collect hands an evaluation event to the exporters, see [Dispatcher.Collect].
func (r *Runtime) Collect(event Event) bool { return r.Dispatcher.Collect(event) }

// CollectClient hands an event that a client chose in every field to the exporters, see [Dispatcher.CollectClient].
func (r *Runtime) CollectClient(event Event) bool { return r.Dispatcher.CollectClient(event) }

// DropNotPublic counts events of a caller without a key that were refused for a flag that is not public.
func (r *Runtime) DropNotPublic(count int) { r.Dispatcher.DropNotPublic(count) }

// Reload builds the exporters and the notifiers of the specs, checks that both sides are open, and applies both
// in place. When an entry fails to build, or one side is closed, nothing is changed and the error says why (every
// failing entry is named).
func (r *Runtime) Reload(
	ctx context.Context, specs Specs,
) (ReloadReport, error) {
	specs.Hostname = r.hostname
	specs.IdentityKey = r.identityKey

	expDefs, expErr := r.builder.Exporters(ctx, specs)
	notDefs, notErr := r.builder.Notifiers(ctx, specs)

	err := errors.Join(expErr, notErr)
	if err != nil {
		return ReloadReport{}, err
	}

	r.keepChecks(expDefs)

	return r.Apply(ctx, expDefs, notDefs)
}

// Shutdown shuts down the notification worker and the dispatcher within the deadline of ctx.
func (r *Runtime) Shutdown(
	ctx context.Context,
) (ShutdownReport, error) {
	// both sides shut down at the same time, under the same deadline: a notifier that holds its deadline must not
	// leave the exporters with a deadline that has passed
	var notErr error

	var wg sync.WaitGroup

	r.stopUsage()

	wg.Go(func() { notErr = r.Notifications.Shutdown(ctx) })

	report, dispErr := r.Dispatcher.Shutdown(ctx)

	wg.Wait()

	return report, errors.Join(notErr, dispErr)
}

// DrainEvents is the first part of [Runtime.Shutdown]: it stops taking events, delivers what the queue holds to the
// exporters and closes each of them, every exporter within its own drain deadline and all of them within ctx. The
// notifiers drain in the same window, side by side with the exporters: they deliver the changes they hold, and a call
// that is still running when ctx ends is cancelled through its context. No change is taken after it. A later
// [Runtime.Shutdown] finds both closed and returns the report of the exporters.
func (r *Runtime) DrainEvents(ctx context.Context) (ShutdownReport, error) {
	var notErr error

	var wg sync.WaitGroup

	r.stopUsage()

	wg.Go(func() { notErr = r.Notifications.Shutdown(ctx) })

	report, err := r.Dispatcher.Shutdown(ctx)

	wg.Wait()

	if err != nil || notErr != nil {
		return report, fmt.Errorf("drain the exporters and notifiers: %w", errors.Join(err, notErr))
	}

	return report, nil
}

// DrainWindow is the window that [Runtime.DrainEvents] needs: the longest drain deadline of the exporters that run
// or are closing, or the drain timeout of the notifiers when that is longer.
func (r *Runtime) DrainWindow() time.Duration {
	return max(r.Dispatcher.longestDrain(), r.Notifications.cfg.DrainTimeout)
}

// Status returns the snapshot of the dispatcher and the notifications.
func (r *Runtime) Status() Status {
	status := r.Dispatcher.Status()
	status.Notifiers = r.Notifications.Status().Notifiers

	if r.usage != nil {
		if stats := r.usage.Stats(); stats.Enabled {
			status.Usage = UsageStatus{
				Flags: stats.Flags, Pending: stats.Pending, Windows: stats.Drains, Queued: stats.Queued,
				Deferred: stats.Deferred,
			}
		}
	}

	return status
}

// Apply publishes the two sets of definitions, in one operation, and waits for the drains of what left: the part of a
// [Runtime.Reload] that comes after the build, for a caller that builds definitions of its own (see
// [NewExporterDef] and [NewNotifierDef]). When one side is closed nothing is changed and the error says so.
func (r *Runtime) Apply(ctx context.Context, expDefs []ExporterDef, notDefs []NotifierDef) (ReloadReport, error) {
	set, err := r.swapBoth(ctx, expDefs, notDefs)
	if err != nil {
		return ReloadReport{}, err
	}

	// the readers that went close here, after the lock: a read in flight on one ends with an error of its store
	for _, gone := range set.leavingReaders {
		gone.close()
	}

	// both drain waits start now, each with its deadline measured from the swap, and run at the same time: neither
	// side's wait delays the other's cut
	expCtx, cancelExp := r.Dispatcher.newDrainContext(ctx, r.Dispatcher.longestDrainOf(set.leavingExporters))
	defer cancelExp()

	notCtx, cancelNot := r.Notifications.newDrainContext(ctx)
	defer cancelNot()

	var wg sync.WaitGroup

	// the drains of the sets that left run at runtime, on a reload: a panic in one is logged and ends that drain only
	wg.Go(func() {
		panicguard.Run(expCtx, "reload: drain the exporters that left", func() {
			r.Dispatcher.finishReload(expCtx, &set.report.Exporters, set.leavingExporters)
		})
	})
	wg.Go(func() {
		panicguard.Run(notCtx, "reload: drain the notifiers that left", func() {
			r.Notifications.finishReload(notCtx, &set.report.Notifiers, set.leavingNotifiers)
		})
	})

	wg.Wait()

	return set.report, nil
}

// swapBoth checks that both sides are open and publishes both sets, in one operation: reloads are serialised,
// and both lifecycle locks are held, so that no other reload and no shutdown can come between the two sets.
// The locks are released before the drains are waited for.
func (r *Runtime) swapBoth(ctx context.Context, expDefs []ExporterDef, notDefs []NotifierDef) (*swapped, error) {
	r.reloadMu.Lock()
	defer r.reloadMu.Unlock()

	r.Dispatcher.lifecycle.Lock()
	defer r.Dispatcher.lifecycle.Unlock()

	r.Notifications.lifecycle.Lock()
	defer r.Notifications.lifecycle.Unlock()

	if r.shut || r.Dispatcher.closed.Load() || r.Notifications.closed {
		return nil, ErrClosed
	}

	out := &swapped{}

	r.endUsageIfLastLeaves(expDefs)

	out.report.Exporters, out.leavingExporters = r.Dispatcher.swapSetLocked(ctx, expDefs)
	out.report.Notifiers, out.leavingNotifiers = r.Notifications.swapSetLocked(ctx, notDefs)

	// in the same locked step as the swap, so that two overlapping reloads set the window in the order of the sets
	r.syncUsage(expDefs)

	// the readers go with the exporters, in the same step: a request never meets the exporters of one reload and the
	// readers of another
	out.leavingReaders = r.syncReaders(expDefs)

	return out, nil
}

// endUsage ends the last usage window before the exporters drain: the counts of the answers served since the last
// tick are records in the queue by the time the dispatcher stops taking events. Called again it finds nothing new.
func (r *Runtime) endUsage() {
	if r.usage != nil {
		r.usage.Stop()
	}
}

// endUsageIfLastLeaves ends the open usage window, to the exporters of the current set, when the set to come has no
// exporter of usage records: the counts of the window belong to the exporters that leave, and the ledger stops
// counting after the swap. It is the end of a window like the one of the shutdown, and the loop keeps running. A set
// that still has an exporter of usage records (replaced or not) keeps the window. The lifecycle lock is held.
func (r *Runtime) endUsageIfLastLeaves(defs []ExporterDef) {
	if r.usage == nil || r.Dispatcher.activeUsage.Load() == 0 {
		return
	}

	if slices.ContainsFunc(defs, func(def ExporterDef) bool { return def.EventType == EventTypeUsage }) {
		return
	}

	r.usage.FlushTo(r.Dispatcher.deliverNow)
}

// syncUsage turns the counters on while an exporter takes usage records, and sets the window to the shortest flush
// interval of those exporters.
func (r *Runtime) syncUsage(defs []ExporterDef) {
	if r.usage == nil {
		return
	}

	window := time.Duration(0)

	for i := range defs {
		if defs[i].EventType != EventTypeUsage {
			continue
		}

		every := cmp.Or(defs[i].Config.FlushInterval, DefaultUsageWindow)
		window = cmp.Or(min(window, every), every)
	}

	r.usage.SetWindow(window)
}

// keepChecks keeps the checks of the exporters of the first reload.
func (r *Runtime) keepChecks(defs []ExporterDef) {
	r.reloadMu.Lock()
	defer r.reloadMu.Unlock()

	if r.checks == nil {
		r.checks = checkTargets(defs)
	}
}

// stopUsage ends the usage window and closes the readers, in one step with the flag that no reload can undo them:
// a reload that comes after finds the runtime closed.
func (r *Runtime) stopUsage() {
	r.reloadMu.Lock()
	defer r.reloadMu.Unlock()

	r.shut = true

	r.endUsage()
	r.closeReaders()
}
