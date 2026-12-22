package events

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

// notifierName is the notifier name: the counters that survive the reloads, and its latest instance.
type notifierName struct {
	last   lastError
	latest atomic.Pointer[notifierRun]
	name   string
	// handed counts the changes offered to an instance of the name, before they are queued or dropped.
	handed atomic.Uint64
	// taken counts the changes an instance took from its queue.
	taken     atomic.Uint64
	delivered atomic.Uint64
	errors    atomic.Uint64
	panics    atomic.Uint64
	// droppedFull counts the changes a full queue refused, droppedCut the ones taken or left at a cut drain.
	droppedFull atomic.Uint64
	droppedCut  atomic.Uint64
}

// notifierRun is a running notifier instance: its queue and its goroutine.
type notifierRun struct {
	logger   *slog.Logger
	queue    chan flagruntime.Change
	finished chan struct{}
	// abandon is closed when the drain deadline passed: the goroutine drops what is left in the queue, and the
	// instance that follows it stops waiting for it.
	abandon chan struct{}
	// cancelCalls cancels the context of the calls: the call in progress ends when the drain deadline passed.
	cancelCalls context.CancelFunc
	// prev is the instance this one replaces: this one calls its notifier after prev delivered its queue.
	prev        *notifierRun
	name        *notifierName
	def         NotifierDef
	state       atomic.Int32
	closeOnce   sync.Once
	abandonOnce sync.Once
}

// status reads the counters in a fixed order, each later one never below the earlier ones it is compared with
// (ended <= taken <= handed - droppedFull), so every snapshot has Handed = Delivered + Errors + Panics + Dropped +
// Queued + InFlight with no negative part, and no total goes down.
func (e *notifierName) status() NotifierStatus {
	delivered := e.delivered.Load()
	errs := e.errors.Load()
	panics := e.panics.Load()
	cut := e.droppedCut.Load()
	full := e.droppedFull.Load()
	taken := e.taken.Load()
	handed := e.handed.Load()

	out := NotifierStatus{
		Name:      e.name,
		LastError: e.last.get(),
		Delivered: delivered,
		Errors:    errs,
		Panics:    panics,
		Dropped:   full + cut,
		Handed:    handed,
		Queued:    handed - full - taken,
		InFlight:  taken - delivered - errs - panics - cut,
	}

	if latest := e.latest.Load(); latest != nil {
		out.Kind = latest.def.Kind
		out.State = stateName(latest.state.Load())
	}

	return out
}

func newNotifierRun(
	ctx context.Context, def NotifierDef, name *notifierName, prev *notifierRun, cfg *NotificationsConfig,
) *notifierRun {
	// the calls are background work of the run: its logger, no cancel of the caller, one cancel of their own
	callCtx, cancelCalls := context.WithCancel(context.WithoutCancel(ctx))

	run := &notifierRun{
		cancelCalls: cancelCalls,
		def:         def,
		name:        name,
		prev:        prev,
		queue:       make(chan flagruntime.Change, cfg.QueueSize),
		finished:    make(chan struct{}),
		abandon:     make(chan struct{}),
		logger:      cfg.Logger.With(slog.String("notifier", def.Name), slog.String("kind", def.Kind)),
	}

	go run.loop(logctx.With(callCtx, run.logger))

	return run
}

// offer queues the change, or drops it when the queue is full. It never blocks.
func (r *notifierRun) offer(change flagruntime.Change) {
	r.name.handed.Add(1)

	select {
	case r.queue <- change:
	default:
		r.name.droppedFull.Add(1)
	}
}

// loop calls the notifier for each queued change, until the queue is closed and empty. It starts after the
// instance it replaces, so that the changes of a flag set reach the notifier in order across a reload.
func (r *notifierRun) loop(ctx context.Context) {
	defer close(r.finished)
	defer r.cancelCalls()
	// a run that was cut and finishes later is stopped, whoever waited for it
	defer r.state.Store(stateStopped)

	if r.prev != nil {
		select {
		case <-r.prev.finished:
		case <-r.prev.abandon:
		}
	}

	r.prev = nil // the chain of replaced instances does not stay in memory

	for change := range r.queue {
		r.name.taken.Add(1)
		r.deliver(ctx, change)
	}
}

// deliver calls the notifier for one taken change, unless the drain was cut: then the change is dropped and counted.
func (r *notifierRun) deliver(ctx context.Context, change flagruntime.Change) {
	select {
	case <-r.abandon:
		r.name.droppedCut.Add(1)
	default:
		r.call(ctx, change)
	}
}

// call runs the notifier for one change: an error is counted and logged, a panic is recovered by the guard (logged once
// with its type and stack, never its value) and counted.
func (r *notifierRun) call(ctx context.Context, change flagruntime.Change) {
	var err error

	panicErr := panicguard.Call(ctx, "notifier "+r.def.Name, func() {
		err = r.def.Notifier.Reveal().Notify(ctx, change.Diff)
	})
	if panicErr != nil {
		r.name.panics.Add(1)
		r.name.last.set(ErrorPanic)

		return
	}

	if err != nil {
		r.name.errors.Add(1)
		r.name.last.set(classify(err))
		// the message of the error is not logged: a notifier error can carry the webhook URL.
		r.logger.LogAttrs(ctx, slog.LevelError, "the notifier failed",
			slog.String("flagSet", change.FlagSet), slog.String("class", string(classify(err))))

		return
	}

	r.name.delivered.Add(1)
	r.name.last.set(ErrorNone)
}

// close stops taking changes; the goroutine delivers the queue and ends. The caller guarantees that nobody
// offers any more.
func (r *notifierRun) close() {
	r.closeOnce.Do(func() {
		r.state.CompareAndSwap(stateRunning, stateDraining)
		close(r.queue)
	})
}

// isFinished says whether the goroutine of the instance ended.
func (r *notifierRun) isFinished() bool {
	select {
	case <-r.finished:
		return true
	default:
		return false
	}
}

// wait waits for the goroutine until the deadline of ctx. On the deadline the changes still queued are dropped and
// counted at once, and the call in progress is cancelled through its context: it ends with an error, as soon as the
// notifier honours the context.
func (r *notifierRun) wait(ctx context.Context) bool {
	// a run that finished is not cut, whatever the deadline: with both ready, select would pick at random
	if r.isFinished() {
		r.state.Store(stateStopped)

		return true
	}

	select {
	case <-r.finished:
		r.state.Store(stateStopped)

		return true
	case <-ctx.Done():
		r.abandonOnce.Do(func() { close(r.abandon) })
		// only a draining run is cut: one whose loop ended meanwhile stays stopped
		r.state.CompareAndSwap(stateDraining, stateCut)
		r.cancelCalls()
		r.dropQueued()

		return false
	}
}

// dropQueued counts what the queue of a cut instance still holds as dropped, at once. The call in progress stays in
// flight until it returns. The caller closed the queue, so the range ends; the loop of the instance may take
// changes at the same time, each change is taken once.
func (r *notifierRun) dropQueued() {
	for range r.queue {
		r.name.taken.Add(1)
		r.name.droppedCut.Add(1)
	}
}
