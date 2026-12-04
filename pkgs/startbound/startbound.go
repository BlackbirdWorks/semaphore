// Package startbound is the one deadline of a start: everything that has to come up before the relay is ready (every
// flag source, the segment stores) shares it, so that the time is spent once from the process start, not once for each
// component. A component takes the deadline as a context deadline on its set-up call ([Window.Bound]); it has no timer
// of its own.
package startbound

import (
	"context"
	"sync/atomic"
	"time"
)

// Window is a start bound. The zero value and a nil *Window have no bound: every method does nothing and every call
// keeps its own context.
type Window struct {
	deadline time.Time
	done     <-chan struct{}
	cancel   context.CancelFunc
	ended    atomic.Bool
	released atomic.Bool
}

// New starts a bound of timeout from now, under parent. A timeout of zero or less gives no bound (nil). Release the
// window when the start is over, to free its timer.
func New(parent context.Context, timeout time.Duration) *Window {
	if timeout <= 0 {
		return nil
	}

	ctx, cancel := context.WithTimeout(parent, timeout)

	deadline, _ := ctx.Deadline()

	return &Window{deadline: deadline, done: ctx.Done(), cancel: cancel}
}

// Done is closed when the bound is over, or when the window is released; nil (never) for no bound.
func (w *Window) Done() <-chan struct{} {
	if w == nil {
		return nil
	}

	return w.done
}

// Expired tells that the time of the bound has passed (a release is no expiry). It reads the clock, not the timer, so
// that it is true at the instant of the deadline, before any goroutine that the deadline wakes has run.
func (w *Window) Expired() bool {
	return w != nil && !w.released.Load() && !time.Now().Before(w.deadline)
}

// End closes the window for [Window.Bound]: the start is complete, and a later call is not bounded by it. The first
// pull of the flag sources calls it. The time still runs for [Window.Within].
func (w *Window) End() {
	if w != nil {
		w.ended.Store(true)
	}
}

// Release frees the timer of the window.
func (w *Window) Release() {
	if w != nil {
		w.released.Store(true)
		w.cancel()
	}
}

// Bound returns ctx with the deadline of the start while the start is open: before the end of the bound and before
// [Window.End]. A call that began in the window is cancelled at the deadline, with the cause [context.DeadlineExceeded]
// on the context it returns. Later it returns ctx unchanged. The caller calls the returned function when it is done.
func (w *Window) Bound(ctx context.Context) (context.Context, context.CancelFunc) {
	if w == nil || w.ended.Load() {
		return ctx, noop
	}

	return w.Within(ctx)
}

// Within is like [Window.Bound] but does not stop at [Window.End]: it applies the deadline until the time has passed. A
// component whose set-up can come after the first pull (a segment store that is dialled when a generation first needs
// it) takes this.
func (w *Window) Within(ctx context.Context) (context.Context, context.CancelFunc) {
	if w == nil || w.released.Load() || w.Expired() {
		return ctx, noop
	}

	return context.WithDeadline(ctx, w.deadline)
}

func noop() {}
