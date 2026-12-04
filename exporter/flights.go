package exporter

import (
	"context"
	"sync"
)

// flights tracks the flushes of a consumer that are in progress, so that its stop can cancel them at its deadline: a
// flush that the stop abandoned must not keep an exporter call alive that can be cancelled. It stores no context,
// only the functions that cancel them.
type flights struct {
	cancels map[int]context.CancelCauseFunc
	// cause is why the flushes were aborted; nil until [flights.abort].
	cause error
	next  int
	mu    sync.Mutex
}

// begin returns the context of one flush, derived from parent, and the function that ends it. After an abort the
// context is already cancelled with the cause of the abort, so that a flush that starts late calls no exporter.
func (f *flights) begin(parent context.Context) (context.Context, func()) {
	ctx, cancel := context.WithCancelCause(parent)

	f.mu.Lock()
	defer f.mu.Unlock()

	if f.cause != nil {
		cancel(f.cause)

		return ctx, func() {}
	}

	if f.cancels == nil {
		f.cancels = make(map[int]context.CancelCauseFunc)
	}

	id := f.next
	f.next++
	f.cancels[id] = cancel

	return ctx, func() {
		f.mu.Lock()
		delete(f.cancels, id)
		f.mu.Unlock()

		cancel(nil)
	}
}

// abort cancels the flushes in progress with cause, and every flush that begins later. It reports how many flushes
// were in progress.
func (f *flights) abort(cause error) int {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.cause == nil {
		f.cause = cause
	}

	for _, cancel := range f.cancels {
		cancel(cause)
	}

	return len(f.cancels)
}
