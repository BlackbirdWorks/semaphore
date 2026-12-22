// Package calldecision decides how a shared call to the store ended, exactly once, under one lock: either the store
// returned in time or its deadline fired first. Whichever takes the lock first wins; the other then counts for nothing.
//
// The rule is by the order of the two events at the lock, not by the instants of the reply and of the deadline: the
// deadline of a call is a runtime timer, and the clock package of the repository cannot stand in for it, so a
// comparison of instants would not be deterministic in a test. A reply that comes a hair before the deadline but
// takes the lock after the callback counts as overdue; the window is the time between the return of the store and the
// next few instructions.
package calldecision

import (
	"sync"
)

// Decision is the verdict on one call. The zero value is a call that is still running.
type Decision struct {
	mu       sync.Mutex
	returned bool // the store returned before its deadline fired
	overdue  bool // the deadline fired before the store returned
}

// Expire is called when the deadline of the call fires. It runs onOverdue, under the lock of the decision, unless the
// store has already returned in time, and reports whether it ran.
func (d *Decision) Expire(onOverdue func()) bool {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.returned {
		return false // the store was in time: nothing is overdue
	}

	d.overdue = true

	onOverdue()

	return true
}

// Return is called when the store returned. It reports whether the deadline had fired first, so the reply is late.
// After it, Expire runs nothing.
func (d *Decision) Return() bool {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.returned = !d.overdue

	return d.overdue
}
