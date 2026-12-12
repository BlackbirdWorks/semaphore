package valkeysegment

import (
	"sync"
	"time"
)

// The schedule on which a feature that the store refused (an ACL that lacks HMGET, MULTI or EXEC) is tried again: the
// first time after recheckFirst, then after twice the wait of the try before, up to recheckCap.
const (
	recheckFirst = time.Minute
	recheckCap   = 15 * time.Minute
	// backoffFactor is how many times longer each wait is than the one before.
	backoffFactor = 2
)

// recheck is the schedule of the retries of one refused feature. The zero value is not armed.
type recheck struct {
	at    time.Time
	delay time.Duration
	mu    sync.Mutex
	busy  bool
}

// arm starts the schedule at the moment the feature was refused.
func (r *recheck) arm(now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.delay = recheckFirst
	r.at = now.Add(r.delay)
	r.busy = false
}

// claim tells the one caller that may try the feature now: the time of the next try has come and no other try runs.
func (r *recheck) claim(now time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.busy || r.delay == 0 || now.Before(r.at) {
		return false
	}

	r.busy = true

	return true
}

// failed ends a try that did not bring the feature back: the next try is twice as far, to the cap.
func (r *recheck) failed(now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.delay = min(r.delay*backoffFactor, recheckCap)
	r.at = now.Add(r.delay)
	r.busy = false
}

// done ends a try that brought the feature back.
func (r *recheck) done() {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.delay, r.busy = 0, false
}

// release ends a try that did not run to an answer (the relay is stopping): the schedule stays as it was.
func (r *recheck) release() {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.busy = false
}
