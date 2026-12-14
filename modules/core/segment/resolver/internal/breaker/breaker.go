// Package breaker is the circuit breaker of one segment of the resolver: it counts consecutive failed calls to the
// store and, once open, refuses calls until a cool-down has passed.
package breaker

import (
	"sync"
	"time"
)

// State is the state of the circuit breaker of a segment.
type State uint8

const (
	// Closed lets every call through.
	Closed State = iota
	// Open answers Unknown at once, without a call to the store.
	Open
	// HalfOpen lets one probe call through; its result closes or reopens the breaker.
	HalfOpen
)

// String implements [fmt.Stringer].
func (s State) String() string {
	switch s {
	case Closed:
		return "closed"
	case Open:
		return "open"
	case HalfOpen:
		return "half-open"
	}

	return "invalid"
}

// Outcome is how a call to the store went for a segment.
type Outcome uint8

const (
	// Success means the store answered.
	Success Outcome = iota
	// Failure means the call failed and left a lookup of the segment unanswered.
	Failure
	// Neutral means the store replied without error and could not tell (a set that is not loaded): it says nothing
	// about the health of the store.
	Neutral
)

// Transition is a change of state, reported to the observer.
type Transition struct {
	From, To State
	Changed  bool
}

// Breaker counts consecutive failed calls. It is safe for concurrent use. Every change of state starts a new
// generation: a call carries the generation it was allowed in, and a result of an older generation (a call that
// started before the breaker opened and finishes while it is half-open) is ignored.
type Breaker struct {
	openedAt  time.Time
	mu        sync.Mutex
	threshold int
	failures  int
	cooldown  time.Duration
	gen       uint64
	state     State
	probing   bool
	// revived is true when an open breaker may probe before the cool-down has passed, see Revive.
	revived bool
}

// New returns a closed breaker that opens after threshold consecutive failures and stays open for cooldown.
func New(threshold int, cooldown time.Duration) *Breaker {
	return &Breaker{threshold: threshold, cooldown: cooldown}
}

// Allow reports whether a call may go to the store at the instant now, and the generation to report the result
// with. An open breaker whose cool-down has passed lets exactly one call through, the probe.
func (b *Breaker) Allow(now time.Time) (bool, uint64, Transition) {
	b.mu.Lock()
	defer b.mu.Unlock()

	switch b.state {
	case Closed:
		return true, b.gen, Transition{}
	case Open:
		if !b.revived && now.Sub(b.openedAt) < b.cooldown {
			return false, b.gen, Transition{}
		}

		b.state, b.probing, b.revived = HalfOpen, true, false
		b.gen++

		return true, b.gen, Transition{From: Open, To: HalfOpen, Changed: true}
	case HalfOpen:
		if b.probing {
			return false, b.gen, Transition{}
		}

		b.probing = true
		b.gen++

		return true, b.gen, Transition{}
	}

	return false, b.gen, Transition{}
}

// Record reports the result of a call that Allow let through, with the generation that Allow returned.
func (b *Breaker) Record(gen uint64, res Outcome, now time.Time) Transition {
	b.mu.Lock()
	defer b.mu.Unlock()

	if gen != b.gen {
		return Transition{} // a call of an older generation: its result says nothing about the present
	}

	switch b.state {
	case Closed:
		return b.recordClosed(res, now)
	case HalfOpen:
		return b.recordProbe(res, now)
	case Open:
		// nothing is allowed while open: a result of this generation cannot exist
	}

	return Transition{}
}

// Revive tells an open breaker that the store is known to answer again: its next Allow lets the probe through without
// waiting for the cool-down. It changes nothing for a closed or half-open breaker, and it does not close the breaker:
// only the result of the probe does.
func (b *Breaker) Revive() {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.state == Open {
		b.revived = true
	}
}

// Snapshot returns the state and the number of consecutive failures a closed breaker has counted.
func (b *Breaker) Snapshot() (State, int) {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.state, b.failures
}

func (b *Breaker) recordClosed(res Outcome, now time.Time) Transition {
	switch res {
	case Success:
		b.failures = 0
	case Neutral:
		// not a failure and not a proof of health
	case Failure:
		b.failures++
		if b.failures >= b.threshold {
			b.state, b.openedAt, b.revived = Open, now, false
			b.gen++

			return Transition{From: Closed, To: Open, Changed: true}
		}
	}

	return Transition{}
}

func (b *Breaker) recordProbe(res Outcome, now time.Time) Transition {
	switch res {
	case Success:
		b.state, b.failures, b.probing = Closed, 0, false
		b.gen++

		return Transition{From: HalfOpen, To: Closed, Changed: true}
	case Failure:
		b.state, b.openedAt, b.probing, b.revived = Open, now, false, false
		b.gen++

		return Transition{From: HalfOpen, To: Open, Changed: true}
	case Neutral:
		// the probe learned nothing: the next call may probe again
		b.probing = false
		b.gen++
	}

	return Transition{}
}
