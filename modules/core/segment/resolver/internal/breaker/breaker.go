// Package breaker is the circuit breaker of one segment of the resolver: it counts consecutive failed calls to the
// store and, once open, refuses calls until a cool-down has passed.
package breaker

import (
	"sync"
	"time"
)

const (
	// Closed lets every call through.
	Closed State = iota
	// Open answers Unknown at once, without a call to the store.
	Open
	// HalfOpen lets one probe call through; its result closes or reopens the breaker.
	HalfOpen
)

const (
	// Success means the store answered.
	Success Outcome = iota
	// Failure means the call failed and left a lookup of the segment unanswered.
	Failure
	// Neutral means the store replied without error and could not tell (a set that is not loaded): it says nothing
	// about the health of the store.
	Neutral
	// TimedOut is a [Failure] because no answer came in time.
	TimedOut
)

// State is the state of the circuit breaker of a segment.
type State uint8

// Outcome is how a call to the store went for a segment.
type Outcome uint8

// Transition is a change of state, reported to the observer.
type Transition struct {
	From, To State
	Changed  bool
}

// Refusal is the state and the cause that [Breaker.Allow] refused a call on, read under the lock that refused it.
type Refusal struct {
	Cause Cause
	State State
}

// Cause is what made a breaker open.
type Cause struct {
	// Failures is the number of consecutive failed calls, failed probes counted.
	Failures int
	// TimedOut is true when the last failure ran out of time.
	TimedOut bool
}

// Breaker counts consecutive failed calls. It is safe for concurrent use. Every change of state starts a new
// generation: a call carries the generation it was allowed in, and a result of an older generation (a call that
// started before the breaker opened and finishes while it is half-open) is ignored.
type Breaker struct {
	openedAt  time.Time
	trippedAt time.Time // when it left closed: a failed probe moves openedAt only
	mu        sync.Mutex
	threshold int
	failures  int
	// failedProbes counts the probes that failed since it left closed
	failedProbes int
	cooldown     time.Duration
	gen          uint64
	state        State
	probing      bool
	timedOut     bool
	// revived is true when an open breaker may probe before the cool-down has passed, see Revive.
	revived bool
}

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

// New returns a closed breaker that opens after threshold consecutive failures and stays open for cooldown.
func New(threshold int, cooldown time.Duration) *Breaker {
	return &Breaker{threshold: threshold, cooldown: cooldown}
}

// Allow reports whether a call may go to the store at the instant now, and the generation to report the result
// with. An open breaker whose cool-down has passed lets exactly one call through, the probe. For a refused call,
// refused (optional) is set to the state and the cause it was refused on.
func (b *Breaker) Allow(now time.Time, refused *Refusal) (bool, uint64, Transition) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.refuses(now) {
		if refused != nil {
			*refused = b.refusal()
		}

		return false, b.gen, Transition{}
	}

	switch b.state {
	case Closed:
		return true, b.gen, Transition{}
	case Open:
		b.state, b.probing, b.revived = HalfOpen, true, false
		b.gen++

		return true, b.gen, Transition{From: Open, To: HalfOpen, Changed: true}
	case HalfOpen:
		b.probing = true
		b.gen++

		return true, b.gen, Transition{}
	}

	return false, b.gen, Transition{}
}

// WouldRefuse reports whether Allow would refuse a call at now, and what on. It takes no probe.
func (b *Breaker) WouldRefuse(now time.Time) (Refusal, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if !b.refuses(now) {
		return Refusal{}, false
	}

	return b.refusal(), true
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

// Why returns the state and what made the breaker leave the closed state.
func (b *Breaker) Why() (State, Cause) {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.state, b.cause()
}

// SinceTripped is the time at now since the breaker last left the closed state, failed probes included.
func (b *Breaker) SinceTripped(now time.Time) time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()

	return now.Sub(b.trippedAt)
}

// Snapshot returns the state and the number of consecutive failures a closed breaker has counted.
func (b *Breaker) Snapshot() (State, int) {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.state, b.failures
}

func (b *Breaker) refuses(now time.Time) bool {
	switch b.state {
	case Open:
		return !b.revived && now.Sub(b.openedAt) < b.cooldown
	case HalfOpen:
		return b.probing
	case Closed:
	}

	return false
}

func (b *Breaker) refusal() Refusal {
	return Refusal{State: b.state, Cause: b.cause()}
}

func (b *Breaker) cause() Cause {
	return Cause{Failures: b.failures + b.failedProbes, TimedOut: b.timedOut}
}

func (b *Breaker) recordClosed(res Outcome, now time.Time) Transition {
	switch res {
	case Success:
		b.failures = 0
	case Neutral:
		// not a failure and not a proof of health
	case Failure, TimedOut:
		b.failures++
		if b.failures >= b.threshold {
			b.state, b.openedAt, b.trippedAt, b.revived = Open, now, now, false
			b.timedOut = res == TimedOut
			b.gen++

			return Transition{From: Closed, To: Open, Changed: true}
		}
	}

	return Transition{}
}

func (b *Breaker) recordProbe(res Outcome, now time.Time) Transition {
	switch res {
	case Success:
		b.state, b.failures, b.failedProbes, b.probing = Closed, 0, 0, false
		b.gen++

		return Transition{From: HalfOpen, To: Closed, Changed: true}
	case Failure, TimedOut:
		b.state, b.openedAt, b.probing, b.revived = Open, now, false, false
		b.failedProbes++
		b.timedOut = res == TimedOut
		b.gen++

		return Transition{From: HalfOpen, To: Open, Changed: true}
	case Neutral:
		// the probe learned nothing: the next call may probe again
		b.probing = false
		b.gen++
	}

	return Transition{}
}
