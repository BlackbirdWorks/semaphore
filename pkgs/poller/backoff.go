package poller

import (
	"math"
	"time"
)

// maxDelay is the largest delay: half the range of a duration, so that a delay never overflows.
const maxDelay = time.Duration(math.MaxInt64 / 2)

// Backoff is the wait after failures in a row: Base for the first, growing by Factor for each next one, up to Max.
type Backoff struct {
	// Base is the delay after the first failure. Zero means no backoff.
	Base time.Duration
	// Factor is the growth for each failure; 1 or less is 2.
	Factor float64
	// Max caps the delay; zero means no cap besides the range of a duration.
	Max time.Duration
	// Floor is the share of the delay that [Backoff.Wait] always keeps: a wait is in [Floor, 1] of the delay. Zero is
	// full jitter, one is none.
	Floor float64
	// Rand returns a value in [0, 1] for the jitter (a value outside is brought into it); nil is no jitter, so the wait is the delay.
	Rand func() float64
}

// Delay is the delay after the given number of failures in a row (1 is the first), without jitter. It never
// overflows. Below 1 failure it is zero.
func (b Backoff) Delay(failures int) time.Duration {
	if failures < 1 || b.Base <= 0 {
		return 0
	}

	factor := b.Factor
	if factor <= 1 {
		factor = 2
	}

	ceiling := float64(maxDelay)
	if b.Max > 0 {
		ceiling = float64(b.Max)
	}

	delay := float64(b.Base)

	for i := 1; i < failures && delay < ceiling; i++ {
		delay *= factor
	}

	return time.Duration(min(delay, ceiling))
}

// Wait is the delay after the failures, spread by the jitter: delay times Floor plus a random share of the rest.
func (b Backoff) Wait(failures int) time.Duration {
	delay := b.Delay(failures)
	if b.Rand == nil || b.Floor >= 1 {
		return delay
	}

	return time.Duration(float64(delay) * (b.Floor + (1-b.Floor)*unit(b.Rand())))
}

// unit brings v into [0, 1]; a NaN is 0.
func unit(v float64) float64 {
	if math.IsNaN(v) {
		return 0
	}

	return min(max(v, 0), 1)
}
