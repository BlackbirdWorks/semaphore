package poller

import (
	"math"
	"time"
)

// Backoff is the wait after failures in a row: Base for the first, growing by Factor for each next one, up to Max.
type Backoff struct {
	Rand   func() float64
	Base   time.Duration
	Factor float64
	Max    time.Duration
	Floor  float64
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

	ceiling := float64(math.MaxInt64)
	if b.Max > 0 {
		ceiling = float64(b.Max)
	}

	delay := float64(b.Base)

	for i := 1; i < failures && delay < ceiling; i++ {
		delay *= factor
	}

	delay = min(delay, ceiling)
	if delay >= float64(math.MaxInt64) {
		return time.Duration(math.MaxInt64)
	}

	return time.Duration(delay)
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
