package poller

import (
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/blackbirdworks/semaphore/pkgs/jitter"
)

// ErrBackoff is returned by [Run] and [Backoff.Validate] for a [Backoff] that cannot be run.
var ErrBackoff = errors.New("poller: invalid backoff")

// DefaultFactor is the growth of a [Backoff] with a zero Factor.
const DefaultFactor = 2

// Backoff is the wait after failures in a row: Base for the first, growing by Factor for each next one, up to Max.
// The zero value is valid and never waits (Base 0). Factor 0 means [DefaultFactor]; any other Factor must be finite and
// above 1. Base, Max and Floor must not be negative, and a Max (0 means none) must not be below Base.
type Backoff struct {
	Rand   func() float64
	Base   time.Duration
	Factor float64
	Max    time.Duration
	Floor  float64
}

// Validate tells whether the backoff can be run: the error wraps [ErrBackoff]. [Run] calls it.
func (b Backoff) Validate() error {
	switch {
	case b.Factor != 0 && (math.IsNaN(b.Factor) || math.IsInf(b.Factor, 0) || b.Factor <= 1):
		return fmt.Errorf("%w: the factor must be 0 (the default) or finite and above 1, not %v", ErrBackoff, b.Factor)
	case b.Base < 0:
		return fmt.Errorf("%w: the base must not be negative, not %s", ErrBackoff, b.Base)
	case b.Max < 0:
		return fmt.Errorf("%w: the max must not be negative, not %s", ErrBackoff, b.Max)
	case b.Max > 0 && b.Max < b.Base:
		return fmt.Errorf("%w: the max %s is below the base %s", ErrBackoff, b.Max, b.Base)
	case math.IsNaN(b.Floor) || math.IsInf(b.Floor, 0) || b.Floor < 0:
		return fmt.Errorf("%w: the floor must be finite and not negative, not %v", ErrBackoff, b.Floor)
	}

	return nil
}

// Delay is the delay after the given number of failures in a row (1 is the first), without jitter. It never
// overflows. Below 1 failure it is zero.
func (b Backoff) Delay(failures int) time.Duration {
	if failures < 1 || b.Base <= 0 {
		return 0
	}

	// A value that [Backoff.Validate] refuses is the default here, so that a caller of Delay alone never gets a NaN.
	factor := b.Factor
	if factor <= 1 || math.IsNaN(factor) || math.IsInf(factor, 0) {
		factor = DefaultFactor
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

	if math.IsNaN(b.Floor) {
		return delay
	}

	share := b.Floor + (1-b.Floor)*jitter.Clamp(b.Rand())

	return scale(delay, min(max(share, 0), 1))
}

// scale is delay times factor, never above delay and never negative: a result that rounds up to 2^63 (the float of
// [math.MaxInt64]) is the largest duration, not an overflow. A factor of 1 or more keeps the delay.
func scale(delay time.Duration, factor float64) time.Duration {
	if factor >= 1 {
		return delay
	}

	return fromFloat(float64(delay) * factor)
}

// fromFloat converts a duration in nanoseconds, checking the range in float space before the conversion: a NaN or a
// value at or below zero is zero, and a value at or above 2^63 is the largest duration.
func fromFloat(nanos float64) time.Duration {
	switch {
	case math.IsNaN(nanos) || nanos <= 0:
		return 0
	case nanos >= float64(math.MaxInt64):
		return time.Duration(math.MaxInt64)
	}

	return time.Duration(nanos)
}
