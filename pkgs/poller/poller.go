package poller

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/blackbirdworks/semaphore/pkgs/jitter"
)

// ErrStop is returned by a tick to end [Run] with a nil error.
var ErrStop = errors.New("poller: stop")

// ErrInterval is returned by [Run] for a negative interval.
var ErrInterval = errors.New("poller: invalid interval")

// Waiter blocks for d, until wake delivers (a nil channel never does), or until ctx is done. It returns nil when d
// passed or wake delivered, and an error otherwise.
type Waiter func(ctx context.Context, d time.Duration, wake <-chan struct{}) error

// Wait is the default [Waiter]: a timer.
func Wait(ctx context.Context, d time.Duration, wake <-chan struct{}) error {
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return fmt.Errorf("poller: wait: %w", context.Cause(ctx))
	case <-timer.C:
		return nil
	case <-wake:
		return nil
	}
}

// NewTicker returns the channel of a [time.Ticker] and the function that stops it: the default source of a caller that
// keeps a seam for [Config.Ticks].
func NewTicker(interval time.Duration) (<-chan time.Time, func()) {
	ticker := time.NewTicker(interval)

	return ticker.C, ticker.Stop
}

// Config configures [Run].
type Config struct {
	Wake        <-chan struct{}
	Wait        Waiter
	Rand        func() float64
	Ticks       <-chan time.Time
	Backoff     Backoff
	Interval    time.Duration
	Spread      float64
	MinWait     time.Duration
	StartSpread time.Duration
	Immediate   bool
}

// Run calls tick until ctx is done or tick returns [ErrStop]. It returns nil for a stop by tick, and an error that
// wraps the cause of the context for the other stops. Other errors of tick are not returned: they count as a failure
// for the backoff. A refused [Config.Interval] or [Config.Backoff] is returned before the first tick.
func Run(ctx context.Context, cfg *Config, tick func(ctx context.Context) error) error {
	return loop(ctx, cfg, tick)
}

// Refused tells whether the error of [Run] is a refused configuration ([ErrInterval] or [ErrBackoff]): the loop did not
// run, which is a failure to report; any other error of Run is the end of the context.
func Refused(err error) bool {
	return errors.Is(err, ErrInterval) || errors.Is(err, ErrBackoff)
}

func loop(ctx context.Context, cfg *Config, tick func(ctx context.Context) error) error {
	if cfg.Interval < 0 {
		return fmt.Errorf("%w: %s", ErrInterval, cfg.Interval)
	}

	err := cfg.Backoff.Validate()
	if err != nil {
		return err
	}

	wait := cfg.Wait
	if wait == nil {
		wait = Wait
	}

	rnd := cfg.Rand
	if rnd == nil {
		rnd = jitter.Fraction
	}

	if !startPhase(ctx, cfg, wait, rnd) {
		return ctxErr(ctx)
	}

	failures := 0
	first := true

	for ctx.Err() == nil {
		if !first || !cfg.Immediate {
			if !pause(ctx, cfg, wait, rnd, failures) {
				return ctxErr(ctx)
			}
		}

		first = false

		tickErr := tick(ctx)

		switch {
		case errors.Is(tickErr, ErrStop):
			return nil
		case tickErr != nil:
			failures++
		default:
			failures = 0
		}
	}

	return ctxErr(ctx)
}

func ctxErr(ctx context.Context) error {
	err := ctx.Err()
	if err != nil {
		return fmt.Errorf("poller: stopped: %w", context.Cause(ctx))
	}

	return nil
}

// startPhase waits for the start spread, which no wake ends; it tells whether to go on.
func startPhase(ctx context.Context, cfg *Config, wait Waiter, rnd func() float64) bool {
	if cfg.Ticks != nil || cfg.StartSpread <= 0 {
		return true
	}

	phase := time.Duration(Clamp(rnd()) * float64(cfg.StartSpread))

	return phase <= 0 || wait(ctx, phase, nil) == nil
}

// pause waits before a tick; it tells whether to go on.
func pause(ctx context.Context, cfg *Config, wait Waiter, rnd func() float64, failures int) bool {
	if cfg.Ticks != nil {
		select {
		case <-ctx.Done():
			return false
		case <-cfg.Ticks:
		case <-cfg.Wake:
		}

		return true
	}

	d := next(cfg, rnd, failures)

	return wait(ctx, d, cfg.Wake) == nil
}

// next is the wait before the next tick.
func next(cfg *Config, rnd func() float64, failures int) time.Duration {
	if failures > 0 && cfg.Backoff.Base > 0 {
		return max(cfg.Backoff.Wait(failures), cfg.MinWait)
	}

	interval := float64(cfg.Interval)
	wait := interval

	if cfg.Spread > 0 {
		wait = interval * (1 + cfg.Spread*(2*Clamp(rnd())-1))
	}

	upper := time.Duration(interval * (1 + cfg.Spread))

	return min(max(time.Duration(wait), cfg.MinWait), max(upper, cfg.MinWait))
}

// Clamp returns v in [0, 1): a NaN or a negative value is 0, and a value of 1 or more is the largest value below 1.
func Clamp(value float64) float64 {
	switch {
	case math.IsNaN(value) || value < 0:
		return 0
	case value >= 1:
		return math.Nextafter(1, 0)
	}

	return value
}
