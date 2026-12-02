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
func NewTicker(interval time.Duration) (ticks <-chan time.Time, stop func()) {
	ticker := time.NewTicker(interval)

	return ticker.C, ticker.Stop
}

// Config configures [Run].
type Config struct {
	// Interval is the wait between the end of a tick and the start of the next. Zero is a wait of zero, through Wait.
	Interval time.Duration
	// Spread is the jitter of the interval, in [0, 1): a wait is the interval times 1 plus or minus Spread. Zero draws
	// nothing.
	Spread float64
	// MinWait is the least wait of any kind; zero means none.
	MinWait time.Duration
	// StartSpread, when above zero, adds a first wait of a random share of it (no wake ends it) before the first tick.
	StartSpread time.Duration
	// Immediate runs the first tick without a wait (after the start spread); otherwise the first tick comes after one
	// wait.
	Immediate bool
	// Backoff, when it has a Base, sets the wait after a failed tick instead of the interval. The failures in a row
	// are counted by the loop and reset by a tick that works.
	Backoff Backoff
	// Wake ends a wait at once. The caller owns it; a buffered channel of one coalesces pokes.
	Wake <-chan struct{}
	// Wait is the one timer of the loop; nil is [Wait].
	Wait Waiter
	// Rand returns a value in [0, 1) for the spread of the start and of the interval; nil is [jitter.Fraction].
	Rand func() float64
	// Ticks, when set, replaces the timer: the loop ticks when it delivers (or when Wake does), and Interval, Spread,
	// Backoff and Wait are not used. The caller owns the source and stops it after Run returns.
	Ticks <-chan time.Time
}

// Run calls tick until ctx is done or tick returns [ErrStop]. It returns nil for a stop by tick, and the error of ctx
// for a stop by context. Other errors of tick are not returned: they count as a failure for the backoff.
func Run(ctx context.Context, cfg Config, tick func(ctx context.Context) error) error {
	if cfg.Interval < 0 {
		return fmt.Errorf("%w: %s", ErrInterval, cfg.Interval)
	}

	wait := cfg.Wait
	if wait == nil {
		wait = Wait
	}

	rnd := cfg.Rand
	if rnd == nil {
		rnd = jitter.Fraction
	}

	if cfg.Ticks == nil && cfg.StartSpread > 0 {
		phase := time.Duration(Clamp(rnd()) * float64(cfg.StartSpread))
		if phase > 0 && wait(ctx, phase, nil) != nil {
			return ctxErr(ctx)
		}
	}

	failures := 0
	first := true

	for ctx.Err() == nil {
		if !first || !cfg.Immediate {
			if !pause(ctx, &cfg, wait, rnd, failures) {
				return ctxErr(ctx)
			}
		}

		first = false

		err := tick(ctx)

		switch {
		case errors.Is(err, ErrStop):
			return nil
		case err != nil:
			failures++
		default:
			failures = 0
		}
	}

	return ctxErr(ctx)
}

func ctxErr(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("poller: stopped: %w", context.Cause(ctx))
	}

	return nil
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
func Clamp(v float64) float64 {
	switch {
	case math.IsNaN(v) || v < 0:
		return 0
	case v >= 1:
		return math.Nextafter(1, 0)
	}

	return v
}
