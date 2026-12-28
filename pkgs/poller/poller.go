package poller

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/blackbirdworks/semaphore/pkgs/jitter"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

// ErrStop is returned by a tick to end [Run] with a nil error.
var ErrStop = errors.New("poller: stop")

// ErrInterval is returned by [Run] for a negative interval.
var ErrInterval = errors.New("poller: invalid interval")

// Waiter blocks for d, until wake delivers (a nil channel never does), or until ctx is done. It returns nil when d
// passed or wake delivered, and an error otherwise.
type Waiter func(ctx context.Context, d time.Duration, wake <-chan struct{}) error

// Config configures [Run].
type Config struct {
	Wake     <-chan struct{}
	Wait     Waiter
	Rand     func() float64
	Ticks    <-chan time.Time
	Backoff  Backoff
	Interval time.Duration
	// Spread is the share of Interval that a wait varies by; a value that is NaN, infinite or negative is no spread.
	Spread  float64
	MinWait time.Duration
	// StartSpread is the span of the start phase, a random time that spreads loops started together. It is waited before
	// the first tick, and no wake ends it. With Immediate the first tick is at once instead, and the phase shortens the
	// wait after it (not below MinWait), if that tick worked.
	StartSpread time.Duration
	Immediate   bool
}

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
	// This is the one place that builds the ticker for the pkgs/poller seam (Config.Ticks), so the rule that sends
	// callers here cannot apply.
	ticker := time.NewTicker(interval) //nolint:forbidigo // reason in the comment above

	return ticker.C, ticker.Stop
}

// Run calls tick until ctx is done or tick returns [ErrStop]. It returns nil for a stop by tick, and an error that
// wraps the cause of the context for the other stops. Other errors of tick are not returned: they count as a failure
// for the backoff. A tick that panics is recovered and logged (see [panicguard]) and counts as a failed tick too.
// A refused [Config.Interval] or [Config.Backoff] is returned before the first tick.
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

	early, started := begin(ctx, cfg, wait, rnd)
	if !started {
		return ctxErr(ctx)
	}

	failures := 0
	first := true

	for ctx.Err() == nil {
		if !first || !cfg.Immediate {
			if !pause(ctx, cfg, wait, rnd, failures, early) {
				return ctxErr(ctx)
			}

			early = 0
		}

		first = false

		tickErr := safeTick(ctx, tick)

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

// safeTick calls tick; a panic is logged and counts as a failed pass, so that the loop backs off and goes on.
func safeTick(ctx context.Context, tick func(ctx context.Context) error) error {
	var err error

	panicErr := panicguard.Call(ctx, "poller tick", func() { err = tick(ctx) })
	if panicErr != nil {
		return fmt.Errorf("poller: %w", panicErr)
	}

	return err
}

func ctxErr(ctx context.Context) error {
	err := ctx.Err()
	if err != nil {
		return fmt.Errorf("poller: stopped: %w", context.Cause(ctx))
	}

	return nil
}

// startPhase draws the start phase: a random part of the start spread.
func startPhase(cfg *Config, rnd func() float64) time.Duration {
	if cfg.Ticks != nil || cfg.StartSpread <= 0 {
		return 0
	}

	return time.Duration(jitter.Clamp(rnd()) * float64(cfg.StartSpread))
}

// begin applies the start phase. An immediate run does not wait for it: it returns it as early, what the wait after the
// first tick is shortened by. Any other run waits for it here, which no wake ends; the flag tells whether to go on.
func begin(ctx context.Context, cfg *Config, wait Waiter, rnd func() float64) (time.Duration, bool) {
	phase := startPhase(cfg, rnd)
	if cfg.Immediate {
		return phase, true
	}

	return 0, phase <= 0 || wait(ctx, phase, nil) == nil
}

// pause waits before a tick; early shortens the wait after a tick that worked. It tells whether to go on.
func pause(
	ctx context.Context, cfg *Config, wait Waiter, rnd func() float64, failures int, early time.Duration,
) bool {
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
	if failures == 0 && early > 0 {
		d = max(d-early, cfg.MinWait, 0)
	}

	return wait(ctx, d, cfg.Wake) == nil
}

// next is the wait before the next tick.
func next(cfg *Config, rnd func() float64, failures int) time.Duration {
	if failures > 0 && cfg.Backoff.Base > 0 {
		return max(cfg.Backoff.Wait(failures), cfg.MinWait)
	}

	interval := float64(cfg.Interval)
	wait := interval

	spread := cfg.Spread
	if math.IsNaN(spread) || math.IsInf(spread, 0) || spread < 0 {
		spread = 0 // a spread that is no number, infinite or negative is none
	}

	if spread > 0 {
		wait = interval * (1 + spread*(2*jitter.Clamp(rnd())-1))
	}

	upper := fromFloat(interval * (1 + spread))

	return min(max(fromFloat(wait), cfg.MinWait), max(upper, cfg.MinWait))
}
