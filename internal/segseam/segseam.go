// Package segseam holds the one seam of time that the segment writer and its tests share: the pause between the tries
// of a step whose reply may have been lost, and the ticks of the renewal of the lock.
//
// Production code never sets it: the writer, the import and the adapters ask [Wait] and [NewTicker], which use a timer
// unless the context carries hooks. Only the test-support package segmentstest builds such a context, so the public
// surface of the SDK has no test option.
package segseam

import (
	"context"
	"fmt"
	"time"

	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
)

// Hooks replace the timer. A nil field keeps the timer (or the hook that an outer context set).
type Hooks struct {
	// Wait pauses for the delay, or returns the error that ends the pause early.
	Wait func(ctx context.Context, delay time.Duration) error
	// Ticker returns the channel of the ticks of one interval and the function that stops them.
	Ticker func(interval time.Duration) (<-chan time.Time, func())
}

type hooksKey struct{}

// With returns a context that carries the hooks on top of those of ctx.
func With(ctx context.Context, hooks Hooks) context.Context {
	outer := from(ctx)

	if hooks.Wait == nil {
		hooks.Wait = outer.Wait
	}

	if hooks.Ticker == nil {
		hooks.Ticker = outer.Ticker
	}

	return context.WithValue(ctx, hooksKey{}, hooks)
}

func from(ctx context.Context) Hooks {
	if hooks, ok := ctx.Value(hooksKey{}).(Hooks); ok {
		return hooks
	}

	return Hooks{}
}

// Wait pauses for the delay on a timer, or as the hook of ctx does.
func Wait(ctx context.Context, delay time.Duration) error {
	hook := from(ctx).Wait
	if hook == nil {
		err := ctxwait.Sleep(ctx, delay)
		if err != nil {
			return fmt.Errorf("pause: %w", err)
		}

		return nil
	}

	return hook(ctx, delay)
}

// NewTicker returns the ticks of the interval from a timer, or from the hook of ctx.
func NewTicker(ctx context.Context, interval time.Duration) (<-chan time.Time, func()) {
	hook := from(ctx).Ticker
	if hook == nil {
		return poller.NewTicker(interval)
	}

	return hook(interval)
}
