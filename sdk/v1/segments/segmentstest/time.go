package segmentstest

import (
	"context"
	"time"

	"github.com/blackbirdworks/semaphore/internal/segseam"
)

// WithInstantWaits returns a context for a call of the writer (or a segment import, or an adapter) whose pauses between
// the tries of a step end at once. Pass it as the context of the call.
func WithInstantWaits(ctx context.Context) context.Context {
	return WithWait(ctx, func(context.Context, time.Duration) error { return nil })
}

// WithWait returns a context for a call whose pauses between tries are made by wait.
func WithWait(ctx context.Context, wait func(ctx context.Context, delay time.Duration) error) context.Context {
	return segseam.With(ctx, segseam.Hooks{Wait: wait})
}

// WithTicker returns a context for a call whose lock renewal takes its ticks from ticker: the channel of the ticks of
// one interval and the function that stops them. A test sends the ticks itself.
func WithTicker(
	ctx context.Context, ticker func(interval time.Duration) (<-chan time.Time, func()),
) context.Context {
	return segseam.With(ctx, segseam.Hooks{Ticker: ticker})
}
