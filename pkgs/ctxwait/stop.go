package ctxwait

import (
	"context"
)

// WithStop returns a context that ends when stop is closed, or when parent ends, or when the returned function is
// called. It is for code that waits with a context-based call (such as [Sleep]) and is told to stop by a channel. The
// caller must call the function: it releases the goroutine that watches stop.
func WithStop(parent context.Context, stop <-chan struct{}) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(parent)

	go func() {
		select {
		case <-stop:
			cancel()
		case <-ctx.Done():
		}
	}()

	return ctx, cancel
}
