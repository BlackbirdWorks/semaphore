package ctxwait

import (
	"context"
	"fmt"
	"time"
)

// Sleep blocks for d, or until ctx is done. It returns nil when d passed, and an error that wraps the cause of ctx
// otherwise. The timer is stopped on return.
func Sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return fmt.Errorf("wait: %w", context.Cause(ctx))
	case <-timer.C:
		return nil
	}
}
