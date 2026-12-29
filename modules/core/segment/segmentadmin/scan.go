package segmentadmin

import (
	"context"
	"errors"
	"fmt"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

// Interrupted tells whether the failed page of a scan, after pages others, means that the scan has
// to start again. A scan reads every page on one connection, because a cursor only means something to the server
// that returned it. So it does when the server redirected the page, or when a later page than the first failed; the
// error of the [Store] then wraps [segment.ErrScanInterrupted]. The end of ctx is never an interruption.
func Interrupted(ctx context.Context, pages int, redirected bool) bool {
	return ctx.Err() == nil && (pages > 0 || redirected)
}

// ReadScan is [segment.ReadScan]: the caller of a scan of a [Store] runs one whole read in it, and again from the start
// after an interruption. A read that stays interrupted fails with a text that tells to call again.
func ReadScan(ctx context.Context, read func() error) error {
	err := segment.ReadScan(ctx, read)
	if errors.Is(err, segment.ErrScanInterrupted) {
		return fmt.Errorf("no plan was made from a part of the members, call again: %w", err)
	}

	if err != nil {
		return fmt.Errorf("read the scan: %w", err)
	}

	return nil
}
