package polling

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
)

const (
	// startRetryBase is the wait after the first failed pass of a source that was never read, while the start deadline
	// has not passed; it doubles with each failed pass, up to startRetryMax. It is also the shortest of these waits.
	startRetryBase = time.Second
	startRetryMax  = 30 * time.Second
	// wasRead in [lane.unreadFails] says that a pass read the place.
	wasRead int64 = -1
)

// wait is the wait of the schedule of the lane: [lane.startWait] of what the schedule asks for.
func (s *lane) wait(ctx context.Context, d time.Duration, wake <-chan struct{}) error {
	err := s.cfg.Scheduler.Wait(ctx, s.startWait(d), wake)
	if err != nil {
		return fmt.Errorf("polling: wait for the next pass: %w", err)
	}

	return nil
}

// startWait shortens the wait after a failed pass of a lane that was never read, while the start deadline has not
// passed: the source may come back in time. It is at most half of the time that is left, so that a try remains before
// the deadline, and never longer than the scheduled wait. Every other wait is the scheduled one.
func (s *lane) startWait(scheduled time.Duration) time.Duration {
	fails := s.unreadFails.Load()
	if fails <= 0 || s.cfg.StartDeadline.IsZero() {
		return scheduled
	}

	left := time.Until(s.cfg.StartDeadline)
	if left <= 0 {
		return scheduled
	}

	short := startRetryBase
	for range fails - 1 {
		short = min(short*backoffFactor, startRetryMax)
	}

	return min(scheduled, short, max(left/backoffFactor, startRetryBase))
}

// countUnread counts the failed passes of a lane that was never read; a pass that read the place ends the count.
func (s *lane) countUnread(failed bool) {
	if failed && s.unreadFails.Load() != wasRead {
		s.unreadFails.Add(1)
	}
}

// noteWasRead records that the pass read the place: it listed it completely, and it holds no flag set file or the
// definition of one at least was read (the rule of the flag data for a place that was read).
func (s *lane) noteWasRead(res *passResult) {
	defined := func(one offer) bool { return one.event.Kind == flagsource.KindSet || len(one.event.Bytes) > 0 }

	if len(res.end.Incomplete) == 0 && (len(res.offers) == 0 || slices.ContainsFunc(res.offers, defined)) {
		s.unreadFails.Store(wasRead)
	}
}
