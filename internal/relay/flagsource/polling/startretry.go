package polling

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
)

const (
	// startRetryBase is the wait after the first pass of a source that did not read it, while the start deadline has not
	// passed; it doubles with each such pass, up to startRetryMax. It is also the shortest of these waits before the
	// jitter.
	startRetryBase = time.Second
	startRetryMax  = 30 * time.Second
	// wasRead in [lane.unreadPasses] says that a pass read the place.
	wasRead int64 = -1
)

// wait is the wait of the schedule of the lane: [lane.startWait] of what the schedule asks for, and never less than
// the longest wait that a store asked for in the last pass, without a cap of its own. That part is waited on a wake
// that nothing sends on, so that a nudge does not cut it; a nudge that comes meanwhile is kept and ends the rest.
func (s *lane) wait(ctx context.Context, d time.Duration, wake <-chan struct{}) error {
	asked := time.Duration(s.askedWait.Load())
	rest := s.startWait(d)

	if asked > 0 {
		err := s.cfg.Scheduler.Wait(ctx, asked, s.askedWake)
		if err != nil {
			return fmt.Errorf("polling: wait that the store asked for: %w", err)
		}

		rest -= asked
		if rest <= 0 {
			return nil
		}
	}

	err := s.cfg.Scheduler.Wait(ctx, rest, wake)
	if err != nil {
		return fmt.Errorf("polling: wait for the next pass: %w", err)
	}

	return nil
}

// startWait shortens the wait of a lane that was never read, while the start deadline has not passed: the source may
// come back in time. It is at most half of the time that is left, so that a try remains before the deadline, the jitter
// takes up to half of it (as of the backoff), and it is never longer than the scheduled wait. A store that throttled
// the last pass and asked for no wait is not asked earlier than the schedule says, as GO Feature Flag polls at its
// interval then. Every other wait is the scheduled one.
//
// The scheduled wait and the short one are each spread on their own and the shorter is taken, so no wait is spread
// twice.
func (s *lane) startWait(scheduled time.Duration) time.Duration {
	passes := s.unreadPasses.Load()
	if passes <= 0 || s.cfg.StartDeadline.IsZero() || s.throttled.Load() {
		return scheduled
	}

	left := time.Until(s.cfg.StartDeadline)
	if left <= 0 {
		return scheduled
	}

	short := startRetryBase
	for range passes - 1 {
		short = min(short*backoffFactor, startRetryMax)
	}

	short = min(short, max(left/backoffFactor, startRetryBase))

	short -= time.Duration(float64(short) * s.jitterValue() * (1 - backoffFloor))

	return min(scheduled, short)
}

// noteAsked keeps the longest wait that a store asked for in the pass.
func (s *lane) noteAsked(wait time.Duration) {
	for {
		was := s.askedWait.Load()
		if int64(wait) <= was || s.askedWait.CompareAndSwap(was, int64(wait)) {
			return
		}
	}
}

// countUnread counts the passes of a lane until one reads the place.
func (s *lane) countUnread() {
	if s.unreadPasses.Load() != wasRead {
		s.unreadPasses.Add(1)
	}
}

// noteWasRead records that the pass read the place: it listed it completely, and it holds no flag set file or one at
// least was read with content that can be served (its definition and, when it names flag files, one of them at least).
// The definition of the `flags` block is in the bootstrap file, so it alone is no read.
func (s *lane) noteWasRead(res *passResult) {
	served := func(one offer) bool { return one.event.Kind == flagsource.KindSet }

	if len(res.end.Incomplete) == 0 && (len(res.offers) == 0 || slices.ContainsFunc(res.offers, served)) {
		s.unreadPasses.Store(wasRead)
	}
}
