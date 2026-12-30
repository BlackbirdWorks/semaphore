package polling

import (
	"context"
	"fmt"
	"log/slog"
	"math"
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

// WaitingError is the answer of a [Source.Refresh] for a place that waits, as its store asked, before its next pass:
// the call does not wait with it.
type WaitingError struct {
	// Until is when the wait ends.
	Until time.Time
}

// Error implements error.
func (e *WaitingError) Error() string {
	return "polling: the source is waiting, as its store asked, until " + e.Until.UTC().Format(time.RFC3339)
}

// wait is the wait of the schedule of the lane: [lane.startWait] of what the schedule asks for, and never shorter than
// until the latest end of a wait that a store asked for, without a cap of its own. That part is waited on a wake that
// nothing sends on, so that a nudge does not cut it; a nudge that comes meanwhile is kept and ends the rest. A wait
// asked for by the answer of a read that ended after its pass is taken here too, also one that arrives during it.
func (s *lane) wait(ctx context.Context, d time.Duration, wake <-chan struct{}) error {
	rest, scheduled := s.startWait(d), false

	for {
		if deadline := s.askedDeadline.Swap(0); deadline > 0 {
			// what is left of the asked wait; nothing when the answer is taken after its end
			if left := time.Duration(deadline - s.sinceBase()); left > 0 {
				err := s.waitAsked(ctx, left)
				if err != nil {
					return err
				}

				rest -= left
			}

			continue
		}

		if scheduled || rest <= 0 {
			return nil
		}

		err := s.cfg.Scheduler.Wait(ctx, rest, wake)
		if err != nil {
			return fmt.Errorf("polling: wait for the next pass: %w", err)
		}

		scheduled = true
	}
}

// waitAsked waits what a store asked for. While it does, a [Source.Refresh] is told so and does not wait.
func (s *lane) waitAsked(ctx context.Context, asked time.Duration) error {
	until := s.now().Add(asked)
	s.logAsked(ctx, asked, until)
	s.setAskedUntil(until)

	defer s.setAskedUntil(time.Time{})

	err := s.cfg.Scheduler.Wait(ctx, asked, s.askedWake)
	if err != nil {
		return fmt.Errorf("polling: wait that the store asked for: %w", err)
	}

	return nil
}

// setAskedUntil records the end of the asked wait that runs (zero: none) and tells the calls that wait for a pass.
func (s *lane) setAskedUntil(until time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.askedUntil = until
	if until.IsZero() {
		// a later end that is still to be waited becomes the end of the next wait
		s.latestAsked = time.Time{}
	}

	close(s.endCh)
	s.endCh = make(chan struct{})
}

func (s *lane) logAsked(ctx context.Context, asked time.Duration, until time.Time) {
	source := slog.String("source", s.label())
	end := slog.String("until", until.UTC().Format(time.RFC3339))
	// the start deadline is a time of the runtime clock
	if s.unreadPasses.Load() > 0 && !s.cfg.StartDeadline.IsZero() {
		left := time.Until(s.cfg.StartDeadline)
		if left > 0 && asked > left {
			s.log.LogAttrs(ctx, slog.LevelWarn,
				"flag source: waiting, as its store asked, past the start deadline: "+
					"the start fails at startTimeout if nothing of this source was read or restored",
				source, end)

			return
		}
	}

	s.log.LogAttrs(ctx, slog.LevelWarn, "flag source: waiting, as its store asked", source, end)
}

// startWait shortens the wait of a lane that was never read, while the start deadline has not passed: the source may
// come back in time. It is at most half of the time that is left, so that a try remains before the deadline, the jitter
// takes up to half of it (as of the backoff), and it is never longer than the scheduled wait. A store that throttled a
// request and asked for no wait changes nothing here. Every other wait is the scheduled one.
//
// The scheduled wait and the short one are each spread on their own and the shorter is taken, so no wait is spread
// twice.
func (s *lane) startWait(scheduled time.Duration) time.Duration {
	passes := s.unreadPasses.Load()
	if passes <= 0 || s.cfg.StartDeadline.IsZero() {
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

// reportedUntil is the end of the wait that a [Source.Refresh] is told, zero when no asked wait runs: the latest end
// that is known. The caller holds the lock.
func (s *lane) reportedUntil() time.Time {
	if !s.askedUntil.IsZero() && s.latestAsked.After(s.askedUntil) {
		return s.latestAsked
	}

	return s.askedUntil
}

// noteAsked keeps the end of the wait that the answer which just arrived asks for, the latest one of those that no wait
// took yet. The end is kept, not the duration: the time until the wait is taken counts against it.
func (s *lane) noteAsked(wait time.Duration) {
	now := s.sinceBase()
	deadline := now + min(int64(wait), math.MaxInt64-now)

	s.mu.Lock()
	if until := s.now().Add(wait); until.After(s.latestAsked) {
		s.latestAsked = until
	}
	s.mu.Unlock()

	for {
		was := s.askedDeadline.Load()
		if deadline <= was || s.askedDeadline.CompareAndSwap(was, deadline) {
			return
		}
	}
}

// sinceBase is the elapsed time since the source was made, in nanoseconds.
func (s *lane) sinceBase() int64 { return int64(s.elapsed().Sub(s.base)) }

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
