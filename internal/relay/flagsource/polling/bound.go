package polling

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
)

// The bound of the read of one object, so that one object that hangs never holds the pass (and with it every other flag
// set of the source) until the start deadline or the pass timeout.
const (
	// startBoundDivisor makes the bound of a read before the start deadline a share of the time left to it: a quarter,
	// so that the flag sets whose files answered are served well before the deadline.
	startBoundDivisor = 4
	// minReadBound is the shortest bound after the start: a source with a short interval still has time to read a file.
	minReadBound = 5 * time.Second
	// maxReadBound is the longest bound after the start: a read that takes longer is a hang, whatever the interval.
	maxReadBound = 30 * time.Second
)

// errReadBound is the cause of a read that was cut at its bound.
var errReadBound = errors.New("polling: the read reached its bound")

// readBound is the bound of one read in the pass that runs: before the start deadline a quarter of the time left to it
// when the lane began, after it the poll interval, at least [minReadBound] and at most [maxReadBound].
func (s *lane) readBound() time.Duration {
	if bound := time.Duration(s.startBound.Load()); bound > 0 {
		return bound
	}

	return min(max(s.cfg.PollInterval, minReadBound), maxReadBound)
}

// beginStartBound fixes the bound of the reads of the first pass, before the start deadline; zero when it does not
// apply.
func (s *lane) beginStartBound(starting bool) {
	if !starting {
		s.startBound.Store(0)

		return
	}

	s.startBound.Store(int64(time.Until(s.cfg.StartDeadline) / startBoundDivisor))
}

// readResult is what a read hands over.
type readResult struct {
	ent *entry
	err error
}

// boundedRead is [lane.guardedRead] under the bound of one read. The read runs on a goroutine of its own, with a
// snapshot of what the lane holds of the object: when the bound passes the read is cancelled and the pass goes on
// without it (the error wraps [errReadBound]), and a store that ignores the cancellation and returns later hands its
// result to a channel that nobody reads: it can never be applied over a newer state. The object is not read again
// while such a read still runs, so a hung store holds at most one goroutine for each object.
func (s *lane) boundedRead(ctx context.Context, w *want) (*entry, error) {
	if w.preset != nil {
		return s.guardedRead(ctx, w)
	}

	key := w.cacheKey()
	bound := s.readBound()

	if !s.beginRead(key) {
		s.noteRead(key, w, true)

		return nil, fmt.Errorf("%w: an earlier read of the object is still running", errReadBound)
	}

	snap := *w

	s.mu.Lock()
	snap.old, snap.floor = s.cache[key], s.floors[key]
	s.mu.Unlock()

	rctx, cancel := context.WithTimeoutCause(ctx, bound, errReadBound)
	defer cancel()

	done := make(chan readResult, 1)

	go func() {
		ent, err := s.guardedRead(rctx, &snap)

		// the object is free before the result is handed over: the pass that reads it next must find it so
		s.endRead(key)

		done <- readResult{ent: ent, err: err}
	}()

	var res readResult

	select {
	case res = <-done:
	case <-rctx.Done():
		if ctx.Err() != nil {
			// a stop of the pass: the lane waits for its readers, as it always did (see [lane.readPass])
			res = <-done
		} else {
			res.err = fmt.Errorf("read: %w", context.Cause(rctx))
		}
	}

	if ctx.Err() == nil && errors.Is(context.Cause(rctx), errReadBound) && res.err != nil {
		s.noteRead(key, w, true)

		return nil, fmt.Errorf("%w: after %s", errReadBound, bound)
	}

	s.noteRead(key, w, false)

	return res.ent, res.err
}

// timedOut is the entry of an object whose read reached its bound: a failed file like any other, with a reason of its
// own.
func (s *lane) timedOut() *entry {
	return &entry{
		problem:   problemf(flagsource.ReasonTimeout, "the read took longer than %s", s.readBound()),
		transient: true,
	}
}

// beginRead tells that a read of the object may start: it does not when an abandoned one still runs.
func (s *lane) beginRead(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, running := s.reading[key]; running {
		return false
	}

	if s.reading == nil {
		s.reading = map[string]struct{}{}
	}

	s.reading[key] = struct{}{}

	return true
}

func (s *lane) endRead(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.reading, key)
}

// noteRead records for the end of the pass that a read of the object reached its bound (slow), or that it answered.
func (s *lane) noteRead(key string, w *want, slow bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	label := flagsource.Label(w.ref.String())

	if slow {
		if s.slowSeen == nil {
			s.slowSeen = map[string]string{}
		}

		s.slowSeen[key] = label

		return
	}

	if _, logged := s.slowLogged[key]; logged {
		if s.slowBack == nil {
			s.slowBack = map[string]struct{}{}
		}

		s.slowBack[key] = struct{}{}
	}
}

// reportSlow logs, once a pass has read everything, the objects that started to reach their bound (a warning) and the
// ones that answer again (information): nothing while their state stays the same.
func (s *lane) reportSlow(ctx context.Context) {
	s.mu.Lock()

	var started, ended []string

	for key, label := range s.slowSeen {
		if _, logged := s.slowLogged[key]; !logged {
			if s.slowLogged == nil {
				s.slowLogged = map[string]string{}
			}

			s.slowLogged[key] = label
			started = append(started, label)
		}
	}

	for key := range s.slowBack {
		if _, still := s.slowSeen[key]; still {
			continue
		}

		if label, logged := s.slowLogged[key]; logged {
			delete(s.slowLogged, key)

			ended = append(ended, label)
		}
	}

	s.slowSeen, s.slowBack = nil, nil
	s.mu.Unlock()

	slices.Sort(started)
	slices.Sort(ended)

	for _, label := range started {
		s.log.LogAttrs(ctx, slog.LevelWarn,
			"flag source: the read of an object reached its time bound, the last good version stays",
			slog.String("object", label), slog.Duration("bound", s.readBound()))
	}

	for _, label := range ended {
		s.log.LogAttrs(ctx, slog.LevelInfo, "flag source: an object whose read reached its time bound is read again",
			slog.String("object", label))
	}
}
