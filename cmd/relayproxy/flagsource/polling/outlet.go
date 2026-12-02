package polling

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
)

// outlet is where the passes of the lanes send their events.
type outlet interface {
	// send delivers the events of one pass of a lane. The last one is the end of the pass.
	send(ctx context.Context, from *lane, events []flagsource.Event) error
	// failed tells that a pass of the lane failed before it found anything to say.
	failed(from *lane)
}

// direct sends the events of a pass as they are: the pass of [Source.Poll] looks at every place.
type direct struct {
	out chan<- flagsource.Event
}

func (d *direct) send(ctx context.Context, _ *lane, events []flagsource.Event) error {
	for i := range events {
		select {
		case d.out <- events[i]:
		case <-ctx.Done():
			return fmt.Errorf("send: %w", ctx.Err())
		}
	}

	return nil
}

func (*direct) failed(*lane) {}

// laneView is what a lane said at the end of its last pass: the flag set files it found, and the places it could not
// list or read.
type laneView struct {
	present      []flagsource.Ref
	incomplete   []flagsource.Incomplete
	ignored      []string
	ignoredCount int
	// failed tells that the last pass of the lane failed: its place is incomplete, whatever it found before.
	failed bool
}

// merged sends the events of the lanes on one channel. Each lane says what it found in its own places; the end of a
// pass that goes out is the view of all lanes together: the flag set files that every lane found, and every place that
// is not known to be complete (a lane that failed or has not ended its first pass). The consumer takes it for the end
// of a pass, and so never removes the flag sets of a place whose lane did not report.
type merged struct {
	src *Source
	out chan<- flagsource.Event
}

func (m *merged) send(ctx context.Context, from *lane, events []flagsource.Event) error {
	src := m.src

	src.emitMu.Lock()
	defer src.emitMu.Unlock()

	end := events[len(events)-1]
	src.views[from.key] = &laneView{
		present: end.Present, incomplete: end.Incomplete, ignored: end.Ignored, ignoredCount: end.IgnoredCount,
	}

	out := make([]flagsource.Event, 0, len(events))

	for i := range events[:len(events)-1] {
		// a flag set file that another lane finds (its source has moved to it) is not gone
		if events[i].Kind == flagsource.KindGone && src.listedElsewhere(from.key, events[i].Set) {
			continue
		}

		out = append(out, events[i])
	}

	return m.deliver(ctx, append(out, src.view()))
}

func (m *merged) failed(from *lane) {
	m.src.emitMu.Lock()
	defer m.src.emitMu.Unlock()

	view := m.src.views[from.key]
	if view == nil {
		view = &laneView{}
		m.src.views[from.key] = view
	}

	view.failed = true
}

func (m *merged) deliver(ctx context.Context, events []flagsource.Event) error {
	for i := range events {
		select {
		case m.out <- events[i]:
		case <-ctx.Done():
			return fmt.Errorf("send: %w", ctx.Err())
		}
	}

	return nil
}

// listedElsewhere tells whether a lane other than the one with the key found the flag set file. The caller holds
// emitMu.
func (s *Source) listedElsewhere(key string, ref flagsource.Ref) bool {
	for other, view := range s.views {
		if other != key && slices.Contains(view.present, ref) {
			return true
		}
	}

	return false
}

// view is the end of a pass as the lanes say it together. The caller holds emitMu.
func (s *Source) view() flagsource.Event {
	s.mu.Lock()
	lanes := s.sortedLanes()
	s.mu.Unlock()

	event := flagsource.Event{Kind: flagsource.KindPass}

	for _, one := range lanes {
		seen, known := s.views[one.key]

		switch {
		case !known:
			if one.scope != (flagsource.Scope{}) {
				event.Incomplete = append(event.Incomplete, flagsource.Incomplete{
					Scope: one.scope, Reason: flagsource.ReasonUnavailable,
					Detail: "the first look at the place has not ended",
				})
			}

			continue
		case seen.failed:
			event.Incomplete = append(event.Incomplete, flagsource.Incomplete{
				Scope: one.scope, Reason: flagsource.ReasonUnavailable, Detail: "the last pass of the place failed",
			})
		}

		event.Present = append(event.Present, seen.present...)
		event.Incomplete = append(event.Incomplete, seen.incomplete...)
		event.Ignored = append(event.Ignored, seen.ignored...)
		event.IgnoredCount += seen.ignoredCount
	}

	event.Present = slices.Compact(sortedRefs(event.Present))
	event.Ignored = event.Ignored[:min(len(event.Ignored), flagsource.MaxIgnored)]

	return event
}

// retire ends the part of a lane that was stopped (its place is not looked at any more): the flag set files that it
// sent
// and that no other lane finds are gone.
func (s *Source) retire(ctx context.Context, gone *lane, out *merged) {
	s.emitMu.Lock()
	defer s.emitMu.Unlock()

	delete(s.views, gone.key)

	var events []flagsource.Event

	for ref := range gone.sent {
		if !s.listedElsewhere(gone.key, ref) {
			events = append(events, flagsource.Event{Kind: flagsource.KindGone, Set: ref})
		}
	}

	slices.SortFunc(events, func(a, b flagsource.Event) int { return strings.Compare(a.Set.String(), b.Set.String()) })

	_ = out.deliver(ctx, append(events, s.view()))
}
