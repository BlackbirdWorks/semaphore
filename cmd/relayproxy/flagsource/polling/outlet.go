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
	failed(ctx context.Context, from *lane)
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

func (*direct) failed(context.Context, *lane) {}

// laneView is what a lane said at the end of its last pass: the flag set files it found, and the places it could not
// list or read.
type laneView struct {
	present []flagsource.Ref
	// named are the flag set files that a source of the lane names and that another source owns: the lane does not read
	// them, and does not say that they exist.
	named        []flagsource.Ref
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
//
// The order of the states of a flag set file, whatever [Source.SetSources] and [Source.SetDefault] do and however the
// lanes are timed:
//   - For every flag set file, the states that the consumer receives are in the order in which the file's versions
//     were read. A flag set file that two sources contain is read and sent by the lane of the earlier source only.
//     When the order of the sources changes, a pass that started under the old order may end after the new owner sent
//     a newer state: its events for the files that more than one source contains are dropped (under emitMu, so no
//     state goes out between the check and the send), and the lane sends them again in its next pass if it owns them.
//   - A flag set file that any live lane lists is never reported gone. A lane says present what it lists, whether it
//     reads the file or the owner does, so a change of owner moves the file between lanes and the consumer keeps the
//     last state until the new owner has read it. Only a lane that no longer lists it, or a source that ends and that
//     no other source contains, makes it gone.
//   - A lane that was stopped sends nothing more.
//
// The send holds emitMu while it waits for the consumer: a slow consumer holds the lanes back, and nothing is lost or
// reordered. This cannot deadlock: the consumer never calls into the source from its receive loop, and the wait ends
// with the context of the lane.
type merged struct {
	src *Source
	out chan<- flagsource.Event
}

func (m *merged) send(ctx context.Context, from *lane, events []flagsource.Event) error {
	src := m.src

	src.emitMu.Lock()
	defer src.emitMu.Unlock()

	if err := ctx.Err(); err != nil {
		return fmt.Errorf("send: %w", err)
	}

	if !src.live(from) {
		// the lane was stopped while its pass ran: its place is not looked at any more, and retire spoke for it
		return nil
	}

	end := events[len(events)-1]
	src.views[from.key] = &laneView{
		present: end.Present, named: from.named, incomplete: end.Incomplete, ignored: end.Ignored,
		ignoredCount: end.IgnoredCount,
	}

	out := make([]flagsource.Event, 0, len(events))
	stale := src.stale(from)
	dropped := false

	for i := range events[:len(events)-1] {
		switch {
		case events[i].Kind == flagsource.KindGone:
			// a flag set file that another lane finds (its source has moved to it) is not gone
			if src.listedElsewhere(from.key, events[i].Set) {
				continue
			}
		case stale && (contested(from.passAll, events[i].Set) || src.contestedNow(events[i].Set)):
			// the pass read under an order that is not the order now: another lane may own the file and have sent a newer
			// state
			from.forget(events[i].Set)

			dropped = true

			continue
		}

		out = append(out, events[i])
	}

	if dropped {
		from.wake()
	}

	return m.deliver(ctx, append(out, src.view()))
}

// failed marks the place of the lane as incomplete. A lane that had ended a pass says it at once by sending the end of a
// pass: the consumer knows its flag sets and keeps them, and shows the place as incomplete. A lane that fails again
// and again sends one view; it sends another when its next pass ends. A lane that never ended a pass sends nothing, as
// always: the consumer knows nothing of its flag sets yet (it may hold a restored state that no pass has confirmed),
// and the start waits for a first listing.
func (m *merged) failed(ctx context.Context, from *lane) {
	m.src.emitMu.Lock()
	defer m.src.emitMu.Unlock()

	if !m.src.live(from) {
		return
	}

	view := m.src.views[from.key]
	if view == nil {
		m.src.views[from.key] = &laneView{failed: true}

		return
	}

	if view.failed {
		return
	}

	view.failed = true

	_ = m.deliver(ctx, []flagsource.Event{m.src.view()})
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

// live tells whether the lane is one that [Source.Run] runs.
func (s *Source) live(one *lane) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.lanes[one.key] == one
}

// stale tells whether the order of the sources is not the one that the pass of the lane used.
func (s *Source) stale(one *lane) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.order != one.passEpoch
}

// contestedNow tells whether more than one source contains the flag set file.
func (s *Source) contestedNow(ref flagsource.Ref) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	return contested(s.sources, ref)
}

// listedElsewhere tells whether a lane other than the one with the key lists the flag set file. The caller holds
// emitMu.
func (s *Source) listedElsewhere(key string, ref flagsource.Ref) bool {
	for other, view := range s.views {
		if other != key && slices.Contains(view.present, ref) {
			return true
		}
	}

	return false
}

// takenOver tells whether a source of another lane still holds the flag set file, so that a lane that ends does not
// make it gone: that lane lists it, or names it, or did not say yet what it lists (or could not list). The caller holds
// emitMu.
func (s *Source) takenOver(key string, ref flagsource.Ref) bool {
	if s.listedElsewhere(key, ref) {
		return true
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	for other, one := range s.lanes {
		if other == key || !slices.ContainsFunc(one.specs, func(spec SourceSpec) bool { return contains(spec, ref) }) {
			continue
		}

		view, known := s.views[other]
		if !known || view.failed || slices.ContainsFunc(view.incomplete, func(inc flagsource.Incomplete) bool {
			return inc.Scope.Contains(ref)
		}) {
			return true
		}

		if slices.Contains(view.named, ref) {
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
		event.Present = append(event.Present, seen.named...)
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
		if !s.takenOver(gone.key, ref) {
			events = append(events, flagsource.Event{Kind: flagsource.KindGone, Set: ref})
		}
	}

	slices.SortFunc(events, func(a, b flagsource.Event) int { return strings.Compare(a.Set.String(), b.Set.String()) })

	_ = out.deliver(ctx, append(events, s.view()))
}
